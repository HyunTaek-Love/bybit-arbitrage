package bybit

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestWebsocketEndpoint(t *testing.T) {
	tests := []struct {
		category    Category
		environment string
		expected    string
	}{
		{CategorySpot, "mainnet", spotMainnetWebSocketURL},
		{CategoryLinear, "mainnet", linearMainnetWebSocketURL},
		{CategorySpot, "testnet", spotTestnetWebSocketURL},
		{CategoryLinear, "testnet", linearTestnetWebSocketURL},
	}

	for _, test := range tests {
		endpoint, err := websocketEndpoint(test.category, test.environment)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		if endpoint != test.expected {
			t.Errorf("expected %s, got %s", test.expected, endpoint)
		}
	}
}

func TestWebsocketEndpointInvalidCategory(t *testing.T) {
	_, err := websocketEndpoint(Category("invalid"), "mainnet")

	if err == nil {
		t.Fatal("expected error for invalid category")
	}
}

func TestWebsocketEndpointInvalidEnvironment(t *testing.T) {
	_, err := websocketEndpoint(CategorySpot, "invalid")

	if err == nil {
		t.Fatal("expected error for invalid environment")
	}
}

func TestValidateOrderbookSnapshot(t *testing.T) {
	book := &OrderbookMessage{
		Type: "snapshot",
		Data: OrderbookData{
			Symbol: "BTCUSDT",
			Bids: []PriceLevel{
				{"60000.0", "1.0"},
			},
			Asks: []PriceLevel{
				{"60001.0", "1.0"},
			},
		},
	}

	if err := validateOrderbookSnapshot(book); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestValidateOrderbookRejectsDelta(t *testing.T) {
	book := &OrderbookMessage{
		Type: "delta",
		Data: OrderbookData{
			Symbol: "BTCUSDT",
			Bids: []PriceLevel{
				{"60000.0", "1.0"},
			},
			Asks: []PriceLevel{
				{"60001.0", "1.0"},
			},
		},
	}

	if err := validateOrderbookSnapshot(book); err == nil {
		t.Fatal("expected error for delta message")
	}
}

func TestBuildOrderbookTopics(t *testing.T) {
	symbols := []string{
		"BTCUSDT",
		"ETHUSDT",
		"SOLUSDT",
	}

	topics, err := buildOrderbookTopics(symbols)
	if err != nil {
		t.Fatalf("buildOrderbookTopics failed: %v", err)
	}

	expected := []string{
		"orderbook.50.BTCUSDT",
		"orderbook.50.ETHUSDT",
		"orderbook.50.SOLUSDT",
	}

	if len(topics) != len(expected) {
		t.Fatalf(
			"expected %d topics, got %d",
			len(expected),
			len(topics),
		)
	}

	for i := range expected {
		if topics[i] != expected[i] {
			t.Errorf(
				"expected %s, got %s",
				expected[i],
				topics[i],
			)
		}
	}
}

func TestBuildOrderbookTopicsRejectsEmpty(t *testing.T) {
	_, err := buildOrderbookTopics(nil)

	if err == nil {
		t.Fatal("expected error for empty symbols")
	}
}

func TestBuildOrderbookTopicsRejectsDuplicate(t *testing.T) {
	_, err := buildOrderbookTopics([]string{
		"BTCUSDT",
		"BTCUSDT",
	})

	if err == nil {
		t.Fatal("expected error for duplicate symbol")
	}
}

func TestConnectOrderbookStreamMulti(t *testing.T) {
	requestReceived := make(chan subscribeRequest, 1)

	upgrader := websocket.Upgrader{
		CheckOrigin: func(r *http.Request) bool {
			return true
		},
	}

	server := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			conn, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer conn.Close()

			var request subscribeRequest

			if err := conn.ReadJSON(&request); err != nil {
				return
			}

			requestReceived <- request
		},
	))
	defer server.Close()

	endpoint := "ws" + strings.TrimPrefix(server.URL, "http")

	topics := []string{
		"orderbook.1.BTCUSDT",
		"orderbook.1.ETHUSDT",
	}

	ctx, cancel := context.WithTimeout(
		context.Background(),
		3*time.Second,
	)
	defer cancel()

	stream, err := connectOrderbookStream(
		ctx,
		endpoint,
		topics,
	)
	if err != nil {
		t.Fatalf("connectOrderbookStream failed: %v", err)
	}
	defer stream.Close()

	select {
	case request := <-requestReceived:
		if request.Op != "subscribe" {
			t.Errorf(
				"expected subscribe operation, got %s",
				request.Op,
			)
		}

		if len(request.Args) != 2 {
			t.Fatalf(
				"expected 2 subscription topics, got %d",
				len(request.Args),
			)
		}

		if request.Args[0] != topics[0] ||
			request.Args[1] != topics[1] {
			t.Errorf(
				"unexpected subscription topics: %v",
				request.Args,
			)
		}

	case <-ctx.Done():
		t.Fatal("timed out waiting for subscription request")
	}
}

// JSON 직렬화 구조도 확인한다.
func TestSubscribeRequestJSON(t *testing.T) {
	request := subscribeRequest{
		Op: "subscribe",
		Args: []string{
			"orderbook.1.BTCUSDT",
			"orderbook.1.ETHUSDT",
		},
	}

	data, err := json.Marshal(request)
	if err != nil {
		t.Fatalf("marshal failed: %v", err)
	}

	var decoded subscribeRequest

	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}

	if len(decoded.Args) != 2 {
		t.Fatalf(
			"expected 2 args, got %d",
			len(decoded.Args),
		)
	}
}

func TestMergeOrderbookRetainsLevelsBeyondPublishedDepth(t *testing.T) {
	books := make(map[string]*localOrderbook)

	bids := make([]PriceLevel, 0, orderbookDepth+1)
	asks := make([]PriceLevel, 0, orderbookDepth+1)
	for i := 0; i < orderbookDepth+1; i++ {
		bidPrice := strconv.Itoa(100 - i)
		askPrice := strconv.Itoa(102 + i)
		bids = append(bids, PriceLevel{bidPrice, "1"})
		asks = append(asks, PriceLevel{askPrice, "1"})
	}

	snapshot := &OrderbookMessage{
		Topic: "orderbook.50.TESTUSDT",
		Type:  "snapshot",
		Ts:    1,
		Data: OrderbookData{
			Symbol: "TESTUSDT",
			Bids:   bids,
			Asks:   asks,
		},
	}

	published, ready, err := mergeOrderbookUpdate(books, snapshot)
	if err != nil {
		t.Fatalf("merge snapshot: %v", err)
	}
	if !ready {
		t.Fatal("expected snapshot to be ready")
	}
	if got := len(published.Data.Bids); got != orderbookDepth {
		t.Fatalf("expected %d published bids, got %d", orderbookDepth, got)
	}
	if got := len(published.Data.Asks); got != orderbookDepth {
		t.Fatalf("expected %d published asks, got %d", orderbookDepth, got)
	}

	book := books["TESTUSDT"]
	if got := len(book.bids); got != orderbookDepth+1 {
		t.Fatalf("expected %d retained bids, got %d", orderbookDepth+1, got)
	}
	if got := len(book.asks); got != orderbookDepth+1 {
		t.Fatalf("expected %d retained asks, got %d", orderbookDepth+1, got)
	}

	delta := &OrderbookMessage{
		Topic: "orderbook.50.TESTUSDT",
		Type:  "delta",
		Ts:    2,
		Data: OrderbookData{
			Symbol:   "TESTUSDT",
			Bids:     []PriceLevel{{"100", "0"}},
			Asks:     []PriceLevel{{"102", "0"}},
			UpdateID: 2,
		},
	}

	published, ready, err = mergeOrderbookUpdate(books, delta)
	if err != nil {
		t.Fatalf("merge delta: %v", err)
	}
	if !ready {
		t.Fatal("expected delta to be ready")
	}

	if published.Data.Bids[0][0] != "99" {
		t.Fatalf("expected 99 to become best bid, got %s", published.Data.Bids[0][0])
	}
	if published.Data.Asks[0][0] != "103" {
		t.Fatalf("expected 103 to become best ask, got %s", published.Data.Asks[0][0])
	}
	if _, exists := book.bids["50"]; !exists {
		t.Fatal("deep bid level was lost from local orderbook")
	}
	if _, exists := book.asks["152"]; !exists {
		t.Fatal("deep ask level was lost from local orderbook")
	}
}

func TestMergeOrderbookDeltaUpdatesAndDeletesPriceLevels(t *testing.T) {
	books := make(map[string]*localOrderbook)

	snapshot := &OrderbookMessage{
		Type: "snapshot",
		Data: OrderbookData{
			Symbol: "TESTUSDT",
			Bids:   []PriceLevel{{"100", "2"}, {"99", "3"}},
			Asks:   []PriceLevel{{"101", "4"}, {"102", "5"}},
		},
	}
	if _, ready, err := mergeOrderbookUpdate(books, snapshot); err != nil || !ready {
		t.Fatalf("snapshot failed: ready=%v err=%v", ready, err)
	}

	delta := &OrderbookMessage{
		Type: "delta",
		Data: OrderbookData{
			Symbol:   "TESTUSDT",
			Bids:     []PriceLevel{{"100", "7"}, {"99", "0"}},
			Asks:     []PriceLevel{{"101", "0"}, {"102", "6"}},
			UpdateID: 2,
		},
	}
	published, ready, err := mergeOrderbookUpdate(books, delta)
	if err != nil {
		t.Fatalf("delta failed: %v", err)
	}
	if !ready {
		t.Fatal("expected delta to be ready")
	}

	if got := books["TESTUSDT"].bids["100"]; got != "7" {
		t.Fatalf("expected updated bid size 7, got %s", got)
	}
	if _, exists := books["TESTUSDT"].bids["99"]; exists {
		t.Fatal("expected bid price 99 to be deleted")
	}
	if _, exists := books["TESTUSDT"].asks["101"]; exists {
		t.Fatal("expected ask price 101 to be deleted")
	}
	if got := books["TESTUSDT"].asks["102"]; got != "6" {
		t.Fatalf("expected updated ask size 6, got %s", got)
	}
	if published.Data.Bids[0][0] != "100" || published.Data.Asks[0][0] != "102" {
		t.Fatalf("unexpected best prices: bid=%s ask=%s", published.Data.Bids[0][0], published.Data.Asks[0][0])
	}
}

func TestMergeOrderbookSnapshotReplacesPreviousState(t *testing.T) {
	books := map[string]*localOrderbook{
		"TESTUSDT": {
			bids: map[string]string{"100": "1", "99": "1"},
			asks: map[string]string{"101": "1", "102": "1"},
		},
	}

	snapshot := &OrderbookMessage{
		Type: "snapshot",
		Data: OrderbookData{
			Symbol: "TESTUSDT",
			Bids:   []PriceLevel{{"90", "2"}},
			Asks:   []PriceLevel{{"91", "3"}},
		},
	}

	published, ready, err := mergeOrderbookUpdate(books, snapshot)
	if err != nil {
		t.Fatalf("snapshot failed: %v", err)
	}
	if !ready {
		t.Fatal("expected snapshot to be ready")
	}
	if len(books["TESTUSDT"].bids) != 1 || len(books["TESTUSDT"].asks) != 1 {
		t.Fatalf("snapshot did not replace previous book: %+v", books["TESTUSDT"])
	}
	if published.Data.Bids[0][0] != "90" || published.Data.Asks[0][0] != "91" {
		t.Fatalf("unexpected snapshot prices: bid=%s ask=%s", published.Data.Bids[0][0], published.Data.Asks[0][0])
	}
}
