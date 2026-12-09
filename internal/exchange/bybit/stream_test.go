package bybit

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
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
