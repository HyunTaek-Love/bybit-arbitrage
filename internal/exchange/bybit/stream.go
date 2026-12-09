<![CDATA[package bybit

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

const (
	spotMainnetWebSocketURL   = "wss://stream.bybit.com/v5/public/spot"
	linearMainnetWebSocketURL = "wss://stream.bybit.com/v5/public/linear"
	spotTestnetWebSocketURL   = "wss://stream-testnet.bybit.com/v5/public/spot"
	linearTestnetWebSocketURL = "wss://stream-testnet.bybit.com/v5/public/linear"

	websocketPingInterval = 20 * time.Second
	websocketReadInterval = 1 * time.Second
	orderbookDepth        = 50
)

type Stream struct {
	conn    *websocket.Conn
	writeMu sync.Mutex
}

type subscribeRequest struct {
	Op   string   `json:"op"`
	Args []string `json:"args"`
}

type OrderbookMessage struct {
	Topic string        `json:"topic"`
	Type  string        `json:"type"`
	Ts    int64         `json:"ts"`
	Data  OrderbookData `json:"data"`
}

type OrderbookData struct {
	Symbol   string       `json:"s"`
	Bids     []PriceLevel `json:"b"`
	Asks     []PriceLevel `json:"a"`
	UpdateID int64        `json:"u"`
}

type PriceLevel [2]string

type localOrderbook struct {
	bids map[string]string
	asks map[string]string
}

func websocketEndpoint(category Category, environment string) (string, error) {
	switch environment {
	case "mainnet":
		switch category {
		case CategorySpot:
			return spotMainnetWebSocketURL, nil
		case CategoryLinear:
			return linearMainnetWebSocketURL, nil
		}
	case "testnet":
		switch category {
		case CategorySpot:
			return spotTestnetWebSocketURL, nil
		case CategoryLinear:
			return linearTestnetWebSocketURL, nil
		}
	default:
		return "", fmt.Errorf("unsupported environment: %s", environment)
	}

	return "", fmt.Errorf("unsupported category: %s", category)
}

func (c *Client) ConnectOrderbookStream(
	ctx context.Context,
	category Category,
	symbol string,
	environment string,
) (*Stream, error) {
	return c.ConnectOrderbookStreamMulti(
		ctx,
		category,
		[]string{symbol},
		environment,
	)
}

func (c *Client) ConnectOrderbookStreamMulti(
	ctx context.Context,
	category Category,
	symbols []string,
	environment string,
) (*Stream, error) {
	endpoint, err := websocketEndpoint(category, environment)
	if err != nil {
		return nil, err
	}

	topics, err := buildOrderbookTopics(symbols)
	if err != nil {
		return nil, err
	}

	return connectOrderbookStream(ctx, endpoint, topics)
}

func buildOrderbookTopics(symbols []string) ([]string, error) {
	if len(symbols) == 0 {
		return nil, fmt.Errorf("symbols are required")
	}

	topics := make([]string, 0, len(symbols))
	seen := make(map[string]struct{})

	for _, symbol := range symbols {
		symbol = strings.TrimSpace(symbol)

		if symbol == "" {
			return nil, fmt.Errorf("symbol must not be empty")
		}

		if _, exists := seen[symbol]; exists {
			return nil, fmt.Errorf("duplicate symbol: %s", symbol)
		}

		seen[symbol] = struct{}{}
		topics = append(
			topics,
			fmt.Sprintf("orderbook.%d.%s", orderbookDepth, symbol),
		)
	}

	return topics, nil
}

func connectOrderbookStream(
	ctx context.Context,
	endpoint string,
	topics []string,
) (*Stream, error) {
	if len(topics) == 0 {
		return nil, fmt.Errorf("subscription topics are required")
	}

	const maxSubscribeArgs = 10

	dialer := websocket.Dialer{
		HandshakeTimeout: 5 * time.Second,
	}

	conn, _, err := dialer.DialContext(ctx, endpoint, nil)
	if err != nil {
		return nil, fmt.Errorf("connect websocket: %w", err)
	}

	stream := &Stream{conn: conn}

	for start := 0; start < len(topics); start += maxSubscribeArgs {
		end := start + maxSubscribeArgs
		if end > len(topics) {
			end = len(topics)
		}

		request := subscribeRequest{
			Op:   "subscribe",
			Args: topics[start:end],
		}

		stream.writeMu.Lock()
		err = conn.WriteJSON(request)
		stream.writeMu.Unlock()

		if err != nil {
			_ = conn.Close()
			return nil, fmt.Errorf(
				"subscribe orderbook topics %d-%d: %w",
				start+1,
				end,
				err,
			)
		}
	}

	return stream, nil
}

// RunOrderbook은 snapshot과 delta를 병합해 항상 완성된 호가장을 전달한다.
func (s *Stream) RunOrderbook(
	ctx context.Context,
	handler func(*OrderbookMessage) error,
) error {
	stopPing := make(chan struct{})
	pingErrors := make(chan error, 1)

	defer close(stopPing)

	go s.runPing(stopPing, pingErrors)

	books := make(map[string]*localOrderbook)

	for {
		if err := ctx.Err(); err != nil {
			return err
		}

		select {
		case err := <-pingErrors:
			return fmt.Errorf("websocket ping failed: %w", err)
		default:
		}

		if err := s.conn.SetReadDeadline(
			time.Now().Add(websocketReadInterval),
		); err != nil {
			return fmt.Errorf("set read deadline: %w", err)
		}

		_, message, err := s.conn.ReadMessage()
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}

			if networkErr, ok := err.(net.Error); ok && networkErr.Timeout() {
				continue
			}

			return fmt.Errorf("read websocket message: %w", err)
		}

		var response struct {
			Topic   string `json:"topic"`
			Op      string `json:"op"`
			Success bool   `json:"success"`
			RetMsg  string `json:"ret_msg"`
		}

		if err := json.Unmarshal(message, &response); err != nil {
			return fmt.Errorf("decode websocket response: %w", err)
		}

		if response.Op != "" {
			if response.Op == "subscribe" && !response.Success {
				return fmt.Errorf("subscription failed: %s", response.RetMsg)
			}
			continue
		}

		if response.Topic == "" {
			continue
		}

		var update OrderbookMessage
		if err := json.Unmarshal(message, &update); err != nil {
			return fmt.Errorf("decode orderbook: %w", err)
		}

		merged, ready, err := mergeOrderbookUpdate(books, &update)
		if err != nil {
			return err
		}

		if !ready {
			continue
		}

		if handler != nil {
			if err := handler(merged); err != nil {
				return fmt.Errorf("orderbook handler: %w", err)
			}
		}
	}
}

func mergeOrderbookUpdate(
	books map[string]*localOrderbook,
	update *OrderbookMessage,
) (*OrderbookMessage, bool, error) {
	if update == nil {
		return nil, false, fmt.Errorf("orderbook update is nil")
	}

	symbol := update.Data.Symbol
	if symbol == "" {
		return nil, false, fmt.Errorf("empty orderbook symbol")
	}

	if update.Type != "snapshot" && update.Type != "delta" {
		return nil, false, fmt.Errorf(
			"unexpected orderbook message type: %s",
			update.Type,
		)
	}

	if update.Type == "snapshot" {
		book := &localOrderbook{
			bids: make(map[string]string),
			asks: make(map[string]string),
		}

		if err := applyPriceLevels(book.bids, update.Data.Bids); err != nil {
			return nil, false, fmt.Errorf("snapshot bids: %w", err)
		}
		if err := applyPriceLevels(book.asks, update.Data.Asks); err != nil {
			return nil, false, fmt.Errorf("snapshot asks: %w", err)
		}

		books[symbol] = book
	} else {
		book, exists := books[symbol]
		if !exists {
			// 최초 snapshot을 받기 전의 delta는 사용할 수 없다.
			return nil, false, nil
		}

		if update.Data.UpdateID == 1 {
			// 서비스 재시작 등의 재초기화 신호.
			delete(books, symbol)
			return nil, false, nil
		}

		if err := applyPriceLevels(book.bids, update.Data.Bids); err != nil {
			return nil, false, fmt.Errorf("delta bids: %w", err)
		}
		if err := applyPriceLevels(book.asks, update.Data.Asks); err != nil {
			return nil, false, fmt.Errorf("delta asks: %w", err)
		}
	}

	book := books[symbol]
	bids, err := sortedPriceLevels(book.bids, true)
	if err != nil {
		return nil, false, err
	}
	asks, err := sortedPriceLevels(book.asks, false)
	if err != nil {
		return nil, false, err
	}

	if len(bids) == 0 || len(asks) == 0 {
		return nil, false, fmt.Errorf("empty merged orderbook: %s", symbol)
	}

	// 로컬 호가장도 상위 50단계까지만 유지한다.
	trimPriceLevels(book.bids, bids)
	trimPriceLevels(book.asks, asks)

	if len(bids) > orderbookDepth {
		bids = bids[:orderbookDepth]
	}
	if len(asks) > orderbookDepth {
		asks = asks[:orderbookDepth]
	}

	return &OrderbookMessage{
		Topic: update.Topic,
		Type:  "snapshot",
		Ts:    update.Ts,
		Data: OrderbookData{
			Symbol:   symbol,
			Bids:     bids,
			Asks:     asks,
			UpdateID: update.Data.UpdateID,
		},
	}, true, nil
}

func applyPriceLevels(
	book map[string]string,
	updates []PriceLevel,
) error {
	for _, level := range updates {
		price := strings.TrimSpace(level[0])
		size := strings.TrimSpace(level[1])

		priceValue, err := strconv.ParseFloat(price, 64)
		if err != nil || !isPositiveFinite(priceValue) {
			return fmt.Errorf("invalid price: %s", price)
		}

		sizeValue, err := strconv.ParseFloat(size, 64)
		if err != nil || !isFinite(sizeValue) || sizeValue < 0 {
			return fmt.Errorf("invalid size: %s", size)
		}

		if sizeValue == 0 {
			delete(book, price)
			continue
		}

		book[price] = size
	}

	return nil
}

func sortedPriceLevels(
	book map[string]string,
	descending bool,
) ([]PriceLevel, error) {
	levels := make([]PriceLevel, 0, len(book))

	for price, size := range book {
		priceValue, err := strconv.ParseFloat(price, 64)
		if err != nil || !isPositiveFinite(priceValue) {
			return nil, fmt.Errorf("invalid stored price: %s", price)
		}

		sizeValue, err := strconv.ParseFloat(size, 64)
		if err != nil || !isPositiveFinite(sizeValue) {
			return nil, fmt.Errorf("invalid stored size: %s", size)
		}

		levels = append(levels, PriceLevel{price, size})
	}

	sort.Slice(levels, func(i, j int) bool {
		left, _ := strconv.ParseFloat(levels[i][0], 64)
		right, _ := strconv.ParseFloat(levels[j][0], 64)

		if descending {
			return left > right
		}
		return left < right
	})

	return levels, nil
}

func trimPriceLevels(
	book map[string]string,
	sorted []PriceLevel,
) {
	for i := orderbookDepth; i < len(sorted); i++ {
		delete(book, sorted[i][0])
	}
}

func (s *Stream) runPing(
	stop <-chan struct{},
	pingErrors chan<- error,
) {
	ticker := time.NewTicker(websocketPingInterval)
	defer ticker.Stop()

	for {
		select {
		case <-stop:
			return

		case <-ticker.C:
			s.writeMu.Lock()
			_ = s.conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
			err := s.conn.WriteJSON(map[string]string{"op": "ping"})
			s.writeMu.Unlock()

			if err != nil {
				select {
				case pingErrors <- err:
				default:
				}
				return
			}
		}
	}
}

func (s *Stream) Close() error {
	return s.conn.Close()
}

// 기존 snapshot 검증 테스트와 호환성을 유지한다.
func validateOrderbookSnapshot(orderbook *OrderbookMessage) error {
	if orderbook == nil {
		return fmt.Errorf("orderbook is nil")
	}

	if orderbook.Type != "snapshot" {
		return fmt.Errorf(
			"unexpected orderbook message type: %s",
			orderbook.Type,
		)
	}

	if orderbook.Data.Symbol == "" {
		return fmt.Errorf("empty orderbook symbol")
	}

	if len(orderbook.Data.Bids) == 0 || len(orderbook.Data.Asks) == 0 {
		return fmt.Errorf("empty orderbook: %s", orderbook.Data.Symbol)
	}

	return nil
}

var _ = math.MaxFloat64
]]>