package bybit

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/gorilla/websocket"
)

const (
	spotMainnetWebSocketURL   = "wss://stream.bybit.com/v5/public/spot"
	linearMainnetWebSocketURL = "wss://stream.bybit.com/v5/public/linear"

	spotTestnetWebSocketURL   = "wss://stream-testnet.bybit.com/v5/public/spot"
	linearTestnetWebSocketURL = "wss://stream-testnet.bybit.com/v5/public/linear"
)

type Stream struct {
	conn *websocket.Conn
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
	if symbol == "" {
		return nil, fmt.Errorf("symbol is required")
	}

	endpoint, err := websocketEndpoint(category, environment)
	if err != nil {
		return nil, err
	}

	dialer := websocket.Dialer{
		HandshakeTimeout: 5 * time.Second,
	}

	conn, _, err := dialer.DialContext(ctx, endpoint, nil)
	if err != nil {
		return nil, fmt.Errorf("connect websocket: %w", err)
	}

	stream := &Stream{conn: conn}

	request := subscribeRequest{
		Op:   "subscribe",
		Args: []string{"orderbook.1." + symbol},
	}

	if err := conn.WriteJSON(request); err != nil {
		conn.Close()
		return nil, fmt.Errorf("subscribe orderbook: %w", err)
	}

	return stream, nil
}

func (s *Stream) ReadOrderbook(ctx context.Context) (*OrderbookMessage, error) {
	for {
		deadline := time.Now().Add(15 * time.Second)

		if contextDeadline, ok := ctx.Deadline(); ok && contextDeadline.Before(deadline) {
			deadline = contextDeadline
		}

		if err := s.conn.SetReadDeadline(deadline); err != nil {
			return nil, fmt.Errorf("set read deadline: %w", err)
		}

		_, message, err := s.conn.ReadMessage()
		if err != nil {
			return nil, fmt.Errorf("read websocket message: %w", err)
		}

		var response struct {
			Topic   string `json:"topic"`
			Type    string `json:"type"`
			Op      string `json:"op"`
			Success bool   `json:"success"`
			RetMsg  string `json:"ret_msg"`
		}

		if err := json.Unmarshal(message, &response); err != nil {
			return nil, fmt.Errorf("decode websocket message: %w", err)
		}

		if response.Op != "" {
			if response.Op == "subscribe" && !response.Success {
				return nil, fmt.Errorf("subscription failed: %s", response.RetMsg)
			}
			continue
		}

		if response.Topic == "" {
			continue
		}

		var orderbook OrderbookMessage

		if err := json.Unmarshal(message, &orderbook); err != nil {
			return nil, fmt.Errorf("decode orderbook: %w", err)
		}

		if orderbook.Type != "snapshot" {
			continue
		}

		if len(orderbook.Data.Bids) == 0 || len(orderbook.Data.Asks) == 0 {
			return nil, fmt.Errorf("empty orderbook: %s", orderbook.Data.Symbol)
		}

		return &orderbook, nil
	}
}

func (s *Stream) Close() error {
	return s.conn.Close()
}