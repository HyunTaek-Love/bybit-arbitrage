package bybit

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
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

	stream.writeMu.Lock()
	err = conn.WriteJSON(request)
	stream.writeMu.Unlock()

	if err != nil {
		conn.Close()
		return nil, fmt.Errorf("subscribe orderbook: %w", err)
	}

	return stream, nil
}

func (s *Stream) RunOrderbook(
	ctx context.Context,
	handler func(*OrderbookMessage) error,
) error {
	stopPing := make(chan struct{})
	pingErrors := make(chan error, 1)

	defer close(stopPing)

	go s.runPing(stopPing, pingErrors)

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

		// 구독 확인 및 Ping 응답 등 제어 메시지 처리
		if response.Op != "" {
			if response.Op == "subscribe" && !response.Success {
				return fmt.Errorf(
					"subscription failed: %s",
					response.RetMsg,
				)
			}
			continue
		}

		if response.Topic == "" {
			continue
		}

		var orderbook OrderbookMessage

		if err := json.Unmarshal(message, &orderbook); err != nil {
			return fmt.Errorf("decode orderbook: %w", err)
		}

		if err := validateOrderbookSnapshot(&orderbook); err != nil {
			return err
		}

		if handler != nil {
			if err := handler(&orderbook); err != nil {
				return fmt.Errorf("orderbook handler: %w", err)
			}
		}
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

			_ = s.conn.SetWriteDeadline(
				time.Now().Add(5 * time.Second),
			)

			err := s.conn.WriteJSON(map[string]string{
				"op": "ping",
			})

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
		return fmt.Errorf(
			"empty orderbook: %s",
			orderbook.Data.Symbol,
		)
	}

	return nil
}
