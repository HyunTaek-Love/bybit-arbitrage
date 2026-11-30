package main

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/HyunTaek-Love/bybit-arbitrage/internal/config"
	"github.com/HyunTaek-Love/bybit-arbitrage/internal/exchange/bybit"
)

type marketResult struct {
	category  bybit.Category
	orderbook *bybit.OrderbookMessage
	err       error
}

func main() {
	fmt.Println("================================")
	fmt.Println("       BYBIT ARBITRAGE")
	fmt.Println("================================")

	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("Configuration error: %v", err)
	}

	fmt.Println("Market Data Environment:", cfg.MarketDataEnv)
	fmt.Println("Trading Environment:", cfg.TradingEnv)
	fmt.Println("--------------------------------")

	client := bybit.NewTestnetClient()

	ctx, cancel := context.WithTimeout(
		context.Background(),
		20*time.Second,
	)
	defer cancel()

	categories := []bybit.Category{
		bybit.CategorySpot,
		bybit.CategoryLinear,
	}

	streams := make(map[bybit.Category]*bybit.Stream)

	for _, category := range categories {
		stream, err := client.ConnectOrderbookStream(
			ctx,
			category,
			"BTCUSDT",
			cfg.MarketDataEnv,
		)
		if err != nil {
			log.Fatalf(
				"WebSocket connection failed (%s): %v",
				category,
				err,
			)
		}

		streams[category] = stream
		defer stream.Close()

		fmt.Printf("%s WebSocket: CONNECTED\n", category)
	}

	results := make(chan marketResult, len(categories))

	var wg sync.WaitGroup

	for _, category := range categories {
		wg.Add(1)

		go func(category bybit.Category) {
			defer wg.Done()

			orderbook, err := streams[category].ReadOrderbook(ctx)

			results <- marketResult{
				category:  category,
				orderbook: orderbook,
				err:       err,
			}
		}(category)
	}

	go func() {
		wg.Wait()
		close(results)
	}()

	for result := range results {
		if result.err != nil {
			log.Printf("%s orderbook error: %v", result.category, result.err)
			continue
		}

		book := result.orderbook

		fmt.Println("--------------------------------")
		fmt.Println("Market:", result.category)
		fmt.Println("Symbol:", book.Data.Symbol)
		fmt.Println("Update ID:", book.Data.UpdateID)
		fmt.Println("Best Bid:", book.Data.Bids[0][0])
		fmt.Println("Bid Size:", book.Data.Bids[0][1])
		fmt.Println("Best Ask:", book.Data.Asks[0][0])
		fmt.Println("Ask Size:", book.Data.Asks[0][1])
		fmt.Println("Exchange Timestamp:", book.Ts)
	}

	fmt.Println("--------------------------------")
	fmt.Println("WebSocket Initial Orderbook: COMPLETED")
	fmt.Println("================================")
}
