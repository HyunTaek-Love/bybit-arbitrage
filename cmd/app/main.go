package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"strconv"
	"time"

	"github.com/HyunTaek-Love/bybit-arbitrage/internal/config"
	"github.com/HyunTaek-Love/bybit-arbitrage/internal/exchange/bybit"
)

type marketUpdate struct {
	category   bybit.Category
	orderbook  *bybit.OrderbookMessage
	receivedAt time.Time
	err        error
}

func main() {
	modeArg := flag.String(
		"mode",
		"single",
		"execution mode: single or top10",
	)
	flag.Parse()

	runMode, err := config.ParseRunMode(*modeArg)
	if err != nil {
		log.Fatalf("Run mode error: %v", err)
	}

	fmt.Println("================================")
	fmt.Println("       BYBIT ARBITRAGE")
	fmt.Println("================================")

	fmt.Println("Execution Mode:", runMode)

	cfg, err := config.Load()
	if err != nil {
		log.Fatalf("Configuration error: %v", err)
	}

	fmt.Println("Market Data Environment:", cfg.MarketDataEnv)
	fmt.Println("Trading Environment:", cfg.TradingEnv)
	fmt.Println("--------------------------------")

	client, err := bybit.NewClient(cfg.MarketDataEnv)
	if err != nil {
		log.Fatalf("REST client initialization failed: %v", err)
	}

	if runMode == config.ModeTop10 {
		ctx, cancel := context.WithTimeout(
			context.Background(),
			30*time.Second,
		)
		defer cancel()

		if err := runTop10(
			ctx,
			client,
			cfg.MarketDataEnv,
		); err != nil {
			log.Fatalf("TOP10 execution failed: %v", err)
		}

		return
	}

	// 현물 및 선물 종목 정보 조회
	spotInstruments, err := client.GetInstrumentInfo(
		context.Background(),
		bybit.CategorySpot,
		"BTCUSDT",
	)
	if err != nil {
		log.Fatalf("Spot instrument info failed: %v", err)
	}

	linearInstruments, err := client.GetInstrumentInfo(
		context.Background(),
		bybit.CategoryLinear,
		"BTCUSDT",
	)
	if err != nil {
		log.Fatalf("Linear instrument info failed: %v", err)
	}

	if len(spotInstruments) != 1 || len(linearInstruments) != 1 {
		log.Fatal("unexpected instrument response")
	}

	spotInstrument := spotInstruments[0]
	linearInstrument := linearInstruments[0]

	if spotInstrument.Symbol != "BTCUSDT" {
		log.Fatalf("unexpected spot symbol: %s", spotInstrument.Symbol)
	}

	if linearInstrument.Symbol != "BTCUSDT" {
		log.Fatalf("unexpected linear symbol: %s", linearInstrument.Symbol)
	}

	if err := spotInstrument.Validate(bybit.CategorySpot); err != nil {
		log.Fatalf("Spot instrument validation failed: %v", err)
	}

	if err := linearInstrument.Validate(bybit.CategoryLinear); err != nil {
		log.Fatalf("Linear instrument validation failed: %v", err)
	}

	fmt.Println("--------------------------------")
	fmt.Println("INSTRUMENT INFORMATION")
	fmt.Println("--------------------------------")

	fmt.Printf(
		"Spot  | Symbol: %s | Status: %s | TickSize: %s | MinOrderAmt: %s\n",
		spotInstrument.Symbol,
		spotInstrument.Status,
		spotInstrument.PriceFilter.TickSize,
		spotInstrument.LotSizeFilter.MinOrderAmt,
	)

	fmt.Printf(
		"Linear| Symbol: %s | Status: %s | TickSize: %s | MinQty: %s | QtyStep: %s | MinNotional: %s\n",
		linearInstrument.Symbol,
		linearInstrument.Status,
		linearInstrument.PriceFilter.TickSize,
		linearInstrument.LotSizeFilter.MinOrderQty,
		linearInstrument.LotSizeFilter.QtyStep,
		linearInstrument.LotSizeFilter.MinNotionalValue,
	)

	fmt.Println("Instrument Validation: PASSED")
	fmt.Println("--------------------------------")

	ctx, cancel := context.WithTimeout(
		context.Background(),
		30*time.Second,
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

	updates := make(chan marketUpdate, 100)

	for _, category := range categories {
		stream := streams[category]

		go func(category bybit.Category, stream *bybit.Stream) {
			err := stream.RunOrderbook(
				ctx,
				func(book *bybit.OrderbookMessage) error {
					update := marketUpdate{
						category:   category,
						orderbook:  book,
						receivedAt: time.Now(),
					}

					select {
					case updates <- update:
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				},
			)

			if err != nil && ctx.Err() == nil {
				select {
				case updates <- marketUpdate{
					category: category,
					err:      err,
				}:
				case <-ctx.Done():
				}
			}
		}(category, stream)
	}

	latest := make(map[bybit.Category]marketUpdate)
	lastPrint := time.Time{}

	fmt.Println("--------------------------------")
	fmt.Println("Receiving live orderbook...")
	fmt.Println("--------------------------------")

	for {
		select {
		case <-ctx.Done():
			fmt.Println("--------------------------------")
			fmt.Println("Market Data Collection: COMPLETED")
			fmt.Println("================================")
			return

		case update := <-updates:
			if update.err != nil {
				log.Printf(
					"%s WebSocket error: %v",
					update.category,
					update.err,
				)
				return
			}

			latest[update.category] = update

			if len(latest) < 2 {
				continue
			}

			spot := latest[bybit.CategorySpot]
			linear := latest[bybit.CategoryLinear]

			// 오래된 호가끼리 비교하지 않도록 제한
			now := time.Now()

			if now.Sub(spot.receivedAt) > 5*time.Second ||
				now.Sub(linear.receivedAt) > 5*time.Second {
				continue
			}

			// 콘솔 출력은 최대 초당 한 번으로 제한
			if !lastPrint.IsZero() &&
				now.Sub(lastPrint) < time.Second {
				continue
			}

			if err := printBasis(spot.orderbook, linear.orderbook); err != nil {
				log.Printf("Basis calculation error: %v", err)
				continue
			}

			lastPrint = now
		}
	}
}

func printBasis(
	spot *bybit.OrderbookMessage,
	linear *bybit.OrderbookMessage,
) error {
	spotBid, err := strconv.ParseFloat(spot.Data.Bids[0][0], 64)
	if err != nil {
		return fmt.Errorf("parse spot bid: %w", err)
	}

	spotAsk, err := strconv.ParseFloat(spot.Data.Asks[0][0], 64)
	if err != nil {
		return fmt.Errorf("parse spot ask: %w", err)
	}

	linearBid, err := strconv.ParseFloat(linear.Data.Bids[0][0], 64)
	if err != nil {
		return fmt.Errorf("parse linear bid: %w", err)
	}

	linearAsk, err := strconv.ParseFloat(linear.Data.Asks[0][0], 64)
	if err != nil {
		return fmt.Errorf("parse linear ask: %w", err)
	}

	if spotAsk <= 0 || linearAsk <= 0 {
		return fmt.Errorf("invalid ask price")
	}

	spotMid := (spotBid + spotAsk) / 2
	linearMid := (linearBid + linearAsk) / 2

	midBasis := (linearMid - spotMid) / spotMid * 100

	// 현물 매수 + 선물 매도
	spotBuyLinearSell := (linearBid - spotAsk) / spotAsk * 100

	// 선물 매수 + 현물 매도
	linearBuySpotSell := (spotBid - linearAsk) / linearAsk * 100

	timestampDiff := time.Duration(spot.Ts-linear.Ts) * time.Millisecond

	fmt.Println()
	fmt.Println("================================")
	fmt.Println("BTCUSDT LIVE BASIS")
	fmt.Println("================================")

	fmt.Printf(
		"Spot  | Bid: %.2f | Ask: %.2f\n",
		spotBid,
		spotAsk,
	)

	fmt.Printf(
		"Linear| Bid: %.2f | Ask: %.2f\n",
		linearBid,
		linearAsk,
	)

	fmt.Println("--------------------------------")

	fmt.Printf("Spot Mid Price:   %.2f\n", spotMid)
	fmt.Printf("Linear Mid Price: %.2f\n", linearMid)
	fmt.Printf("Mid Basis:        %.5f%%\n", midBasis)

	fmt.Println("--------------------------------")

	fmt.Printf(
		"Buy Spot / Sell Linear: %.5f%%\n",
		spotBuyLinearSell,
	)

	fmt.Printf(
		"Buy Linear / Sell Spot: %.5f%%\n",
		linearBuySpotSell,
	)

	fmt.Println("--------------------------------")
	fmt.Printf("Exchange Timestamp Difference: %s\n", timestampDiff)
	fmt.Println("================================")

	return nil
}
