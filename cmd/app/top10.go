package main

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/HyunTaek-Love/bybit-arbitrage/internal/exchange/bybit"
)

const (
	top10Limit       = 10
	orderbookMaxAge  = 5 * time.Second
	top10PrintPeriod = 1 * time.Second
)

type top10MarketUpdate struct {
	category   bybit.Category
	orderbook  *bybit.OrderbookMessage
	receivedAt time.Time
	err        error
}

func runTop10(
	ctx context.Context,
	client *bybit.Client,
	environment string,
) error {
	fmt.Println("--------------------------------")
	fmt.Println("TOP10 MARKET SCAN")
	fmt.Println("--------------------------------")

	spotInstruments, err := client.GetInstrumentList(
		ctx,
		bybit.CategorySpot,
	)
	if err != nil {
		return fmt.Errorf("get spot instruments: %w", err)
	}

	linearInstruments, err := client.GetInstrumentList(
		ctx,
		bybit.CategoryLinear,
	)
	if err != nil {
		return fmt.Errorf("get linear instruments: %w", err)
	}

	pairs := bybit.FindCommonUSDTPerpetualPairs(
		spotInstruments,
		linearInstruments,
	)

	// 주문 제약조건이 정상적으로 확인되는 종목만 사용한다.
	validPairs := make([]bybit.InstrumentPair, 0, len(pairs))

	for _, pair := range pairs {
		if err := pair.Spot.Validate(bybit.CategorySpot); err != nil {
			continue
		}

		if err := pair.Linear.Validate(bybit.CategoryLinear); err != nil {
			continue
		}

		validPairs = append(validPairs, pair)
	}

	if len(validPairs) == 0 {
		return fmt.Errorf("no valid common USDT perpetual pairs")
	}

	fmt.Printf("Spot Instruments: %d\n", len(spotInstruments))
	fmt.Printf("Linear Instruments: %d\n", len(linearInstruments))
	fmt.Printf("Common Valid Pairs: %d\n", len(validPairs))

	spotTickers, err := client.GetTickers(
		ctx,
		bybit.CategorySpot,
	)
	if err != nil {
		return fmt.Errorf("get spot tickers: %w", err)
	}

	linearTickers, err := client.GetTickers(
		ctx,
		bybit.CategoryLinear,
	)
	if err != nil {
		return fmt.Errorf("get linear tickers: %w", err)
	}

	candidates, err := bybit.RankBasisCandidates(
		validPairs,
		spotTickers,
		linearTickers,
		top10Limit,
	)
	if err != nil {
		return fmt.Errorf("rank basis candidates: %w", err)
	}

	if len(candidates) == 0 {
		return fmt.Errorf("no valid basis candidates")
	}

	symbols := make([]string, 0, len(candidates))
	selected := make(map[string]struct{}, len(candidates))

	fmt.Println("--------------------------------")
	fmt.Println("INITIAL TOP10 CANDIDATES")
	fmt.Println("--------------------------------")
	fmt.Printf("%-5s %-15s %15s\n", "Rank", "Symbol", "Mid Basis")

	for i, candidate := range candidates {
		fmt.Printf(
			"%-5d %-15s %14.5f%%\n",
			i+1,
			candidate.Symbol,
			candidate.MidBasis,
		)

		symbols = append(symbols, candidate.Symbol)
		selected[candidate.Symbol] = struct{}{}
	}

	fmt.Println("--------------------------------")

	streams := make(map[bybit.Category]*bybit.Stream)

	for _, category := range []bybit.Category{
		bybit.CategorySpot,
		bybit.CategoryLinear,
	} {
		stream, err := client.ConnectOrderbookStreamMulti(
			ctx,
			category,
			symbols,
			environment,
		)
		if err != nil {
			for _, opened := range streams {
				_ = opened.Close()
			}

			return fmt.Errorf(
				"connect %s websocket: %w",
				category,
				err,
			)
		}

		streams[category] = stream
	}

	defer func() {
		for _, stream := range streams {
			_ = stream.Close()
		}
	}()

	fmt.Println("Spot WebSocket: CONNECTED")
	fmt.Println("Linear WebSocket: CONNECTED")
	fmt.Println("--------------------------------")
	fmt.Println("Receiving TOP10 orderbooks...")
	fmt.Println("--------------------------------")

	updates := make(chan top10MarketUpdate, 1000)

	for category, stream := range streams {
		go func(category bybit.Category, stream *bybit.Stream) {
			err := stream.RunOrderbook(
				ctx,
				func(book *bybit.OrderbookMessage) error {
					if _, exists := selected[book.Data.Symbol]; !exists {
						return nil
					}

					update := top10MarketUpdate{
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
				case updates <- top10MarketUpdate{
					category: category,
					err:      err,
				}:
				case <-ctx.Done():
				}
			}
		}(category, stream)
	}

	latest := make(map[string]map[bybit.Category]top10MarketUpdate)
	lastPrint := time.Time{}

	for {
		select {
		case <-ctx.Done():
			fmt.Println("--------------------------------")
			fmt.Println("TOP10 Market Data Collection: COMPLETED")
			return nil

		case update := <-updates:
			if update.err != nil {
				return fmt.Errorf(
					"%s websocket: %w",
					update.category,
					update.err,
				)
			}

			symbol := update.orderbook.Data.Symbol

			if latest[symbol] == nil {
				latest[symbol] = make(
					map[bybit.Category]top10MarketUpdate,
				)
			}

			latest[symbol][update.category] = update

			now := time.Now()

			if !lastPrint.IsZero() &&
				now.Sub(lastPrint) < top10PrintPeriod {
				continue
			}

			if printTop10Live(candidates, latest, now) {
				lastPrint = now
			}
		}
	}
}

func printTop10Live(
	candidates []bybit.BasisCandidate,
	latest map[string]map[bybit.Category]top10MarketUpdate,
	now time.Time,
) bool {
	type liveBasis struct {
		symbol            string
		midBasis          float64
		spotBuyLinearSell float64
		linearBuySpotSell float64
	}

	results := make([]liveBasis, 0, len(candidates))

	for _, candidate := range candidates {
		markets := latest[candidate.Symbol]

		spot, spotOK := markets[bybit.CategorySpot]
		linear, linearOK := markets[bybit.CategoryLinear]

		if !spotOK || !linearOK {
			continue
		}

		if now.Sub(spot.receivedAt) > orderbookMaxAge ||
			now.Sub(linear.receivedAt) > orderbookMaxAge {
			continue
		}

		spotBid, err := strconv.ParseFloat(
			spot.orderbook.Data.Bids[0][0],
			64,
		)
		if err != nil || spotBid <= 0 {
			continue
		}

		spotAsk, err := strconv.ParseFloat(
			spot.orderbook.Data.Asks[0][0],
			64,
		)
		if err != nil || spotAsk <= 0 {
			continue
		}

		linearBid, err := strconv.ParseFloat(
			linear.orderbook.Data.Bids[0][0],
			64,
		)
		if err != nil || linearBid <= 0 {
			continue
		}

		linearAsk, err := strconv.ParseFloat(
			linear.orderbook.Data.Asks[0][0],
			64,
		)
		if err != nil || linearAsk <= 0 {
			continue
		}

		spotMid := (spotBid + spotAsk) / 2
		linearMid := (linearBid + linearAsk) / 2

		midBasis := (linearMid - spotMid) / spotMid * 100

		results = append(results, liveBasis{
			symbol:            candidate.Symbol,
			midBasis:          midBasis,
			spotBuyLinearSell: (linearBid - spotAsk) / spotAsk * 100,
			linearBuySpotSell: (spotBid - linearAsk) / linearAsk * 100,
		})
	}

	if len(results) == 0 {
		return false
	}

	fmt.Println()
	fmt.Println("==========================================================================")
	fmt.Println("TOP10 LIVE BASIS")
	fmt.Println("==========================================================================")
	fmt.Printf(
		"%-14s %12s %16s %16s\n",
		"Symbol",
		"Mid Basis",
		"Spot Buy / Linear Sell",
		"Linear Buy / Spot Sell",
	)
	fmt.Println("--------------------------------------------------------------------------")

	for _, result := range results {
		fmt.Printf(
			"%-14s %11.5f%% %15.5f%% %15.5f%%\n",
			result.symbol,
			result.midBasis,
			result.spotBuyLinearSell,
			result.linearBuySpotSell,
		)
	}

	fmt.Println("==========================================================================")

	return true
}
