<![CDATA[package main

import (
	"context"
	"fmt"
	"os"
	"sort"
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

type liveBasis struct {
	symbol string

	midBasis  float64
	grossEdge float64
	totalCost float64
	netEdge   float64

	spotAveragePrice   float64
	linearAveragePrice float64

	spotLevelsUsed   int
	linearLevelsUsed int

	baseQuantity float64
}

func runTop10(
	ctx context.Context,
	client *bybit.Client,
	environment string,
) error {
	fmt.Println("--------------------------------")
	fmt.Println("TOP10 MARKET SCAN")
	fmt.Println("--------------------------------")

	costRates, err := loadTop10CostRates()
	if err != nil {
		return fmt.Errorf("load trading cost rates: %w", err)
	}

	targetNotional, err := loadOrderNotional()
	if err != nil {
		return fmt.Errorf("load order notional: %w", err)
	}

	fmt.Println("Execution Settings")
	fmt.Printf("Target Notional: %.2f USDT\n", targetNotional)
	fmt.Printf("Spot Fee: %.4f%% / fill\n", costRates.SpotFeeRatePct)
	fmt.Printf("Linear Fee: %.4f%% / fill\n", costRates.LinearFeeRatePct)
	fmt.Printf("Spot Exit Slippage: %.4f%%\n", costRates.SpotSlippagePct)
	fmt.Printf("Linear Exit Slippage: %.4f%%\n", costRates.LinearSlippagePct)
	fmt.Println("Orderbook Depth: 50 levels")
	fmt.Println("--------------------------------")

	spotInstruments, err := client.GetInstrumentList(ctx, bybit.CategorySpot)
	if err != nil {
		return fmt.Errorf("get spot instruments: %w", err)
	}

	linearInstruments, err := client.GetInstrumentList(ctx, bybit.CategoryLinear)
	if err != nil {
		return fmt.Errorf("get linear instruments: %w", err)
	}

	pairs := bybit.FindCommonUSDTPerpetualPairs(
		spotInstruments,
		linearInstruments,
	)

	validPairs := make([]bybit.InstrumentPair, 0, len(pairs))

	for _, pair := range pairs {
		if pair.Spot.Validate(bybit.CategorySpot) != nil {
			continue
		}
		if pair.Linear.Validate(bybit.CategoryLinear) != nil {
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

	spotTickers, err := client.GetTickers(ctx, bybit.CategorySpot)
	if err != nil {
		return fmt.Errorf("get spot tickers: %w", err)
	}

	linearTickers, err := client.GetTickers(ctx, bybit.CategoryLinear)
	if err != nil {
		return fmt.Errorf("get linear tickers: %w", err)
	}

	mainCandidates, err := bybit.RankSpotBuyLinearSellCandidates(
		validPairs,
		spotTickers,
		linearTickers,
		top10Limit,
	)
	if err != nil {
		return fmt.Errorf("rank main candidates: %w", err)
	}

	if len(mainCandidates) == 0 {
		return fmt.Errorf("no positive spot buy / linear sell candidates")
	}

	symbols := make([]string, 0, len(mainCandidates))
	selected := make(map[string]struct{}, len(mainCandidates))

	for _, candidate := range mainCandidates {
		if _, exists := selected[candidate.Symbol]; exists {
			continue
		}

		selected[candidate.Symbol] = struct{}{}
		symbols = append(symbols, candidate.Symbol)
	}

	fmt.Println("--------------------------------")
	fmt.Println("INITIAL MAIN TOP10")
	fmt.Println("--------------------------------")
	fmt.Printf("%-5s %-15s %14s\n", "Rank", "Symbol", "Gross Edge")

	for i, candidate := range mainCandidates {
		fmt.Printf(
			"%-5d %-15s %13.5f%%\n",
			i+1,
			candidate.Symbol,
			candidate.SpotBuyLinearSellEdge,
		)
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

			return fmt.Errorf("connect %s websocket: %w", category, err)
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
	fmt.Println("Receiving 50-level orderbooks...")
	fmt.Println("--------------------------------")

	updates := make(chan top10MarketUpdate, 1000)

	for category, stream := range streams {
		go func(category bybit.Category, stream *bybit.Stream) {
			err := stream.RunOrderbook(
				ctx,
				func(book *bybit.OrderbookMessage) error {
					if book == nil {
						return nil
					}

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

			if update.orderbook == nil {
				continue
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

			if printTop10Live(
				mainCandidates,
				latest,
				now,
				costRates,
				targetNotional,
			) {
				lastPrint = now
			}
		}
	}
}

func printTop10Live(
	mainCandidates []bybit.BasisCandidate,
	latest map[string]map[bybit.Category]top10MarketUpdate,
	now time.Time,
	costRates bybit.TradingCostRates,
	targetNotional float64,
) bool {
	results := make([]liveBasis, 0, len(mainCandidates))

	for _, candidate := range mainCandidates {
		markets := latest[candidate.Symbol]

		spot, spotOK := markets[bybit.CategorySpot]
		linear, linearOK := markets[bybit.CategoryLinear]

		if !spotOK || !linearOK {
			continue
		}

		if spot.orderbook == nil || linear.orderbook == nil {
			continue
		}

		if now.Sub(spot.receivedAt) > orderbookMaxAge ||
			now.Sub(linear.receivedAt) > orderbookMaxAge {
			continue
		}

		spotData := spot.orderbook.Data
		linearData := linear.orderbook.Data

		if len(spotData.Bids) == 0 ||
			len(spotData.Asks) == 0 ||
			len(linearData.Bids) == 0 ||
			len(linearData.Asks) == 0 {
			continue
		}

		spotBid, err := strconv.ParseFloat(spotData.Bids[0][0], 64)
		if err != nil || spotBid <= 0 {
			continue
		}

		spotAsk, err := strconv.ParseFloat(spotData.Asks[0][0], 64)
		if err != nil || spotAsk <= 0 {
			continue
		}

		linearBid, err := strconv.ParseFloat(linearData.Bids[0][0], 64)
		if err != nil || linearBid <= 0 {
			continue
		}

		linearAsk, err := strconv.ParseFloat(linearData.Asks[0][0], 64)
		if err != nil || linearAsk <= 0 {
			continue
		}

		if spotBid > spotAsk || linearBid > linearAsk {
			continue
		}

		spotMid := (spotBid + spotAsk) / 2
		linearMid := (linearBid + linearAsk) / 2
		midBasis := (linearMid - spotMid) / spotMid * 100

		execution, err := bybit.CalculateHedgedExecution(
			spotData.Asks,
			linearData.Bids,
			targetNotional,
		)
		if err != nil {
			// 목표 수량을 양쪽 시장에서 모두 체결할 수 없는 종목은 제외.
			continue
		}

		costEstimate, err := bybit.CalculateRoundTripCosts(
			execution.GrossEdgePct,
			costRates,
		)
		if err != nil {
			continue
		}

		results = append(results, liveBasis{
			symbol: candidate.Symbol,

			midBasis:  midBasis,
			grossEdge: execution.GrossEdgePct,
			totalCost: costEstimate.TotalCostPct,
			netEdge:   costEstimate.EstimatedNetPct,

			spotAveragePrice:   execution.SpotBuy.AveragePrice,
			linearAveragePrice: execution.LinearSell.AveragePrice,

			spotLevelsUsed:   execution.SpotBuy.LevelsUsed,
			linearLevelsUsed: execution.LinearSell.LevelsUsed,

			baseQuantity: execution.TargetBaseQuantity,
		})
	}

	if len(results) == 0 {
		return false
	}

	sort.Slice(results, func(i, j int) bool {
		if results[i].netEdge == results[j].netEdge {
			return results[i].grossEdge > results[j].grossEdge
		}
		return results[i].netEdge > results[j].netEdge
	})

	fmt.Println()
	fmt.Println("==============================================================================================")
	fmt.Printf(
		"MAIN TOP10 LIVE BASIS | Target: %.2f USDT\n",
		targetNotional,
	)
	fmt.Println("==============================================================================================")
	fmt.Printf(
		"%-12s %10s %10s %10s %10s %11s %11s %7s\n",
		"Symbol",
		"MidBasis",
		"Gross",
		"Cost",
		"Net",
		"Spot Avg",
		"Linear Avg",
		"Levels",
	)
	fmt.Println("----------------------------------------------------------------------------------------------")

	for i, result := range results {
		fmt.Printf(
			"%-12s %9.4f%% %9.4f%% %9.4f%% %9.4f%% %11.6f %11.6f %3d/%-3d\n",
			result.symbol,
			result.midBasis,
			result.grossEdge,
			result.totalCost,
			result.netEdge,
			result.spotAveragePrice,
			result.linearAveragePrice,
			result.spotLevelsUsed,
			result.linearLevelsUsed,
		)

		if i+1 >= top10Limit {
			break
		}
	}

	fmt.Println("==============================================================================================")

	return true
}

func loadTop10CostRates() (bybit.TradingCostRates, error) {
	rates := bybit.TradingCostRates{
		SpotFeeRatePct:    0.10,
		LinearFeeRatePct:  0.055,
		SpotSlippagePct:   0.02,
		LinearSlippagePct: 0.02,
	}

	values := []struct {
		name string
		dest *float64
	}{
		{"SPOT_FEE_RATE_PCT", &rates.SpotFeeRatePct},
		{"LINEAR_FEE_RATE_PCT", &rates.LinearFeeRatePct},
		{"SPOT_SLIPPAGE_PCT", &rates.SpotSlippagePct},
		{"LINEAR_SLIPPAGE_PCT", &rates.LinearSlippagePct},
	}

	for _, item := range values {
		value, exists := os.LookupEnv(item.name)
		if !exists || value == "" {
			continue
		}

		parsed, err := strconv.ParseFloat(value, 64)
		if err != nil {
			return bybit.TradingCostRates{}, fmt.Errorf(
				"invalid %s: %w",
				item.name,
				err,
			)
		}

		*item.dest = parsed
	}

	if _, err := bybit.CalculateRoundTripCosts(0, rates); err != nil {
		return bybit.TradingCostRates{}, err
	}

	return rates, nil
}

func loadOrderNotional() (float64, error) {
	const defaultNotional = 1000.0

	value, exists := os.LookupEnv("ORDER_NOTIONAL_USDT")
	if !exists || value == "" {
		return defaultNotional, nil
	}

	notional, err := strconv.ParseFloat(value, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid ORDER_NOTIONAL_USDT: %w", err)
	}

	if notional <= 0 ||
		notional != notional ||
		notional > 1e12 {
		return 0, fmt.Errorf("ORDER_NOTIONAL_USDT must be positive and finite")
	}

	return notional, nil
}
]]>