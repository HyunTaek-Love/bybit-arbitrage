package main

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
	symbol    string
	midBasis  float64
	grossEdge float64
	totalCost float64
	netEdge   float64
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

	fmt.Println("Trading Cost Assumptions")
	fmt.Printf("Spot Fee:       %.4f%% / fill\n", costRates.SpotFeeRatePct)
	fmt.Printf("Linear Fee:     %.4f%% / fill\n", costRates.LinearFeeRatePct)
	fmt.Printf("Spot Slippage:  %.4f%% / fill\n", costRates.SpotSlippagePct)
	fmt.Printf("Linear Slippage:%.4f%% / fill\n", costRates.LinearSlippagePct)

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

	// 주력 전략: 현물 매수 + 선물 매도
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

	// 주력 전략 후보만 웹소켓 구독 대상으로 사용한다.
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
	fmt.Printf(
		"%-5s %-15s %14s\n",
		"Rank",
		"Symbol",
		"Gross Edge",
	)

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
	fmt.Println("Receiving MAIN TOP10 orderbooks...")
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

	latest := make(
		map[string]map[bybit.Category]top10MarketUpdate,
	)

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

		spotBid, err := strconv.ParseFloat(
			spotData.Bids[0][0],
			64,
		)
		if err != nil || spotBid <= 0 {
			continue
		}

		spotAsk, err := strconv.ParseFloat(
			spotData.Asks[0][0],
			64,
		)
		if err != nil || spotAsk <= 0 {
			continue
		}

		linearBid, err := strconv.ParseFloat(
			linearData.Bids[0][0],
			64,
		)
		if err != nil || linearBid <= 0 {
			continue
		}

		linearAsk, err := strconv.ParseFloat(
			linearData.Asks[0][0],
			64,
		)
		if err != nil || linearAsk <= 0 {
			continue
		}

		if spotBid > spotAsk || linearBid > linearAsk {
			continue
		}

		spotMid := (spotBid + spotAsk) / 2
		linearMid := (linearBid + linearAsk) / 2

		midBasis := (linearMid - spotMid) / spotMid * 100

		// 현물 매수(Ask) + 선물 매도(Bid)
		grossEdge := (linearBid - spotAsk) / spotAsk * 100

		costEstimate, err := bybit.CalculateRoundTripCosts(
			grossEdge,
			costRates,
		)
		if err != nil {
			continue
		}

		results = append(results, liveBasis{
			symbol:    candidate.Symbol,
			midBasis:  midBasis,
			grossEdge: grossEdge,
			totalCost: costEstimate.TotalCostPct,
			netEdge:   costEstimate.EstimatedNetPct,
		})
	}

	if len(results) == 0 {
		return false
	}

	// 예상 순괴리율이 높은 순서로 정렬한다.
	sort.Slice(results, func(i, j int) bool {
		if results[i].netEdge == results[j].netEdge {
			return results[i].grossEdge > results[j].grossEdge
		}

		return results[i].netEdge > results[j].netEdge
	})

	fmt.Println()
	fmt.Println("==========================================================================")
	fmt.Println("MAIN TOP10 LIVE BASIS")
	fmt.Println("==========================================================================")
	fmt.Printf(
		"%-13s %11s %11s %11s %11s\n",
		"Symbol",
		"Mid Basis",
		"Gross",
		"Cost",
		"Net",
	)
	fmt.Println("--------------------------------------------------------------------------")

	for i, result := range results {
		fmt.Printf(
			"%-13s %10.5f%% %10.5f%% %10.5f%% %10.5f%%\n",
			result.symbol,
			result.midBasis,
			result.grossEdge,
			result.totalCost,
			result.netEdge,
		)

		if i+1 >= top10Limit {
			break
		}
	}

	fmt.Println("==========================================================================")

	return true
}

// 환경변수로 비용률을 변경할 수 있다.
// 단위는 모두 퍼센트(%)이며, 개별 체결당 비용이다.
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

	// 계산 함수에서 음수, NaN, Inf를 검증한다.
	if _, err := bybit.CalculateRoundTripCosts(
		0,
		rates,
	); err != nil {
		return bybit.TradingCostRates{}, err
	}

	return rates, nil
}
