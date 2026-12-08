package main

import (
	"context"
	"fmt"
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
	symbol            string
	midBasis          float64
	spotBuyLinearSell float64
	linearBuySpotSell float64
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

	// 전략 1: 현물 매수 + 선물 매도
	mainCandidates, err := bybit.RankSpotBuyLinearSellCandidates(
		validPairs,
		spotTickers,
		linearTickers,
		top10Limit,
	)
	if err != nil {
		return fmt.Errorf("rank main candidates: %w", err)
	}

	// 전략 2: 현물 매도 + 선물 매수
	// 현물 공매도 가능 여부는 아직 검증되지 않은 참고 전략이다.
	referenceCandidates, err := bybit.RankSpotSellLinearBuyCandidates(
		validPairs,
		spotTickers,
		linearTickers,
		top10Limit,
	)
	if err != nil {
		return fmt.Errorf("rank reference candidates: %w", err)
	}

	if len(mainCandidates) == 0 && len(referenceCandidates) == 0 {
		return fmt.Errorf("no positive entry edge candidates")
	}

	// 두 전략의 종목을 합쳐 웹소켓 구독 대상을 만든다.
	symbols := make([]string, 0, top10Limit*2)
	selected := make(map[string]struct{}, top10Limit*2)

	addCandidates := func(candidates []bybit.BasisCandidate) {
		for _, candidate := range candidates {
			if _, exists := selected[candidate.Symbol]; exists {
				continue
			}

			selected[candidate.Symbol] = struct{}{}
			symbols = append(symbols, candidate.Symbol)
		}
	}

	addCandidates(mainCandidates)
	addCandidates(referenceCandidates)

	// 초기 REST 스냅샷 기준 후보 출력
	fmt.Println("--------------------------------")
	fmt.Println("INITIAL TOP10")
	fmt.Println("--------------------------------")

	fmt.Println("[MAIN] Spot Buy + Linear Sell")
	fmt.Printf("%-5s %-15s %15s\n", "Rank", "Symbol", "Entry Edge")

	for i, candidate := range mainCandidates {
		fmt.Printf(
			"%-5d %-15s %14.5f%%\n",
			i+1,
			candidate.Symbol,
			candidate.SpotBuyLinearSellEdge,
		)
	}

	fmt.Println("--------------------------------")
	fmt.Println("[REFERENCE] Spot Sell + Linear Buy")
	fmt.Printf("%-5s %-15s %15s\n", "Rank", "Symbol", "Entry Edge")

	for i, candidate := range referenceCandidates {
		fmt.Printf(
			"%-5d %-15s %14.5f%%\n",
			i+1,
			candidate.Symbol,
			candidate.SpotSellLinearBuyEdge,
		)
	}

	fmt.Println("--------------------------------")

	// Spot과 Linear 웹소켓 연결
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

	// 각 웹소켓의 호가 데이터를 수신한다.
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

			// 콘솔 출력은 최대 초당 한 번으로 제한한다.
			if !lastPrint.IsZero() &&
				now.Sub(lastPrint) < top10PrintPeriod {
				continue
			}

			if printTop10Live(
				mainCandidates,
				referenceCandidates,
				latest,
				now,
			) {
				lastPrint = now
			}
		}
	}
}

func printTop10Live(
	mainCandidates []bybit.BasisCandidate,
	referenceCandidates []bybit.BasisCandidate,
	latest map[string]map[bybit.Category]top10MarketUpdate,
	now time.Time,
) bool {
	// 각 후보 종목의 최신 호가를 이용해 실시간 괴리율을 계산한다.
	buildResults := func(
		candidates []bybit.BasisCandidate,
	) []liveBasis {
		results := make([]liveBasis, 0, len(candidates))

		for _, candidate := range candidates {
			markets := latest[candidate.Symbol]

			spot, spotOK := markets[bybit.CategorySpot]
			linear, linearOK := markets[bybit.CategoryLinear]

			if !spotOK || !linearOK {
				continue
			}

			if spot.orderbook == nil || linear.orderbook == nil {
				continue
			}

			// 오래된 호가 데이터는 제외한다.
			if now.Sub(spot.receivedAt) > orderbookMaxAge ||
				now.Sub(linear.receivedAt) > orderbookMaxAge {
				continue
			}

			spotData := spot.orderbook.Data
			linearData := linear.orderbook.Data

			// 호가 배열이 비어 있으면 제외한다.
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

			// 비정상적인 호가는 제외한다.
			if spotBid > spotAsk || linearBid > linearAsk {
				continue
			}

			spotMid := (spotBid + spotAsk) / 2
			linearMid := (linearBid + linearAsk) / 2

			midBasis := (linearMid - spotMid) / spotMid * 100

			// 현물 매수(Ask) + 선물 매도(Bid)
			spotBuyLinearSell := (linearBid - spotAsk) / spotAsk * 100

			// 현물 매도(Bid) + 선물 매수(Ask)
			linearBuySpotSell := (spotBid - linearAsk) / linearAsk * 100

			results = append(results, liveBasis{
				symbol:            candidate.Symbol,
				midBasis:          midBasis,
				spotBuyLinearSell: spotBuyLinearSell,
				linearBuySpotSell: linearBuySpotSell,
			})
		}

		return results
	}

	mainResults := buildResults(mainCandidates)
	referenceResults := buildResults(referenceCandidates)

	if len(mainResults) == 0 && len(referenceResults) == 0 {
		return false
	}

	// 최신 실시간 진입 괴리율 기준으로 다시 정렬한다.
	sort.Slice(mainResults, func(i, j int) bool {
		return mainResults[i].spotBuyLinearSell >
			mainResults[j].spotBuyLinearSell
	})

	sort.Slice(referenceResults, func(i, j int) bool {
		return referenceResults[i].linearBuySpotSell >
			referenceResults[j].linearBuySpotSell
	})

	fmt.Println()
	fmt.Println("==========================================================================")
	fmt.Println("TOP10 LIVE BASIS")
	fmt.Println("==========================================================================")

	// 전략 1: 현물 매수 + 선물 매도
	if len(mainResults) > 0 {
		fmt.Println("[MAIN] Spot Buy + Linear Sell")
		fmt.Printf(
			"%-14s %12s %15s\n",
			"Symbol",
			"Mid Basis",
			"Entry Edge",
		)
		fmt.Println("--------------------------------------------------------------------------")

		for i, result := range mainResults {
			fmt.Printf(
				"%-14s %11.5f%% %14.5f%%\n",
				result.symbol,
				result.midBasis,
				result.spotBuyLinearSell,
			)

			if i+1 >= top10Limit {
				break
			}
		}
	}

	// 전략 2: 현물 매도 + 선물 매수
	if len(referenceResults) > 0 {
		fmt.Println("[REFERENCE] Spot Sell + Linear Buy")
		fmt.Printf(
			"%-14s %12s %15s\n",
			"Symbol",
			"Mid Basis",
			"Entry Edge",
		)
		fmt.Println("--------------------------------------------------------------------------")

		for i, result := range referenceResults {
			fmt.Printf(
				"%-14s %11.5f%% %14.5f%%\n",
				result.symbol,
				result.midBasis,
				result.linearBuySpotSell,
			)

			if i+1 >= top10Limit {
				break
			}
		}
	}

	fmt.Println("==========================================================================")

	return true
}
