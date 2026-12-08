package bybit

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/url"
	"sort"
	"strconv"
)

type Ticker struct {
	Symbol    string `json:"symbol"`
	Bid1Price string `json:"bid1Price"`
	Ask1Price string `json:"ask1Price"`
}

type tickerListResult struct {
	List []Ticker `json:"list"`
}

// category의 전체 티커 스냅샷을 조회한다.
func (c *Client) GetTickers(
	ctx context.Context,
	category Category,
) ([]Ticker, error) {
	if category != CategorySpot && category != CategoryLinear {
		return nil, fmt.Errorf("unsupported category: %s", category)
	}

	params := url.Values{}
	params.Set("category", string(category))

	endpoint := c.baseURL + "/v5/market/tickers?" + params.Encode()

	req, err := newGetRequest(ctx, endpoint)
	if err != nil {
		return nil, err
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("send ticker request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		return nil, fmt.Errorf(
			"unexpected HTTP status: %d",
			resp.StatusCode,
		)
	}

	var apiResult apiResponse

	if err := json.NewDecoder(resp.Body).Decode(&apiResult); err != nil {
		return nil, fmt.Errorf("decode ticker response: %w", err)
	}

	if apiResult.RetCode != 0 {
		return nil, fmt.Errorf(
			"bybit API error: code=%d, message=%s",
			apiResult.RetCode,
			apiResult.RetMsg,
		)
	}

	var result tickerListResult

	if err := json.Unmarshal(apiResult.Result, &result); err != nil {
		return nil, fmt.Errorf("decode ticker list: %w", err)
	}

	if len(result.List) == 0 {
		return nil, fmt.Errorf(
			"ticker list is empty: category=%s",
			category,
		)
	}

	return result.List, nil
}

type BasisCandidate struct {
	Symbol      string
	Spot        Ticker
	Linear      Ticker
	MidBasis    float64
	AbsMidBasis float64

	// 현물 매수 + 선물 매도 진입 괴리율
	SpotBuyLinearSellEdge float64

	// 현물 매도 + 선물 매수 진입 괴리율
	SpotSellLinearBuyEdge float64
}

// 공통 종목의 양방향 진입 괴리율을 계산한다.
func BuildBasisCandidates(
	pairs []InstrumentPair,
	spotTickers []Ticker,
	linearTickers []Ticker,
) []BasisCandidate {
	spotMap := make(map[string]Ticker, len(spotTickers))
	for _, ticker := range spotTickers {
		spotMap[ticker.Symbol] = ticker
	}

	linearMap := make(map[string]Ticker, len(linearTickers))
	for _, ticker := range linearTickers {
		linearMap[ticker.Symbol] = ticker
	}

	candidates := make([]BasisCandidate, 0, len(pairs))

	for _, pair := range pairs {
		spot, spotOK := spotMap[pair.Symbol]
		linear, linearOK := linearMap[pair.Symbol]

		if !spotOK || !linearOK {
			continue
		}

		spotBid, err := strconv.ParseFloat(spot.Bid1Price, 64)
		if err != nil || !isPositiveFinite(spotBid) {
			continue
		}

		spotAsk, err := strconv.ParseFloat(spot.Ask1Price, 64)
		if err != nil || !isPositiveFinite(spotAsk) {
			continue
		}

		linearBid, err := strconv.ParseFloat(linear.Bid1Price, 64)
		if err != nil || !isPositiveFinite(linearBid) {
			continue
		}

		linearAsk, err := strconv.ParseFloat(linear.Ask1Price, 64)
		if err != nil || !isPositiveFinite(linearAsk) {
			continue
		}

		// 비정상적인 호가 데이터는 제외한다.
		if spotBid > spotAsk || linearBid > linearAsk {
			continue
		}

		spotMid := (spotBid + spotAsk) / 2
		linearMid := (linearBid + linearAsk) / 2

		midBasis := (linearMid - spotMid) / spotMid * 100

		// 현물 매수(Ask) + 선물 매도(Bid)
		mainEdge := (linearBid - spotAsk) / spotAsk * 100

		// 현물 매도(Bid) + 선물 매수(Ask)
		reverseEdge := (spotBid - linearAsk) / linearAsk * 100

		candidates = append(candidates, BasisCandidate{
			Symbol:                pair.Symbol,
			Spot:                  spot,
			Linear:                linear,
			MidBasis:              midBasis,
			AbsMidBasis:           absFloat64(midBasis),
			SpotBuyLinearSellEdge: mainEdge,
			SpotSellLinearBuyEdge: reverseEdge,
		})
	}

	return candidates
}

// 현물 매수 + 선물 매도 전략의 TOP 후보를 반환한다.
// 진입 괴리율이 양수인 종목만 포함한다.
func RankSpotBuyLinearSellCandidates(
	pairs []InstrumentPair,
	spotTickers []Ticker,
	linearTickers []Ticker,
	limit int,
) ([]BasisCandidate, error) {
	return rankBasisCandidates(
		pairs,
		spotTickers,
		linearTickers,
		limit,
		func(c BasisCandidate) float64 {
			return c.SpotBuyLinearSellEdge
		},
	)
}

// 현물 매도 + 선물 매수 전략의 TOP 후보를 반환한다.
// 현물 공매도 가능 여부는 아직 검증하지 않으므로 참고 지표다.
func RankSpotSellLinearBuyCandidates(
	pairs []InstrumentPair,
	spotTickers []Ticker,
	linearTickers []Ticker,
	limit int,
) ([]BasisCandidate, error) {
	return rankBasisCandidates(
		pairs,
		spotTickers,
		linearTickers,
		limit,
		func(c BasisCandidate) float64 {
			return c.SpotSellLinearBuyEdge
		},
	)
}

// 기존 호출부와 테스트의 호환성을 위한 함수.
// 기본 정렬 기준은 현물 매수 + 선물 매도 전략이다.
func RankBasisCandidates(
	pairs []InstrumentPair,
	spotTickers []Ticker,
	linearTickers []Ticker,
	limit int,
) ([]BasisCandidate, error) {
	return RankSpotBuyLinearSellCandidates(
		pairs,
		spotTickers,
		linearTickers,
		limit,
	)
}

func rankBasisCandidates(
	pairs []InstrumentPair,
	spotTickers []Ticker,
	linearTickers []Ticker,
	limit int,
	edgeSelector func(BasisCandidate) float64,
) ([]BasisCandidate, error) {
	if limit <= 0 {
		return nil, fmt.Errorf("limit must be greater than zero")
	}

	all := BuildBasisCandidates(
		pairs,
		spotTickers,
		linearTickers,
	)

	ranked := make([]BasisCandidate, 0, len(all))

	for _, candidate := range all {
		edge := edgeSelector(candidate)

		// 양수인 진입 괴리율만 기회 후보로 취급한다.
		if !isFinite(edge) || edge <= 0 {
			continue
		}

		ranked = append(ranked, candidate)
	}

	sort.Slice(ranked, func(i, j int) bool {
		left := edgeSelector(ranked[i])
		right := edgeSelector(ranked[j])

		if left == right {
			return ranked[i].Symbol < ranked[j].Symbol
		}

		return left > right
	})

	if len(ranked) > limit {
		ranked = ranked[:limit]
	}

	return ranked, nil
}

func absFloat64(value float64) float64 {
	if value < 0 {
		return -value
	}
	return value
}

func isPositiveFinite(value float64) bool {
	return value > 0 && isFinite(value)
}

func isFinite(value float64) bool {
	return !math.IsNaN(value) && !math.IsInf(value, 0)
}
