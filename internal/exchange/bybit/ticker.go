package bybit

import (
	"context"
	"encoding/json"
	"fmt"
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
}

// 공통 현물·무기한 선물 종목을 중간가격 괴리율 절댓값 기준으로 정렬한다.
// 이 순위는 후보 선별용이며 실제 체결 수익률을 의미하지 않는다.
func RankBasisCandidates(
	pairs []InstrumentPair,
	spotTickers []Ticker,
	linearTickers []Ticker,
	limit int,
) ([]BasisCandidate, error) {
	if limit <= 0 {
		return nil, fmt.Errorf("limit must be greater than zero")
	}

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
		if err != nil {
			return nil, fmt.Errorf(
				"invalid spot bid for %s: %w",
				pair.Symbol,
				err,
			)
		}

		spotAsk, err := strconv.ParseFloat(spot.Ask1Price, 64)
		if err != nil {
			return nil, fmt.Errorf(
				"invalid spot ask for %s: %w",
				pair.Symbol,
				err,
			)
		}

		linearBid, err := strconv.ParseFloat(linear.Bid1Price, 64)
		if err != nil {
			return nil, fmt.Errorf(
				"invalid linear bid for %s: %w",
				pair.Symbol,
				err,
			)
		}

		linearAsk, err := strconv.ParseFloat(linear.Ask1Price, 64)
		if err != nil {
			return nil, fmt.Errorf(
				"invalid linear ask for %s: %w",
				pair.Symbol,
				err,
			)
		}

		if spotBid <= 0 || spotAsk <= 0 ||
			linearBid <= 0 || linearAsk <= 0 {
			continue
		}

		spotMid := (spotBid + spotAsk) / 2
		linearMid := (linearBid + linearAsk) / 2

		midBasis := (linearMid - spotMid) / spotMid * 100

		candidates = append(candidates, BasisCandidate{
			Symbol:      pair.Symbol,
			Spot:        spot,
			Linear:      linear,
			MidBasis:    midBasis,
			AbsMidBasis: absFloat64(midBasis),
		})
	}

	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].AbsMidBasis == candidates[j].AbsMidBasis {
			return candidates[i].Symbol < candidates[j].Symbol
		}
		return candidates[i].AbsMidBasis > candidates[j].AbsMidBasis
	})

	if len(candidates) > limit {
		candidates = candidates[:limit]
	}

	return candidates, nil
}

func absFloat64(value float64) float64 {
	if value < 0 {
		return -value
	}
	return value
}
