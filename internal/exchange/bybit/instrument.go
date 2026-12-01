package bybit

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strconv"
)

type Category string

const (
	CategorySpot   Category = "spot"
	CategoryLinear Category = "linear"
)

type Instrument struct {
	Symbol        string        `json:"symbol"`
	ContractType  string        `json:"contractType"`
	Status        string        `json:"status"`
	BaseCoin      string        `json:"baseCoin"`
	QuoteCoin     string        `json:"quoteCoin"`
	SettleCoin    string        `json:"settleCoin"`
	PriceFilter   PriceFilter   `json:"priceFilter"`
	LotSizeFilter LotSizeFilter `json:"lotSizeFilter"`
}

type PriceFilter struct {
	TickSize string `json:"tickSize"`
}

type LotSizeFilter struct {
	// Linear fields
	MinOrderQty      string `json:"minOrderQty"`
	QtyStep          string `json:"qtyStep"`
	MinNotionalValue string `json:"minNotionalValue"`

	// Spot fields
	BasePrecision  string `json:"basePrecision"`
	QuotePrecision string `json:"quotePrecision"`
	MinOrderAmt    string `json:"minOrderAmt"`
}

type instrumentListResult struct {
	List           []Instrument `json:"list"`
	NextPageCursor string       `json:"nextPageCursor"`
}

func (c *Client) GetInstrumentInfo(
	ctx context.Context,
	category Category,
	symbol string,
) ([]Instrument, error) {
	if category != CategorySpot && category != CategoryLinear {
		return nil, fmt.Errorf("unsupported category: %s", category)
	}

	if symbol == "" {
		return nil, fmt.Errorf("symbol is required")
	}

	params := url.Values{}
	params.Set("category", string(category))
	params.Set("symbol", symbol)

	endpoint := c.baseURL + "/v5/market/instruments-info?" + params.Encode()

	req, err := newGetRequest(ctx, endpoint)
	if err != nil {
		return nil, err
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("send request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		return nil, fmt.Errorf("unexpected HTTP status: %d", resp.StatusCode)
	}

	var apiResult apiResponse

	if err := json.NewDecoder(resp.Body).Decode(&apiResult); err != nil {
		return nil, fmt.Errorf("decode response: %w", err)
	}

	if apiResult.RetCode != 0 {
		return nil, fmt.Errorf(
			"bybit API error: code=%d, message=%s",
			apiResult.RetCode,
			apiResult.RetMsg,
		)
	}

	var result instrumentListResult

	if err := json.Unmarshal(apiResult.Result, &result); err != nil {
		return nil, fmt.Errorf("decode instrument info: %w", err)
	}

	if len(result.List) == 0 {
		return nil, fmt.Errorf(
			"instrument not found: category=%s, symbol=%s",
			category,
			symbol,
		)
	}

	return result.List, nil
}

func (c *Client) GetInstrumentList(
	ctx context.Context,
	category Category,
) ([]Instrument, error) {
	if category != CategorySpot && category != CategoryLinear {
		return nil, fmt.Errorf("unsupported category: %s", category)
	}

	var instruments []Instrument
	cursor := ""

	for {
		params := url.Values{}
		params.Set("category", string(category))

		// Linear만 페이지네이션 지원
		if category == CategoryLinear {
			params.Set("limit", "1000")

			if cursor != "" {
				params.Set("cursor", cursor)
			}
		}

		endpoint := c.baseURL +
			"/v5/market/instruments-info?" +
			params.Encode()

		req, err := newGetRequest(ctx, endpoint)
		if err != nil {
			return nil, err
		}

		resp, err := c.httpClient.Do(req)
		if err != nil {
			return nil, fmt.Errorf("send request: %w", err)
		}

		if resp.StatusCode != http.StatusOK {
			statusCode := resp.StatusCode
			resp.Body.Close()

			return nil, fmt.Errorf(
				"unexpected HTTP status: %d",
				statusCode,
			)
		}

		var apiResult apiResponse

		err = json.NewDecoder(resp.Body).Decode(&apiResult)
		resp.Body.Close()

		if err != nil {
			return nil, fmt.Errorf("decode response: %w", err)
		}

		if apiResult.RetCode != 0 {
			return nil, fmt.Errorf(
				"bybit API error: code=%d, message=%s",
				apiResult.RetCode,
				apiResult.RetMsg,
			)
		}

		var result instrumentListResult

		if err := json.Unmarshal(apiResult.Result, &result); err != nil {
			return nil, fmt.Errorf(
				"decode instrument list: %w",
				err,
			)
		}

		instruments = append(instruments, result.List...)

		// Spot은 한 번의 요청으로 종료
		if category == CategorySpot {
			break
		}

		// Linear의 다음 페이지가 없으면 종료
		if result.NextPageCursor == "" {
			break
		}

		if result.NextPageCursor == cursor {
			return nil, fmt.Errorf(
				"pagination cursor did not change: %s",
				cursor,
			)
		}

		cursor = result.NextPageCursor
	}

	if len(instruments) == 0 {
		return nil, fmt.Errorf(
			"instrument list is empty: category=%s",
			category,
		)
	}

	return instruments, nil
}

func (i Instrument) Validate(category Category) error {
	if i.Symbol == "" {
		return fmt.Errorf("instrument symbol is empty")
	}

	if i.Status != "Trading" {
		return fmt.Errorf(
			"instrument is not trading: %s",
			i.Status,
		)
	}

	if err := validatePositiveValue(
		"tickSize",
		i.PriceFilter.TickSize,
	); err != nil {
		return err
	}

	switch category {
	case CategorySpot:
		// Spot은 minOrderQty 대신 minOrderAmt를 기준으로 확인한다.
		values := map[string]string{
			"basePrecision":  i.LotSizeFilter.BasePrecision,
			"quotePrecision": i.LotSizeFilter.QuotePrecision,
			"minOrderAmt":    i.LotSizeFilter.MinOrderAmt,
		}

		for name, value := range values {
			if err := validatePositiveValue(name, value); err != nil {
				return err
			}
		}

	case CategoryLinear:
		values := map[string]string{
			"minOrderQty":      i.LotSizeFilter.MinOrderQty,
			"qtyStep":          i.LotSizeFilter.QtyStep,
			"minNotionalValue": i.LotSizeFilter.MinNotionalValue,
		}

		for name, value := range values {
			if err := validatePositiveValue(name, value); err != nil {
				return err
			}
		}

	default:
		return fmt.Errorf("unsupported category: %s", category)
	}

	return nil
}

func validatePositiveValue(name, value string) error {
	if value == "" {
		return fmt.Errorf("%s is empty", name)
	}

	number, err := strconv.ParseFloat(value, 64)
	if err != nil {
		return fmt.Errorf("%s is invalid: %w", name, err)
	}

	if number <= 0 {
		return fmt.Errorf("%s must be greater than zero", name)
	}

	return nil
}

type InstrumentPair struct {
	Symbol string
	Spot   Instrument
	Linear Instrument
}

// Spot과 USDT 무기한 선물 양쪽에서 거래 가능한 공통 종목만 반환한다.
func FindCommonUSDTPerpetualPairs(
	spotInstruments []Instrument,
	linearInstruments []Instrument,
) []InstrumentPair {
	spotMap := make(map[string]Instrument)

	for _, spot := range spotInstruments {
		if spot.Symbol == "" ||
			spot.BaseCoin == "" ||
			spot.Status != "Trading" ||
			spot.QuoteCoin != "USDT" {
			continue
		}

		spotMap[spot.Symbol] = spot
	}

	pairs := make([]InstrumentPair, 0)

	for _, linear := range linearInstruments {
		if linear.Symbol == "" ||
			linear.BaseCoin == "" ||
			linear.Status != "Trading" ||
			linear.ContractType != "LinearPerpetual" ||
			linear.QuoteCoin != "USDT" ||
			linear.SettleCoin != "USDT" {
			continue
		}

		spot, exists := spotMap[linear.Symbol]
		if !exists {
			continue
		}

		// 동일 심볼이어도 기초자산이 다르면 제외한다.
		if spot.BaseCoin != linear.BaseCoin {
			continue
		}

		pairs = append(pairs, InstrumentPair{
			Symbol: linear.Symbol,
			Spot:   spot,
			Linear: linear,
		})
	}

	sort.Slice(pairs, func(i, j int) bool {
		return pairs[i].Symbol < pairs[j].Symbol
	})

	return pairs
}
