package bybit

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"strconv"
)

type Category string

const (
	CategorySpot   Category = "spot"
	CategoryLinear Category = "linear"
)

type Instrument struct {
	Symbol        string        `json:"symbol"`
	Status        string        `json:"status"`
	BaseCoin      string        `json:"baseCoin"`
	QuoteCoin     string        `json:"quoteCoin"`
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
	List []Instrument `json:"list"`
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
