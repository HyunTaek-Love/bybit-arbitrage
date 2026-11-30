package bybit

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
)

type Category string

const (
	CategorySpot   Category = "spot"
	CategoryLinear Category = "linear"
)

type Instrument struct {
	Symbol        string `json:"symbol"`
	Status        string `json:"status"`
	BaseCoin      string `json:"baseCoin"`
	QuoteCoin     string `json:"quoteCoin"`
	PriceFilter   PriceFilter   `json:"priceFilter"`
	LotSizeFilter LotSizeFilter `json:"lotSizeFilter"`
}

type PriceFilter struct {
	TickSize string `json:"tickSize"`
}

type LotSizeFilter struct {
	// Linear fields
	MinOrderQty     string `json:"minOrderQty"`
	QtyStep         string `json:"qtyStep"`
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