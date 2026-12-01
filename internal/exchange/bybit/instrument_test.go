package bybit

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestGetInstrumentInfo(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/v5/market/instruments-info" {
				t.Errorf("unexpected path: %s", r.URL.Path)
			}

			if r.URL.Query().Get("category") != "linear" {
				t.Errorf("unexpected category")
			}

			if r.URL.Query().Get("symbol") != "BTCUSDT" {
				t.Errorf("unexpected symbol")
			}

			w.Header().Set("Content-Type", "application/json")

			_, _ = w.Write([]byte(`{
				"retCode": 0,
				"retMsg": "OK",
				"result": {
					"category": "linear",
					"list": [
						{
							"symbol": "BTCUSDT",
							"status": "Trading",
							"baseCoin": "BTC",
							"quoteCoin": "USDT",
							"priceFilter": {
								"tickSize": "0.10"
							},
							"lotSizeFilter": {
								"minOrderQty": "0.001",
								"qtyStep": "0.001",
								"minNotionalValue": "5"
							}
						}
					]
				},
				"time": 1796000000000
			}`))
		},
	))
	defer server.Close()

	client := &Client{
		baseURL: server.URL,
		httpClient: &http.Client{
			Timeout: 5 * time.Second,
		},
	}

	instruments, err := client.GetInstrumentInfo(
		context.Background(),
		CategoryLinear,
		"BTCUSDT",
	)
	if err != nil {
		t.Fatalf("GetInstrumentInfo failed: %v", err)
	}

	if len(instruments) != 1 {
		t.Fatalf("expected 1 instrument, got %d", len(instruments))
	}

	instrument := instruments[0]

	if instrument.Symbol != "BTCUSDT" {
		t.Errorf("unexpected symbol: %s", instrument.Symbol)
	}

	if instrument.PriceFilter.TickSize != "0.10" {
		t.Errorf("unexpected tick size: %s", instrument.PriceFilter.TickSize)
	}

	if instrument.LotSizeFilter.QtyStep != "0.001" {
		t.Errorf("unexpected qty step: %s", instrument.LotSizeFilter.QtyStep)
	}
}

func TestGetInstrumentInfoInvalidCategory(t *testing.T) {
	client := NewTestnetClient()

	_, err := client.GetInstrumentInfo(
		context.Background(),
		Category("invalid"),
		"BTCUSDT",
	)

	if err == nil {
		t.Fatal("expected error for invalid category")
	}
}

func TestInstrumentValidateSpot(t *testing.T) {
	instrument := Instrument{
		Symbol: "BTCUSDT",
		Status: "Trading",
		PriceFilter: PriceFilter{
			TickSize: "0.1",
		},
		LotSizeFilter: LotSizeFilter{
			BasePrecision:  "0.000001",
			QuotePrecision: "0.0000001",
			MinOrderAmt:    "5",
		},
	}

	if err := instrument.Validate(CategorySpot); err != nil {
		t.Fatalf("spot validation failed: %v", err)
	}
}

func TestInstrumentValidateLinear(t *testing.T) {
	instrument := Instrument{
		Symbol: "BTCUSDT",
		Status: "Trading",
		PriceFilter: PriceFilter{
			TickSize: "0.1",
		},
		LotSizeFilter: LotSizeFilter{
			MinOrderQty:      "0.001",
			QtyStep:          "0.001",
			MinNotionalValue: "5",
		},
	}

	if err := instrument.Validate(CategoryLinear); err != nil {
		t.Fatalf("linear validation failed: %v", err)
	}
}

func TestInstrumentValidateInvalidStatus(t *testing.T) {
	instrument := Instrument{
		Symbol: "BTCUSDT",
		Status: "Closed",
		PriceFilter: PriceFilter{
			TickSize: "0.1",
		},
	}

	if err := instrument.Validate(CategorySpot); err == nil {
		t.Fatal("expected error for non-trading instrument")
	}
}

func TestInstrumentValidateMissingConstraint(t *testing.T) {
	instrument := Instrument{
		Symbol: "BTCUSDT",
		Status: "Trading",
		PriceFilter: PriceFilter{
			TickSize: "0.1",
		},
	}

	if err := instrument.Validate(CategoryLinear); err == nil {
		t.Fatal("expected error for missing order constraints")
	}
}
