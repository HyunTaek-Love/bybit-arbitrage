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

func TestGetInstrumentListSpot(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Query().Get("category") != "spot" {
				t.Errorf("unexpected category")
			}

			if r.URL.Query().Has("limit") {
				t.Errorf("spot request must not include limit")
			}

			if r.URL.Query().Has("cursor") {
				t.Errorf("spot request must not include cursor")
			}

			w.Header().Set("Content-Type", "application/json")

			_, _ = w.Write([]byte(`{
                "retCode": 0,
                "retMsg": "OK",
                "result": {
                    "list": [
                        {
                            "symbol": "BTCUSDT",
                            "status": "Trading",
                            "baseCoin": "BTC",
                            "quoteCoin": "USDT"
                        },
                        {
                            "symbol": "ETHUSDT",
                            "status": "Trading",
                            "baseCoin": "ETH",
                            "quoteCoin": "USDT"
                        }
                    ]
                },
                "time": 1796000000000
            }`))
		},
	))
	defer server.Close()

	client := &Client{
		baseURL:    server.URL,
		httpClient: server.Client(),
	}

	instruments, err := client.GetInstrumentList(
		context.Background(),
		CategorySpot,
	)
	if err != nil {
		t.Fatalf("GetInstrumentList failed: %v", err)
	}

	if len(instruments) != 2 {
		t.Fatalf(
			"expected 2 instruments, got %d",
			len(instruments),
		)
	}

	if instruments[0].Symbol != "BTCUSDT" {
		t.Errorf("unexpected first symbol: %s", instruments[0].Symbol)
	}
}

func TestGetInstrumentListLinearPagination(t *testing.T) {
	requestCount := 0

	server := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			requestCount++

			if r.URL.Query().Get("category") != "linear" {
				t.Errorf("unexpected category")
			}

			if r.URL.Query().Get("limit") != "1000" {
				t.Errorf("unexpected limit")
			}

			w.Header().Set("Content-Type", "application/json")

			if requestCount == 1 {
				if r.URL.Query().Has("cursor") {
					t.Errorf("first request must not include cursor")
				}

				_, _ = w.Write([]byte(`{
                    "retCode": 0,
                    "retMsg": "OK",
                    "result": {
                        "list": [
                            {
                                "symbol": "BTCUSDT",
                                "contractType": "LinearPerpetual",
                                "status": "Trading",
                                "baseCoin": "BTC",
                                "quoteCoin": "USDT"
                            }
                        ],
                        "nextPageCursor": "next-page"
                    },
                    "time": 1796000000000
                }`))

				return
			}

			if r.URL.Query().Get("cursor") != "next-page" {
				t.Errorf("unexpected cursor: %s",
					r.URL.Query().Get("cursor"))
			}

			_, _ = w.Write([]byte(`{
                "retCode": 0,
                "retMsg": "OK",
                "result": {
                    "list": [
                        {
                            "symbol": "ETHUSDT",
                            "contractType": "LinearPerpetual",
                            "status": "Trading",
                            "baseCoin": "ETH",
                            "quoteCoin": "USDT"
                        }
                    ],
                    "nextPageCursor": ""
                },
                "time": 1796000000000
            }`))
		},
	))
	defer server.Close()

	client := &Client{
		baseURL:    server.URL,
		httpClient: server.Client(),
	}

	instruments, err := client.GetInstrumentList(
		context.Background(),
		CategoryLinear,
	)
	if err != nil {
		t.Fatalf("GetInstrumentList failed: %v", err)
	}

	if requestCount != 2 {
		t.Fatalf(
			"expected 2 requests, got %d",
			requestCount,
		)
	}

	if len(instruments) != 2 {
		t.Fatalf(
			"expected 2 instruments, got %d",
			len(instruments),
		)
	}

	if instruments[0].ContractType != "LinearPerpetual" {
		t.Errorf(
			"unexpected contract type: %s",
			instruments[0].ContractType,
		)
	}
}

func TestGetInstrumentListInvalidCategory(t *testing.T) {
	client := NewTestnetClient()

	_, err := client.GetInstrumentList(
		context.Background(),
		Category("invalid"),
	)

	if err == nil {
		t.Fatal("expected error for invalid category")
	}
}

func TestFindCommonUSDTPerpetualPairs(t *testing.T) {
	spot := []Instrument{
		{
			Symbol:    "BTCUSDT",
			Status:    "Trading",
			BaseCoin:  "BTC",
			QuoteCoin: "USDT",
		},
		{
			Symbol:    "ETHUSDT",
			Status:    "Trading",
			BaseCoin:  "ETH",
			QuoteCoin: "USDT",
		},
		{
			Symbol:    "XRPUSDT",
			Status:    "Trading",
			BaseCoin:  "XRP",
			QuoteCoin: "USDT",
		},
		{
			Symbol:    "SOLUSDC",
			Status:    "Trading",
			BaseCoin:  "SOL",
			QuoteCoin: "USDC",
		},
		{
			Symbol:    "DOGEUSDT",
			Status:    "Closed",
			BaseCoin:  "DOGE",
			QuoteCoin: "USDT",
		},
	}

	linear := []Instrument{
		{
			Symbol:       "BTCUSDT",
			ContractType: "LinearPerpetual",
			Status:       "Trading",
			BaseCoin:     "BTC",
			QuoteCoin:    "USDT",
			SettleCoin:   "USDT",
		},
		{
			Symbol:       "ETHUSDT",
			ContractType: "LinearPerpetual",
			Status:       "Trading",
			BaseCoin:     "ETH",
			QuoteCoin:    "USDT",
			SettleCoin:   "USDT",
		},
		{
			Symbol:       "XRPUSDT",
			ContractType: "LinearFutures",
			Status:       "Trading",
			BaseCoin:     "XRP",
			QuoteCoin:    "USDT",
			SettleCoin:   "USDT",
		},
		{
			Symbol:       "SOLUSDT",
			ContractType: "LinearPerpetual",
			Status:       "Trading",
			BaseCoin:     "SOL",
			QuoteCoin:    "USDT",
			SettleCoin:   "USDT",
		},
		{
			Symbol:       "DOGEUSDT",
			ContractType: "LinearPerpetual",
			Status:       "Trading",
			BaseCoin:     "DOGE",
			QuoteCoin:    "USDT",
			SettleCoin:   "USDT",
		},
		{
			Symbol:       "ADAUSDT",
			ContractType: "LinearPerpetual",
			Status:       "Trading",
			BaseCoin:     "ADA",
			QuoteCoin:    "USDC",
			SettleCoin:   "USDC",
		},
	}

	pairs := FindCommonUSDTPerpetualPairs(spot, linear)

	if len(pairs) != 2 {
		t.Fatalf("expected 2 pairs, got %d", len(pairs))
	}

	if pairs[0].Symbol != "BTCUSDT" {
		t.Errorf("unexpected first symbol: %s", pairs[0].Symbol)
	}

	if pairs[1].Symbol != "ETHUSDT" {
		t.Errorf("unexpected second symbol: %s", pairs[1].Symbol)
	}

	for _, pair := range pairs {
		if pair.Spot.Symbol != pair.Linear.Symbol {
			t.Errorf("symbol mismatch: spot=%s linear=%s",
				pair.Spot.Symbol, pair.Linear.Symbol)
		}
	}
}

func TestFindCommonUSDTPerpetualPairsEmpty(t *testing.T) {
	pairs := FindCommonUSDTPerpetualPairs(nil, nil)

	if len(pairs) != 0 {
		t.Fatalf("expected 0 pairs, got %d", len(pairs))
	}
}
