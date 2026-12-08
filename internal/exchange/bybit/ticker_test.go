package bybit

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestGetTickers(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/v5/market/tickers" {
				t.Errorf("unexpected path: %s", r.URL.Path)
			}

			if r.URL.Query().Get("category") != "spot" {
				t.Errorf("unexpected category")
			}

			w.Header().Set("Content-Type", "application/json")

			_, _ = w.Write([]byte(`{
				"retCode": 0,
				"retMsg": "OK",
				"result": {
					"category": "spot",
					"list": [
						{
							"symbol": "BTCUSDT",
							"bid1Price": "60000",
							"ask1Price": "60001"
						},
						{
							"symbol": "ETHUSDT",
							"bid1Price": "3000",
							"ask1Price": "3001"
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

	tickers, err := client.GetTickers(
		context.Background(),
		CategorySpot,
	)
	if err != nil {
		t.Fatalf("GetTickers failed: %v", err)
	}

	if len(tickers) != 2 {
		t.Fatalf("expected 2 tickers, got %d", len(tickers))
	}

	if tickers[0].Symbol != "BTCUSDT" {
		t.Errorf("unexpected symbol: %s", tickers[0].Symbol)
	}

	if tickers[0].Bid1Price != "60000" {
		t.Errorf("unexpected bid: %s", tickers[0].Bid1Price)
	}
}

func TestGetTickersInvalidCategory(t *testing.T) {
	client := NewTestnetClient()

	_, err := client.GetTickers(
		context.Background(),
		Category("invalid"),
	)

	if err == nil {
		t.Fatal("expected error for invalid category")
	}
}

func TestRankBasisCandidates(t *testing.T) {
	pairs := []InstrumentPair{
		{Symbol: "BTCUSDT"},
		{Symbol: "ETHUSDT"},
		{Symbol: "SOLUSDT"},
	}

	spot := []Ticker{
		{Symbol: "BTCUSDT", Bid1Price: "60000", Ask1Price: "60002"},
		{Symbol: "ETHUSDT", Bid1Price: "3000", Ask1Price: "3002"},
		{Symbol: "SOLUSDT", Bid1Price: "100", Ask1Price: "100.1"},
	}

	linear := []Ticker{
		{Symbol: "BTCUSDT", Bid1Price: "60030", Ask1Price: "60032"},
		{Symbol: "ETHUSDT", Bid1Price: "3030", Ask1Price: "3032"},
		{Symbol: "SOLUSDT", Bid1Price: "100.2", Ask1Price: "100.3"},
	}

	candidates, err := RankBasisCandidates(
		pairs,
		spot,
		linear,
		2,
	)
	if err != nil {
		t.Fatalf("RankBasisCandidates failed: %v", err)
	}

	if len(candidates) != 2 {
		t.Fatalf("expected 2 candidates, got %d", len(candidates))
	}

	if candidates[0].Symbol != "ETHUSDT" {
		t.Errorf("expected ETHUSDT first, got %s", candidates[0].Symbol)
	}

	if candidates[1].Symbol != "SOLUSDT" {
		t.Errorf("expected SOLUSDT second, got %s", candidates[1].Symbol)
	}

	if candidates[0].AbsMidBasis <= candidates[1].AbsMidBasis {
		t.Error("candidates are not sorted by absolute basis")
	}
}

func TestRankBasisCandidatesSkipsMissingTicker(t *testing.T) {
	pairs := []InstrumentPair{
		{Symbol: "BTCUSDT"},
		{Symbol: "ETHUSDT"},
	}

	spot := []Ticker{
		{Symbol: "BTCUSDT", Bid1Price: "60000", Ask1Price: "60002"},
	}

	linear := []Ticker{
		{Symbol: "BTCUSDT", Bid1Price: "60030", Ask1Price: "60032"},
	}

	candidates, err := RankBasisCandidates(
		pairs,
		spot,
		linear,
		10,
	)
	if err != nil {
		t.Fatalf("RankBasisCandidates failed: %v", err)
	}

	if len(candidates) != 1 || candidates[0].Symbol != "BTCUSDT" {
		t.Fatalf("unexpected candidates: %+v", candidates)
	}
}

func TestRankBasisCandidatesRejectsInvalidLimit(t *testing.T) {
	_, err := RankBasisCandidates(nil, nil, nil, 0)

	if err == nil {
		t.Fatal("expected error for invalid limit")
	}
}

func TestRankBasisCandidatesSkipsZeroPrice(t *testing.T) {
	pairs := []InstrumentPair{
		{Symbol: "BTCUSDT"},
	}

	spot := []Ticker{
		{Symbol: "BTCUSDT", Bid1Price: "0", Ask1Price: "60002"},
	}

	linear := []Ticker{
		{Symbol: "BTCUSDT", Bid1Price: "60030", Ask1Price: "60032"},
	}

	candidates, err := RankBasisCandidates(
		pairs,
		spot,
		linear,
		10,
	)
	if err != nil {
		t.Fatalf("RankBasisCandidates failed: %v", err)
	}

	if len(candidates) != 0 {
		t.Fatalf("expected no candidates, got %d", len(candidates))
	}
}

func TestRankSpotBuyLinearSellCandidates(t *testing.T) {
	pairs := []InstrumentPair{
		{Symbol: "BTCUSDT"},
		{Symbol: "ETHUSDT"},
		{Symbol: "SOLUSDT"},
	}

	spot := []Ticker{
		{Symbol: "BTCUSDT", Bid1Price: "60000", Ask1Price: "60002"},
		{Symbol: "ETHUSDT", Bid1Price: "3000", Ask1Price: "3002"},
		{Symbol: "SOLUSDT", Bid1Price: "100", Ask1Price: "100.1"},
	}

	linear := []Ticker{
		{Symbol: "BTCUSDT", Bid1Price: "60030", Ask1Price: "60032"},
		{Symbol: "ETHUSDT", Bid1Price: "3030", Ask1Price: "3032"},
		{Symbol: "SOLUSDT", Bid1Price: "100.2", Ask1Price: "100.3"},
	}

	candidates, err := RankSpotBuyLinearSellCandidates(
		pairs, spot, linear, 10,
	)
	if err != nil {
		t.Fatal(err)
	}

	if len(candidates) != 3 {
		t.Fatalf("expected 3 candidates, got %d", len(candidates))
	}

	if candidates[0].Symbol != "ETHUSDT" {
		t.Errorf("expected ETHUSDT first, got %s", candidates[0].Symbol)
	}

	if candidates[0].SpotBuyLinearSellEdge <=
		candidates[1].SpotBuyLinearSellEdge {
		t.Error("main strategy candidates are not sorted")
	}
}

func TestRankSpotSellLinearBuyCandidates(t *testing.T) {
	pairs := []InstrumentPair{
		{Symbol: "BTCUSDT"},
		{Symbol: "ETHUSDT"},
		{Symbol: "SOLUSDT"},
	}

	spot := []Ticker{
		{Symbol: "BTCUSDT", Bid1Price: "60000", Ask1Price: "60002"},
		{Symbol: "ETHUSDT", Bid1Price: "3000", Ask1Price: "3002"},
		{Symbol: "SOLUSDT", Bid1Price: "100", Ask1Price: "100.1"},
	}

	linear := []Ticker{
		{Symbol: "BTCUSDT", Bid1Price: "59900", Ask1Price: "59901"},
		{Symbol: "ETHUSDT", Bid1Price: "2990", Ask1Price: "2991"},
		{Symbol: "SOLUSDT", Bid1Price: "99", Ask1Price: "99.1"},
	}

	candidates, err := RankSpotSellLinearBuyCandidates(
		pairs, spot, linear, 10,
	)
	if err != nil {
		t.Fatal(err)
	}

	if len(candidates) != 3 {
		t.Fatalf("expected 3 candidates, got %d", len(candidates))
	}

	if candidates[0].Symbol != "SOLUSDT" {
		t.Errorf("expected SOLUSDT first, got %s", candidates[0].Symbol)
	}

	if candidates[0].SpotSellLinearBuyEdge <=
		candidates[1].SpotSellLinearBuyEdge {
		t.Error("reverse strategy candidates are not sorted")
	}
}

func TestRankCandidatesExcludesNonPositiveEdge(t *testing.T) {
	pairs := []InstrumentPair{
		{Symbol: "BTCUSDT"},
		{Symbol: "ETHUSDT"},
	}

	spot := []Ticker{
		{Symbol: "BTCUSDT", Bid1Price: "60000", Ask1Price: "60002"},
		{Symbol: "ETHUSDT", Bid1Price: "3000", Ask1Price: "3002"},
	}

	linear := []Ticker{
		{Symbol: "BTCUSDT", Bid1Price: "59900", Ask1Price: "59902"},
		{Symbol: "ETHUSDT", Bid1Price: "2990", Ask1Price: "2992"},
	}

	candidates, err := RankSpotBuyLinearSellCandidates(
		pairs, spot, linear, 10,
	)
	if err != nil {
		t.Fatal(err)
	}

	if len(candidates) != 0 {
		t.Fatalf("expected no positive opportunities, got %d", len(candidates))
	}
}
