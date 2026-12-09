<![CDATA[package bybit

import (
	"math"
	"testing"
)

func TestCalculateHedgedExecution(t *testing.T) {
	spotAsks := []PriceLevel{
		{"100", "5"},
		{"101", "10"},
	}

	linearBids := []PriceLevel{
		{"102", "3"},
		{"101", "10"},
	}

	result, err := CalculateHedgedExecution(
		spotAsks,
		linearBids,
		800,
	)
	if err != nil {
		t.Fatalf("CalculateHedgedExecution failed: %v", err)
	}

	// 800 USDT / 100 = 8개를 양쪽에서 동일하게 거래한다.
	if math.Abs(result.TargetBaseQuantity-8) > 1e-9 {
		t.Errorf("unexpected target quantity: %f", result.TargetBaseQuantity)
	}

	// 현물: 5*100 + 3*101 = 803
	if math.Abs(result.SpotBuy.QuoteAmount-803) > 1e-9 {
		t.Errorf("unexpected spot quote amount: %f", result.SpotBuy.QuoteAmount)
	}

	// 선물: 3*102 + 5*101 = 811
	if math.Abs(result.LinearSell.QuoteAmount-811) > 1e-9 {
		t.Errorf("unexpected linear quote amount: %f", result.LinearSell.QuoteAmount)
	}

	expectedGross := (811.0 - 803.0) / 803.0 * 100
	if math.Abs(result.GrossEdgePct-expectedGross) > 1e-9 {
		t.Errorf("unexpected gross edge: %f", result.GrossEdgePct)
	}

	if result.SpotBuy.LevelsUsed != 2 {
		t.Errorf("expected 2 spot levels, got %d", result.SpotBuy.LevelsUsed)
	}

	if result.LinearSell.LevelsUsed != 2 {
		t.Errorf("expected 2 linear levels, got %d", result.LinearSell.LevelsUsed)
	}
}

func TestCalculateHedgedExecutionInsufficientSpotDepth(t *testing.T) {
	_, err := CalculateHedgedExecution(
		[]PriceLevel{{"100", "1"}},
		[]PriceLevel{{"101", "10"}},
		500,
	)

	if err == nil {
		t.Fatal("expected insufficient spot depth error")
	}
}

func TestCalculateHedgedExecutionInsufficientLinearDepth(t *testing.T) {
	_, err := CalculateHedgedExecution(
		[]PriceLevel{{"100", "10"}},
		[]PriceLevel{{"101", "1"}},
		500,
	)

	if err == nil {
		t.Fatal("expected insufficient linear depth error")
	}
}

func TestCalculateHedgedExecutionRejectsInvalidNotional(t *testing.T) {
	_, err := CalculateHedgedExecution(
		[]PriceLevel{{"100", "10"}},
		[]PriceLevel{{"101", "10"}},
		0,
	)

	if err == nil {
		t.Fatal("expected invalid notional error")
	}
}
]]>