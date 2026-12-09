<![CDATA[package bybit

import (
	"math"
	"testing"
)

func TestCalculateRoundTripCosts(t *testing.T) {
	rates := TradingCostRates{
		SpotFeeRatePct:    0.10,
		LinearFeeRatePct:  0.055,
		SpotSlippagePct:   0.02,
		LinearSlippagePct: 0.02,
	}

	result, err := CalculateRoundTripCosts(0.40, rates)
	if err != nil {
		t.Fatalf("CalculateRoundTripCosts failed: %v", err)
	}

	if math.Abs(result.SpotFeeCostPct-0.20) > 1e-9 {
		t.Errorf("unexpected spot fee cost: %f", result.SpotFeeCostPct)
	}

	if math.Abs(result.LinearFeeCostPct-0.11) > 1e-9 {
		t.Errorf("unexpected linear fee cost: %f", result.LinearFeeCostPct)
	}

	if math.Abs(result.SpotSlippageCostPct-0.02) > 1e-9 {
		t.Errorf("unexpected spot exit slippage: %f", result.SpotSlippageCostPct)
	}

	if math.Abs(result.LinearSlippageCostPct-0.02) > 1e-9 {
		t.Errorf("unexpected linear exit slippage: %f", result.LinearSlippageCostPct)
	}

	// 수수료 0.31% + 청산 슬리피지 0.04% = 0.35%
	if math.Abs(result.TotalCostPct-0.35) > 1e-9 {
		t.Errorf("unexpected total cost: %f", result.TotalCostPct)
	}

	if math.Abs(result.EstimatedNetPct-0.05) > 1e-9 {
		t.Errorf("unexpected net edge: %f", result.EstimatedNetPct)
	}
}

func TestCalculateRoundTripCostsNegativeNet(t *testing.T) {
	rates := TradingCostRates{
		SpotFeeRatePct:    0.10,
		LinearFeeRatePct:  0.055,
		SpotSlippagePct:   0.02,
		LinearSlippagePct: 0.02,
	}

	result, err := CalculateRoundTripCosts(0.20, rates)
	if err != nil {
		t.Fatalf("CalculateRoundTripCosts failed: %v", err)
	}

	if result.EstimatedNetPct >= 0 {
		t.Errorf("expected negative net edge, got %f", result.EstimatedNetPct)
	}
}

func TestCalculateRoundTripCostsRejectsInvalidRates(t *testing.T) {
	tests := []TradingCostRates{
		{SpotFeeRatePct: -0.1},
		{LinearFeeRatePct: math.NaN()},
		{SpotSlippagePct: math.Inf(1)},
	}

	for _, rates := range tests {
		if _, err := CalculateRoundTripCosts(0.5, rates); err == nil {
			t.Error("expected error for invalid rates")
		}
	}
}

func TestCalculateRoundTripCostsZeroCost(t *testing.T) {
	result, err := CalculateRoundTripCosts(0.25, TradingCostRates{})
	if err != nil {
		t.Fatalf("CalculateRoundTripCosts failed: %v", err)
	}

	if result.TotalCostPct != 0 {
		t.Errorf("expected zero cost, got %f", result.TotalCostPct)
	}

	if result.EstimatedNetPct != 0.25 {
		t.Errorf("expected 0.25 net edge, got %f", result.EstimatedNetPct)
	}
}
]]>