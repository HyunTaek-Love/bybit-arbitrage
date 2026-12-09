package bybit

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

	// Spot fee: 0.10 * 2 = 0.20%
	if math.Abs(result.SpotFeeCostPct-0.20) > 1e-9 {
		t.Errorf(
			"unexpected spot fee cost: %f",
			result.SpotFeeCostPct,
		)
	}

	// Linear fee: 0.055 * 2 = 0.11%
	if math.Abs(result.LinearFeeCostPct-0.11) > 1e-9 {
		t.Errorf(
			"unexpected linear fee cost: %f",
			result.LinearFeeCostPct,
		)
	}

	// Slippage: 0.02 * 2 + 0.02 * 2 = 0.08%
	if math.Abs(
		result.SpotSlippageCostPct+
			result.LinearSlippageCostPct-
			0.08,
	) > 1e-9 {
		t.Errorf(
			"unexpected slippage cost: %f",
			result.SpotSlippageCostPct+
				result.LinearSlippageCostPct,
		)
	}

	// Total cost: 0.20 + 0.11 + 0.08 = 0.39%
	if math.Abs(result.TotalCostPct-0.39) > 1e-9 {
		t.Errorf(
			"unexpected total cost: %f",
			result.TotalCostPct,
		)
	}

	// Net: 0.40 - 0.39 = 0.01%
	if math.Abs(result.EstimatedNetPct-0.01) > 1e-9 {
		t.Errorf(
			"unexpected net edge: %f",
			result.EstimatedNetPct,
		)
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
		t.Errorf(
			"expected negative net edge, got %f",
			result.EstimatedNetPct,
		)
	}
}

func TestCalculateRoundTripCostsRejectsInvalidRates(t *testing.T) {
	tests := []TradingCostRates{
		{
			SpotFeeRatePct: -0.1,
		},
		{
			LinearFeeRatePct: math.NaN(),
		},
		{
			SpotSlippagePct: math.Inf(1),
		},
	}

	for _, rates := range tests {
		_, err := CalculateRoundTripCosts(0.5, rates)

		if err == nil {
			t.Error("expected error for invalid rates")
		}
	}
}

func TestCalculateRoundTripCostsZeroCost(t *testing.T) {
	result, err := CalculateRoundTripCosts(
		0.25,
		TradingCostRates{},
	)
	if err != nil {
		t.Fatalf("CalculateRoundTripCosts failed: %v", err)
	}

	if result.TotalCostPct != 0 {
		t.Errorf(
			"expected zero cost, got %f",
			result.TotalCostPct,
		)
	}

	if result.EstimatedNetPct != 0.25 {
		t.Errorf(
			"expected 0.25 net edge, got %f",
			result.EstimatedNetPct,
		)
	}
}
