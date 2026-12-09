<![CDATA[package bybit

import "fmt"

type TradingCostRates struct {
	SpotFeeRatePct   float64
	LinearFeeRatePct float64

	// 청산 시 예상 슬리피지율. 각 시장의 청산 체결 1회 기준.
	SpotSlippagePct   float64
	LinearSlippagePct float64
}

type EdgeCostEstimate struct {
	GrossEntryEdgePct float64

	SpotFeeCostPct   float64
	LinearFeeCostPct float64

	SpotSlippageCostPct   float64
	LinearSlippageCostPct float64

	TotalCostPct    float64
	EstimatedNetPct float64
}

func CalculateRoundTripCosts(
	grossEntryEdgePct float64,
	rates TradingCostRates,
) (EdgeCostEstimate, error) {
	if !isFinite(grossEntryEdgePct) {
		return EdgeCostEstimate{}, fmt.Errorf(
			"gross entry edge must be finite",
		)
	}

	values := map[string]float64{
		"spot fee rate":   rates.SpotFeeRatePct,
		"linear fee rate": rates.LinearFeeRatePct,
		"spot slippage":   rates.SpotSlippagePct,
		"linear slippage": rates.LinearSlippagePct,
	}

	for name, value := range values {
		if !isFinite(value) || value < 0 {
			return EdgeCostEstimate{}, fmt.Errorf(
				"%s must be finite and non-negative",
				name,
			)
		}
	}

	// 수수료는 진입과 청산 각각 한 번.
	spotFeeCost := rates.SpotFeeRatePct * 2
	linearFeeCost := rates.LinearFeeRatePct * 2

	// 진입 슬리피지는 호가 잔량 기반 평균 체결가에 이미 반영됐다.
	// 여기서는 청산 시 예상 슬리피지만 반영한다.
	spotSlippageCost := rates.SpotSlippagePct
	linearSlippageCost := rates.LinearSlippagePct

	totalCost := spotFeeCost +
		linearFeeCost +
		spotSlippageCost +
		linearSlippageCost

	return EdgeCostEstimate{
		GrossEntryEdgePct: grossEntryEdgePct,
		SpotFeeCostPct:    spotFeeCost,
		LinearFeeCostPct:  linearFeeCost,
		SpotSlippageCostPct: spotSlippageCost,
		LinearSlippageCostPct: linearSlippageCost,
		TotalCostPct:      totalCost,
		EstimatedNetPct:   grossEntryEdgePct - totalCost,
	}, nil
}
]]>