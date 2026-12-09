package bybit

import (
	"fmt"
)

type TradingCostRates struct {
	// 각 체결당 수수료율. 0.1은 0.1%를 의미한다.
	SpotFeeRatePct   float64
	LinearFeeRatePct float64

	// 각 체결당 예상 슬리피지율.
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

// CalculateRoundTripCosts는 진입 및 청산을 모두 포함한
// 예상 거래 비용과 순괴리율을 계산한다.
//
// GrossEntryEdgePct:
//   - 진입 시 실행 가능한 총 괴리율(%)
//
// 각 비용 입력값:
//   - 개별 체결당 비용률(%)
//
// Spot과 Linear 각각 진입 1회, 청산 1회를 가정한다.
// 펀딩비와 차입 이자는 아직 포함하지 않는다.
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

	// 각 시장에서 진입과 청산이 각각 한 번 발생한다.
	spotFeeCost := rates.SpotFeeRatePct * 2
	linearFeeCost := rates.LinearFeeRatePct * 2

	spotSlippageCost := rates.SpotSlippagePct * 2
	linearSlippageCost := rates.LinearSlippagePct * 2

	totalCost := spotFeeCost +
		linearFeeCost +
		spotSlippageCost +
		linearSlippageCost

	netEdge := grossEntryEdgePct - totalCost

	return EdgeCostEstimate{
		GrossEntryEdgePct: grossEntryEdgePct,

		SpotFeeCostPct:   spotFeeCost,
		LinearFeeCostPct: linearFeeCost,

		SpotSlippageCostPct:   spotSlippageCost,
		LinearSlippageCostPct: linearSlippageCost,

		TotalCostPct:    totalCost,
		EstimatedNetPct: netEdge,
	}, nil
}
