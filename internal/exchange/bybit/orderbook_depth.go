<![CDATA[package bybit

import (
	"fmt"
	"strconv"
)

type ExecutionResult struct {
	AveragePrice float64
	BaseQuantity float64
	QuoteAmount  float64
	LevelsUsed   int
	BestPrice    float64
	SlippagePct  float64
}

type HedgedExecution struct {
	SpotBuy   ExecutionResult
	LinearSell ExecutionResult

	TargetNotionalUSDT float64
	TargetBaseQuantity float64
	GrossEdgePct       float64
}

// 현물 매수와 선물 매도에 동일한 기초자산 수량을 적용한다.
func CalculateHedgedExecution(
	spotAsks []PriceLevel,
	linearBids []PriceLevel,
	targetNotionalUSDT float64,
) (HedgedExecution, error) {
	if !isPositiveFinite(targetNotionalUSDT) {
		return HedgedExecution{}, fmt.Errorf(
			"target notional must be positive and finite",
		)
	}

	if len(spotAsks) == 0 || len(linearBids) == 0 {
		return HedgedExecution{}, fmt.Errorf("orderbook is empty")
	}

	bestSpotAsk, err := parsePriceLevel(spotAsks[0])
	if err != nil {
		return HedgedExecution{}, err
	}

	// 목표 USDT 금액을 최우선 현물 매도호가로 나누어
	// 양쪽 시장에서 동일하게 거래할 기초자산 수량을 결정한다.
	targetBaseQty := targetNotionalUSDT / bestSpotAsk.price

	spotExecution, err := executeBuyBaseQuantity(
		spotAsks,
		targetBaseQty,
	)
	if err != nil {
		return HedgedExecution{}, fmt.Errorf(
			"spot buy execution: %w",
			err,
		)
	}

	linearExecution, err := executeSellBaseQuantity(
		linearBids,
		targetBaseQty,
	)
	if err != nil {
		return HedgedExecution{}, fmt.Errorf(
			"linear sell execution: %w",
			err,
		)
	}

	grossEdge := (
		linearExecution.QuoteAmount - spotExecution.QuoteAmount,
	) / spotExecution.QuoteAmount * 100

	if !isFinite(grossEdge) {
		return HedgedExecution{}, fmt.Errorf("invalid gross edge")
	}

	return HedgedExecution{
		SpotBuy:            spotExecution,
		LinearSell:         linearExecution,
		TargetNotionalUSDT: targetNotionalUSDT,
		TargetBaseQuantity: targetBaseQty,
		GrossEdgePct:       grossEdge,
	}, nil
}

type parsedLevel struct {
	price float64
	size  float64
}

func parsePriceLevel(level PriceLevel) (parsedLevel, error) {
	price, err := strconv.ParseFloat(level[0], 64)
	if err != nil || !isPositiveFinite(price) {
		return parsedLevel{}, fmt.Errorf("invalid price: %s", level[0])
	}

	size, err := strconv.ParseFloat(level[1], 64)
	if err != nil || !isPositiveFinite(size) {
		return parsedLevel{}, fmt.Errorf("invalid size: %s", level[1])
	}

	return parsedLevel{price: price, size: size}, nil
}

func executeBuyBaseQuantity(
	asks []PriceLevel,
	targetQty float64,
) (ExecutionResult, error) {
	return executeBaseQuantity(asks, targetQty, true)
}

func executeSellBaseQuantity(
	bids []PriceLevel,
	targetQty float64,
) (ExecutionResult, error) {
	return executeBaseQuantity(bids, targetQty, false)
}

func executeBaseQuantity(
	levels []PriceLevel,
	targetQty float64,
	isBuy bool,
) (ExecutionResult, error) {
	if !isPositiveFinite(targetQty) {
		return ExecutionResult{}, fmt.Errorf("invalid target quantity")
	}

	if len(levels) == 0 {
		return ExecutionResult{}, fmt.Errorf("no price levels")
	}

	best, err := parsePriceLevel(levels[0])
	if err != nil {
		return ExecutionResult{}, err
	}

	remaining := targetQty
	totalBase := 0.0
	totalQuote := 0.0
	levelsUsed := 0

	for _, raw := range levels {
		level, err := parsePriceLevel(raw)
		if err != nil {
			return ExecutionResult{}, err
		}

		if remaining <= 0 {
			break
		}

		fillQty := level.size
		if fillQty > remaining {
			fillQty = remaining
		}

		totalBase += fillQty
		totalQuote += fillQty * level.price
		remaining -= fillQty
		levelsUsed++
	}

	if remaining > targetQty*1e-10 {
		return ExecutionResult{}, fmt.Errorf(
			"insufficient orderbook depth: target=%.10f, unfilled=%.10f",
			targetQty,
			remaining,
		)
	}

	if totalBase <= 0 || totalQuote <= 0 {
		return ExecutionResult{}, fmt.Errorf("no executable quantity")
	}

	averagePrice := totalQuote / totalBase
	slippage := 0.0

	if isBuy {
		slippage = (averagePrice - best.price) / best.price * 100
	} else {
		slippage = (best.price - averagePrice) / best.price * 100
	}

	if slippage < 0 && slippage > -1e-10 {
		slippage = 0
	}

	return ExecutionResult{
		AveragePrice: averagePrice,
		BaseQuantity: totalBase,
		QuoteAmount:  totalQuote,
		LevelsUsed:   levelsUsed,
		BestPrice:    best.price,
		SlippagePct:  slippage,
	}, nil
}
]]>