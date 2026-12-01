package config

import (
	"fmt"
	"os"
	"strings"
)

type RunMode string

const (
	ModeSingle RunMode = "single"
	ModeTop10  RunMode = "top10"
)

func ParseRunMode(value string) (RunMode, error) {
	mode := RunMode(strings.ToLower(strings.TrimSpace(value)))

	switch mode {
	case ModeSingle, ModeTop10:
		return mode, nil
	default:
		return "", fmt.Errorf("unsupported run mode: %s", value)
	}
}

type Config struct {
	MarketDataEnv string
	TradingEnv    string
}

func Load() (Config, error) {
	cfg := Config{
		MarketDataEnv: getEnv("MARKET_DATA_ENV", "mainnet"),
		TradingEnv:    getEnv("TRADING_ENV", "testnet"),
	}

	if err := validateEnvironment(cfg.MarketDataEnv); err != nil {
		return Config{}, fmt.Errorf("market data environment: %w", err)
	}

	if err := validateEnvironment(cfg.TradingEnv); err != nil {
		return Config{}, fmt.Errorf("trading environment: %w", err)
	}

	return cfg, nil
}

func getEnv(key, defaultValue string) string {
	value := strings.ToLower(strings.TrimSpace(os.Getenv(key)))

	if value == "" {
		return defaultValue
	}

	return value
}

func validateEnvironment(env string) error {
	if env != "mainnet" && env != "testnet" {
		return fmt.Errorf("unsupported environment: %s", env)
	}

	return nil
}
