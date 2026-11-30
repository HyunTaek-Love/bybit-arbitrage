package config

import (
	"fmt"
	"os"
	"strings"
)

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