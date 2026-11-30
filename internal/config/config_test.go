package config

import (
	"testing"
)

func TestLoadDefaultConfig(t *testing.T) {
	t.Setenv("MARKET_DATA_ENV", "")
	t.Setenv("TRADING_ENV", "")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}

	if cfg.MarketDataEnv != "mainnet" {
		t.Errorf("expected mainnet, got %s", cfg.MarketDataEnv)
	}

	if cfg.TradingEnv != "testnet" {
		t.Errorf("expected testnet, got %s", cfg.TradingEnv)
	}
}

func TestLoadCustomConfig(t *testing.T) {
	t.Setenv("MARKET_DATA_ENV", "testnet")
	t.Setenv("TRADING_ENV", "mainnet")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}

	if cfg.MarketDataEnv != "testnet" {
		t.Errorf("unexpected market data environment: %s", cfg.MarketDataEnv)
	}

	if cfg.TradingEnv != "mainnet" {
		t.Errorf("unexpected trading environment: %s", cfg.TradingEnv)
	}
}

func TestLoadInvalidConfig(t *testing.T) {
	t.Setenv("MARKET_DATA_ENV", "invalid")
	t.Setenv("TRADING_ENV", "testnet")

	_, err := Load()
	if err == nil {
		t.Fatal("expected error for invalid environment")
	}
}