package bybit

import "testing"

func TestWebsocketEndpoint(t *testing.T) {
	tests := []struct {
		category   Category
		environment string
		expected   string
	}{
		{CategorySpot, "mainnet", spotMainnetWebSocketURL},
		{CategoryLinear, "mainnet", linearMainnetWebSocketURL},
		{CategorySpot, "testnet", spotTestnetWebSocketURL},
		{CategoryLinear, "testnet", linearTestnetWebSocketURL},
	}

	for _, test := range tests {
		endpoint, err := websocketEndpoint(test.category, test.environment)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		if endpoint != test.expected {
			t.Errorf("expected %s, got %s", test.expected, endpoint)
		}
	}
}

func TestWebsocketEndpointInvalidCategory(t *testing.T) {
	_, err := websocketEndpoint(Category("invalid"), "mainnet")

	if err == nil {
		t.Fatal("expected error for invalid category")
	}
}

func TestWebsocketEndpointInvalidEnvironment(t *testing.T) {
	_, err := websocketEndpoint(CategorySpot, "invalid")

	if err == nil {
		t.Fatal("expected error for invalid environment")
	}
}