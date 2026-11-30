package bybit

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestGetServerTime(t *testing.T) {
	expectedTime := int64(1796000000000)

	server := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/v5/market/time" {
				t.Errorf("unexpected path: %s", r.URL.Path)
			}

			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)

			_, _ = w.Write([]byte(`{
				"retCode": 0,
				"retMsg": "OK",
				"result": {
					"timeSecond": "1796000000",
					"timeNano": "1796000000000000000"
				},
				"time": 1796000000000
			}`))
		},
	))
	defer server.Close()

	client := &Client{
		baseURL: server.URL,
		httpClient: &http.Client{
			Timeout: 5 * time.Second,
		},
	}

	serverTime, err := client.GetServerTime(context.Background())
	if err != nil {
		t.Fatalf("GetServerTime failed: %v", err)
	}

	if serverTime.UnixMilli() != expectedTime {
		t.Errorf(
			"expected %d, got %d",
			expectedTime,
			serverTime.UnixMilli(),
		)
	}
}

func TestGetServerTimeAPIError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(
		func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")

			_, _ = w.Write([]byte(`{
				"retCode": 10001,
				"retMsg": "Invalid request",
				"result": {},
				"time": 1796000000000
			}`))
		},
	))
	defer server.Close()

	client := &Client{
		baseURL: server.URL,
		httpClient: &http.Client{
			Timeout: 5 * time.Second,
		},
	}

	_, err := client.GetServerTime(context.Background())

	if err == nil {
		t.Fatal("expected API error, got nil")
	}
}