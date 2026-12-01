package bybit

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"
)

const (
	mainnetBaseURL = "https://api.bybit.com"
	testnetBaseURL = "https://api-testnet.bybit.com"
)

type Client struct {
	baseURL    string
	httpClient *http.Client
}

type apiResponse struct {
	RetCode int             `json:"retCode"`
	RetMsg  string          `json:"retMsg"`
	Result  json.RawMessage `json:"result"`
	Time    int64           `json:"time"`
}

type serverTimeResult struct {
	TimeSecond string `json:"timeSecond"`
	TimeNano   string `json:"timeNano"`
}

func NewClient(environment string) (*Client, error) {
	var baseURL string

	switch environment {
	case "mainnet":
		baseURL = mainnetBaseURL
	case "testnet":
		baseURL = testnetBaseURL
	default:
		return nil, fmt.Errorf(
			"unsupported environment: %s",
			environment,
		)
	}

	return &Client{
		baseURL: baseURL,
		httpClient: &http.Client{
			Timeout: 5 * time.Second,
		},
	}, nil
}

func NewTestnetClient() *Client {
	client, _ := NewClient("testnet")
	return client
}

func (c *Client) GetServerTime(ctx context.Context) (time.Time, error) {
	req, err := http.NewRequestWithContext(
		ctx,
		http.MethodGet,
		c.baseURL+"/v5/market/time",
		nil,
	)
	if err != nil {
		return time.Time{}, fmt.Errorf("create request: %w", err)
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return time.Time{}, fmt.Errorf("send request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return time.Time{}, fmt.Errorf(
			"unexpected HTTP status: %d",
			resp.StatusCode,
		)
	}

	var result apiResponse

	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return time.Time{}, fmt.Errorf("decode response: %w", err)
	}

	if result.RetCode != 0 {
		return time.Time{}, fmt.Errorf(
			"bybit API error: code=%d, message=%s",
			result.RetCode,
			result.RetMsg,
		)
	}

	var serverTime serverTimeResult

	if err := json.Unmarshal(result.Result, &serverTime); err != nil {
		return time.Time{}, fmt.Errorf("decode server time: %w", err)
	}

	if result.Time <= 0 {
		return time.Time{}, fmt.Errorf("invalid server timestamp: %d", result.Time)
	}

	return time.UnixMilli(result.Time), nil
}

func newGetRequest(ctx context.Context, endpoint string) (*http.Request, error) {
	req, err := http.NewRequestWithContext(
		ctx,
		http.MethodGet,
		endpoint,
		nil,
	)
	if err != nil {
		return nil, fmt.Errorf("create request: %w", err)
	}

	return req, nil
}
