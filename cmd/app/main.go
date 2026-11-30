package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/HyunTaek-Love/bybit-arbitrage/internal/exchange/bybit"
)

func main() {
	fmt.Println("================================")
	fmt.Println("       BYBIT ARBITRAGE")
	fmt.Println("================================")

	client := bybit.NewTestnetClient()

	ctx, cancel := context.WithTimeout(
		context.Background(),
		10*time.Second,
	)
	defer cancel()

	fmt.Println("Connecting to Bybit Testnet...")

	serverTime, err := client.GetServerTime(ctx)
	if err != nil {
		log.Fatalf("Failed to get server time: %v", err)
	}

	localTime := time.Now()

	fmt.Println("Connection Status: CONNECTED")
	fmt.Println("Exchange: Bybit Testnet")
	fmt.Println("Server Time:", serverTime.UTC().Format(time.RFC3339Nano))
	fmt.Println("Local Time: ", localTime.UTC().Format(time.RFC3339Nano))
	fmt.Println("Time Difference:", serverTime.Sub(localTime))

	fmt.Println("================================")
}
