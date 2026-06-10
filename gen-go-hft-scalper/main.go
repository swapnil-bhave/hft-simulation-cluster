package main

import (
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/confluentinc/confluent-kafka-go/kafka"
)

type StockData struct {
	Ticker         string  `json:"ticker"`
	CompanyName    string  `json:"company_name"`
	SumQty         int64   `json:"sum_qty"`
	TotalPrice     float64 `json:"total_price"`
	Cagr           float64 `json:"cagr"`
	TodayUnitPrice float64 `json:"today_unit_price"`
	IntradayHigh   float64 `json:"intraday_high"`
	IntradayLow    float64 `json:"intraday_low"`
	Volume         int64   `json:"volume"`
	EventTimestamp int64   `json:"event_timestamp"`
}

func main() {
	fmt.Println("[BOOT] Initializing High-Volume Go Scalper Simulation Node...")

	file, err := os.ReadFile("/app/config/portfolio_bootstrap.json")
	if err != nil {
		fmt.Printf("[CRITICAL ERROR] Failed to load bootstrap data: %v\n", err)
		os.Exit(1)
	}

	var portfolio []StockData
	if err := json.Unmarshal(file, &portfolio); err != nil {
		fmt.Printf("[CRITICAL ERROR] Failed to decode json format: %v\n", err)
		os.Exit(1)
	}

	// FIXED: Initialize missing High/Low/Volume baseline parameters directly in RAM memory space
	for i := range portfolio {
		if portfolio[i].IntradayHigh == 0 {
			portfolio[i].IntradayHigh = portfolio[i].TodayUnitPrice * 1.05
		}
		if portfolio[i].IntradayLow == 0 {
			portfolio[i].IntradayLow = portfolio[i].TodayUnitPrice * 0.95
		}
		if portfolio[i].Volume == 0 {
			portfolio[i].Volume = 10000000 + int64(rand.Intn(5000000))
		}
		if portfolio[i].SumQty == 0 {
			portfolio[i].SumQty = 100 // Force baseline to avoid zero-multipliers on Row 1
		}
	}

	producer, err := kafka.NewProducer(&kafka.ConfigMap{
		"bootstrap.servers": "hft-kafka-broker:29092",
		"client.id":         "go-hft-scalper-client",
		"acks":              "all",
	})
	if err != nil {
		fmt.Printf("[CRITICAL ERROR] Failed to instantiate broker link: %v\n", err)
		os.Exit(1)
	}
	defer producer.Close()

	fmt.Printf("[SUCCESS] Go Scalper Connected. Active Assets Monitored: %d\n", len(portfolio))
	topic := "market-ticks"

	var mu sync.Mutex

	go func() {
		for e := range producer.Events() {
			switch ev := e.(type) {
			case *kafka.Message:
				if ev.TopicPartition.Error != nil {
					fmt.Printf("[DELIVERY ERROR] %v\n", ev.TopicPartition.Error)
				}
			case kafka.Error:
				fmt.Printf("[DELIVERY ERROR] %v\n", ev)
			}
		}
	}()

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGTERM, syscall.SIGINT)

	for i := 1; i <= 10; i++ {
		go func(routineID int) {
			r := rand.New(rand.NewSource(time.Now().UnixNano() + int64(routineID)))
			roundRobinIdx := routineID % len(portfolio) // Ensure coverage

			for {
				select {
				case <-sigChan:
					return
				default:
				}

				mu.Lock()
				// Use round-robin to ensure all tickers get updated + some random
				if r.Intn(100) < 70 {
					idx := r.Intn(len(portfolio))
					roundRobinIdx = idx
				} else {
					roundRobinIdx = (roundRobinIdx + 1) % len(portfolio)
				}
				stock := portfolio[roundRobinIdx]
				mu.Unlock()

				deltaPct := (r.Float64() * 1.0) - 0.5
				newPrice := stock.TodayUnitPrice * (1.0 + deltaPct/100.0)

				// Keep price within reasonable bounds (min $1, max $50000)
				if newPrice > 1.0 && newPrice < 50000.0 {
					stock.TodayUnitPrice = newPrice
				} else if newPrice <= 1.0 {
					stock.TodayUnitPrice = 1.0
				} else {
					stock.TodayUnitPrice = 50000.0
				}
				if math.IsNaN(stock.TodayUnitPrice) || math.IsInf(stock.TodayUnitPrice, 0) {
					continue
				}

				stock.TotalPrice = float64(stock.SumQty) * stock.TodayUnitPrice
				stock.Cagr += (r.Float64() * 0.2) - 0.1

				// Update intraday high/low
				if stock.TodayUnitPrice > stock.IntradayHigh {
					stock.IntradayHigh = stock.TodayUnitPrice
				} else {
					// Contract high down toward 2% above current price (tighter band = more frequent H updates)
					targetHigh := stock.TodayUnitPrice * 1.02
					if stock.IntradayHigh > targetHigh {
						stock.IntradayHigh = targetHigh
					}
				}

				if stock.TodayUnitPrice < stock.IntradayLow {
					stock.IntradayLow = stock.TodayUnitPrice
				} else {
					// Contract low up toward 2% below current price (tighter band = more frequent L updates)
					targetLow := stock.TodayUnitPrice * 0.98
					if stock.IntradayLow < targetLow {
						stock.IntradayLow = targetLow
					}
				}

				// Percentage-based delta (±2%, mean 0) — preserves per-stock volume scale
				volPct := (r.Float64() * 0.04) - 0.02
				volDelta := int64(float64(stock.Volume) * volPct)
				if volDelta == 0 {
					volDelta = 1
				}
				if stock.Volume+volDelta > 0 {
					stock.Volume += volDelta
				}
				stock.EventTimestamp = time.Now().UnixMilli()

				payload, err := json.Marshal(stock)
				if err != nil {
					fmt.Printf("[MARSHAL ERROR] Failed to marshal stock %s: %v\n", stock.Ticker, err)
					continue
				}

				mu.Lock()
				portfolio[roundRobinIdx] = stock
				mu.Unlock()

				err = producer.Produce(&kafka.Message{
					TopicPartition: kafka.TopicPartition{Topic: &topic, Partition: kafka.PartitionAny},
					Value:          payload,
				}, nil)
				if err != nil {
					fmt.Printf("[PRODUCE ERROR] Failed to produce message: %v\n", err)
				}

				time.Sleep(time.Duration(r.Intn(10)+5) * time.Millisecond)
			}
		}(i)
	}

	<-sigChan
	fmt.Println("[SIGNAL] Received shutdown signal, flushing producer...")
	remaining := producer.Flush(15000)
	if remaining > 0 {
		fmt.Printf("[WARNING] %d messages remain in queue after flush\n", remaining)
	}
}
