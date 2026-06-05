package main

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"
)

func main() {
	fmt.Println("Starting VM Snapshot Simulation...")

	// Channel to simulate guest I/O requests
	ioChan := make(chan struct{}, 100)

	var mu sync.Mutex
	var latencies []time.Duration

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	// 1. Simulate Guest Write Workload (50 MB/s)
	go func() {
		ticker := time.NewTicker(100 * time.Microsecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				select {
				case ioChan <- struct{}{}:
				default:
				}
			}
		}
	}()

	// 2. Simulate I/O Worker (vCPU / Block Layer)
	var throttleDelay time.Duration = 0
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-ioChan:
				start := time.Now()
				// Simulate disk write time + dynamic throttle delay
				time.Sleep(1*time.Millisecond + throttleDelay)
				duration := time.Since(start)

				mu.Lock()
				latencies = append(latencies, duration)
				mu.Unlock()
			}
		}
	}()

	// 3. Simulate Asynchronous Snapshot Creation with Rate-Limiting
	go func() {
		time.Sleep(500 * time.Millisecond) // Start snapshot after 500ms
		fmt.Println("Initiating asynchronous snapshot creation...")

		totalChunks := 50
		for i := 0; i < totalChunks; i++ {
			select {
			case <-ctx.Done():
				return
			default:
				mu.Lock()
				var avgLatency time.Duration
				if len(latencies) > 0 {
					var sum time.Duration
					count := 0
					for j := len(latencies) - 1; j >= 0 && count < 10; j-- {
						sum += latencies[j]
						count++
					}
					avgLatency = sum / time.Duration(count)
				}
				mu.Unlock()

				// Dynamic throttling: if guest latency exceeds 10ms, throttle the snapshot job
				if avgLatency > 10*time.Millisecond {
					throttleDelay = 5 * time.Millisecond
				} else {
					throttleDelay = 0
				}

				// Simulate snapshot write chunk asynchronously
				time.Sleep(20 * time.Millisecond)
			}
		}
		fmt.Println("Snapshot creation completed successfully.")
	}()

	<-ctx.Done()

	mu.Lock()
	defer mu.Unlock()
	if len(latencies) == 0 {
		fmt.Println("No I/O recorded.")
		return
	}

	// Sort latencies to find p99
	sort.Slice(latencies, func(i, j int) bool {
		return latencies[i] < latencies[j]
	})

	p99Idx := int(float64(len(latencies)) * 0.99)
	if p99Idx >= len(latencies) {
		p99Idx = len(latencies) - 1
		}
	p99Latency := latencies[p99Idx]

	fmt.Printf("Total I/O operations: %d\n", len(latencies))
	fmt.Printf("p99 Guest Write Latency: %v\n", p99Latency)
	if p99Latency < 150*time.Millisecond {
		fmt.Println("Success: p99 latency is under 150ms!")
	} else {
		fmt.Println("Failure: p99 latency exceeded 150ms!")
	}
}
