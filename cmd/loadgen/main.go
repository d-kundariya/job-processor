// Command loadgen enqueues a batch of demo jobs through the API.
//
//	go run ./cmd/loadgen -n 200 -type payment.capture -fail-rate 0.2 -sleep-ms 300
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

func main() {
	var (
		api      = flag.String("api", "http://localhost:8080", "API base URL")
		n        = flag.Int("n", 100, "number of jobs")
		jobType  = flag.String("type", "payment.capture", "job type: payment.capture | email.send | demo")
		failRate = flag.Float64("fail-rate", 0.1, "transient failure probability (payment/email)")
		sleepMS  = flag.Int("sleep-ms", 200, "simulated work per job")
		amount   = flag.Int64("amount", 100, "amount per payment (cents)")
		dupes    = flag.Int("dupes", 0, "also re-send this many jobs with the same Idempotency-Key")
		conc     = flag.Int("c", 16, "concurrent requests")
	)
	flag.Parse()

	client := &http.Client{Timeout: 5 * time.Second}
	var ok, failed atomic.Int64
	sem := make(chan struct{}, *conc)
	var wg sync.WaitGroup
	runID := time.Now().UnixNano()

	send := func(i int) {
		defer wg.Done()
		defer func() { <-sem }()
		var payload any
		switch *jobType {
		case "payment.capture":
			payload = map[string]any{"amount": *amount, "sleep_ms": *sleepMS, "fail_rate": *failRate}
		case "email.send":
			payload = map[string]any{"to": fmt.Sprintf("user%d@example.com", i), "fail_rate": *failRate}
		default:
			payload = map[string]any{"sleep_ms": *sleepMS, "fail_times": i % 3}
		}
		body, _ := json.Marshal(map[string]any{"type": *jobType, "payload": payload})
		req, _ := http.NewRequest(http.MethodPost, *api+"/v1/jobs", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", fmt.Sprintf("loadgen-%d-%d", runID, i))
		resp, err := client.Do(req)
		if err != nil || resp.StatusCode != http.StatusAccepted {
			failed.Add(1)
			if resp != nil {
				resp.Body.Close()
			}
			return
		}
		resp.Body.Close()
		ok.Add(1)
	}

	start := time.Now()
	total := *n + *dupes
	for i := 0; i < total; i++ {
		idx := i
		if i >= *n {
			idx = i - *n // duplicate of an earlier job: same idempotency key
		}
		sem <- struct{}{}
		wg.Add(1)
		go send(idx)
	}
	wg.Wait()
	fmt.Printf("enqueued=%d failed=%d (unique=%d, duplicates=%d) in %s\n",
		ok.Load(), failed.Load(), *n, *dupes, time.Since(start).Round(time.Millisecond))
	if failed.Load() > 0 {
		os.Exit(1)
	}
}
