// Command bench submits unique no-op jobs and measures submit and completion
// latency through the public HTTP API.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type result struct {
	Target                string  `json:"target"`
	Jobs                  int     `json:"jobs"`
	Concurrency           int     `json:"concurrency"`
	Accepted              int     `json:"accepted"`
	SubmitRPS             float64 `json:"submit_jobs_per_second"`
	SubmitP50MS           float64 `json:"submit_p50_ms"`
	SubmitP95MS           float64 `json:"submit_p95_ms"`
	SubmitP99MS           float64 `json:"submit_p99_ms"`
	Succeeded             int     `json:"succeeded"`
	Failed                int     `json:"failed"`
	CompletionRPS         float64 `json:"completion_jobs_per_second"`
	EnqueueToSuccessP50MS float64 `json:"enqueue_to_success_p50_ms"`
	EnqueueToSuccessP95MS float64 `json:"enqueue_to_success_p95_ms"`
	EnqueueToSuccessP99MS float64 `json:"enqueue_to_success_p99_ms"`
	WallSeconds           float64 `json:"wall_seconds"`
}

func main() {
	target := flag.String("url", "http://localhost:8080", "scheduler base URL")
	jobs := flag.Int("jobs", 1000, "number of jobs to submit")
	concurrency := flag.Int("concurrency", 32, "concurrent HTTP requests")
	timeout := flag.Duration("timeout", 5*time.Minute, "overall completion timeout")
	flag.Parse()
	if *jobs < 1 || *concurrency < 1 {
		panic("jobs and concurrency must be positive")
	}
	base := strings.TrimRight(*target, "/")
	client := &http.Client{Timeout: 10 * time.Second}
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	ids := make([]string, *jobs)
	acceptedAt := make([]time.Time, *jobs)
	submitLatency := make([]float64, *jobs)
	var accepted atomic.Int64
	var next atomic.Int64
	var wg sync.WaitGroup
	started := time.Now()
	for n := 0; n < *concurrency; n++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				i := int(next.Add(1) - 1)
				if i >= *jobs {
					return
				}
				id := fmt.Sprintf("bench-%d-%06d", started.UnixNano(), i)
				ids[i] = id
				body, _ := json.Marshal(map[string]any{"id": id, "type": "noop", "payload": map[string]any{}})
				t := time.Now()
				req, _ := http.NewRequestWithContext(ctx, http.MethodPost, base+"/v1/jobs", bytes.NewReader(body))
				req.Header.Set("Content-Type", "application/json")
				resp, err := client.Do(req)
				submitLatency[i] = float64(time.Since(t).Microseconds()) / 1000
				if err != nil {
					continue
				}
				io.Copy(io.Discard, resp.Body)
				resp.Body.Close()
				if resp.StatusCode == http.StatusAccepted {
					acceptedAt[i] = time.Now()
					accepted.Add(1)
				}
			}
		}()
	}
	wg.Wait()
	acceptedDuration := time.Since(started)
	acceptedCount := int(accepted.Load())
	if acceptedCount == 0 {
		panic("no jobs were accepted; check URL and service")
	}
	acceptedSubmitLatency := make([]float64, 0, acceptedCount)
	for i := range acceptedAt {
		if !acceptedAt[i].IsZero() {
			acceptedSubmitLatency = append(acceptedSubmitLatency, submitLatency[i])
		}
	}
	completeLatency := make([]float64, 0, acceptedCount)
	var succeeded, failed atomic.Int64
	next.Store(0)
	done := make(chan struct{})
	for n := 0; n < *concurrency; n++ {
		go func() {
			for {
				i := int(next.Add(1) - 1)
				if i >= *jobs {
					return
				}
				if acceptedAt[i].IsZero() {
					continue
				}
				for {
					if ctx.Err() != nil {
						return
					}
					req, _ := http.NewRequestWithContext(ctx, http.MethodGet, base+"/v1/jobs/"+ids[i], nil)
					resp, err := client.Do(req)
					if err == nil {
						var body struct {
							State string `json:"state"`
						}
						decodeErr := json.NewDecoder(resp.Body).Decode(&body)
						resp.Body.Close()
						if decodeErr == nil && (body.State == "succeeded" || body.State == "failed" || body.State == "cancelled") {
							if body.State == "succeeded" {
								succeeded.Add(1)
							} else {
								failed.Add(1)
							}
							v := float64(time.Since(acceptedAt[i]).Microseconds()) / 1000
							mu.Lock()
							completeLatency = append(completeLatency, v)
							mu.Unlock()
							break
						}
					}
					select {
					case <-ctx.Done():
						return
					case <-time.After(100 * time.Millisecond):
					}
				}
			}
		}()
	}
	go func() {
		for {
			time.Sleep(10 * time.Millisecond)
			if int(succeeded.Load()+failed.Load()) >= acceptedCount || ctx.Err() != nil {
				close(done)
				return
			}
		}
	}()
	select {
	case <-done:
	case <-ctx.Done():
	}
	wall := time.Since(started)
	if int(succeeded.Load()+failed.Load()) < acceptedCount {
		fmt.Printf("timed out: completed %d/%d accepted jobs\n", succeeded.Load()+failed.Load(), acceptedCount)
	}
	mu.Lock()
	completionSamples := append([]float64(nil), completeLatency...)
	mu.Unlock()
	completed := int(succeeded.Load() + failed.Load())
	r := result{Target: base, Jobs: *jobs, Concurrency: *concurrency, Accepted: acceptedCount, Succeeded: int(succeeded.Load()), Failed: int(failed.Load()), WallSeconds: wall.Seconds()}
	if acceptedDuration > 0 {
		r.SubmitRPS = float64(acceptedCount) / acceptedDuration.Seconds()
	}
	if wall > 0 {
		r.CompletionRPS = float64(completed) / wall.Seconds()
	}
	r.SubmitP50MS = percentile(acceptedSubmitLatency, .50)
	r.SubmitP95MS = percentile(acceptedSubmitLatency, .95)
	r.SubmitP99MS = percentile(acceptedSubmitLatency, .99)
	r.EnqueueToSuccessP50MS = percentile(completionSamples, .50)
	r.EnqueueToSuccessP95MS = percentile(completionSamples, .95)
	r.EnqueueToSuccessP99MS = percentile(completionSamples, .99)
	out, _ := json.MarshalIndent(r, "", "  ")
	fmt.Println(string(out))
}

var mu sync.Mutex

func percentile(values []float64, p float64) float64 {
	if len(values) == 0 {
		return 0
	}
	copyValues := append([]float64(nil), values...)
	sort.Float64s(copyValues)
	i := int(float64(len(copyValues)-1) * p)
	return copyValues[i]
}
