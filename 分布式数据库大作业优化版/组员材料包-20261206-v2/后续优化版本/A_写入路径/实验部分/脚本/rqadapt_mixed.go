//go:build rqadapt

// rqadapt is an adaptive write batching client for the rqlite course project.
// It adjusts the number of statements per request online in order to keep the
// observed p99 latency within a target budget while maximizing throughput.
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"net/url"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

type point struct {
	Tms   int64   `json:"t_ms"`
	Batch int     `json:"batch"`
	P99   float64 `json:"p99_us"`
	Avg   float64 `json:"avg_us"`
}

type summary struct {
	Label           string   `json:"label"`
	Mode            string   `json:"mode"`
	Addr            string   `json:"addr"`
	Concurrency     int      `json:"concurrency"`
	DurationSec     float64  `json:"duration_sec"`
	Requests        int64    `json:"requests"`
	Errors          int64    `json:"errors"`
	Statements      int64    `json:"statements"`
	StatementsPerSec float64 `json:"statements_per_sec"`
	RequestsPerSec  float64  `json:"requests_per_sec"`
	P50             float64  `json:"p50_us"`
	P95             float64  `json:"p95_us"`
	P99             float64  `json:"p99_us"`
	P999            float64  `json:"p999_us"`
	Max             float64  `json:"max_us"`
	TargetP99       float64  `json:"target_p99_us"`
	SLOViolations   int64    `json:"slo_violations"`
	FinalBatch      int      `json:"final_batch"`
	MinBatch        int      `json:"min_batch"`
	MaxBatch        int      `json:"max_batch"`
	Timeline        []point  `json:"timeline"`
}

type workerResult struct {
 allOK int64

	latencies []int64
}

var (
	flagAddr        = flag.String("addr", "127.0.0.1:4001", "rqlite HTTP address")
	flagConcurrency = flag.Int("concurrency", 8, "number of concurrent clients")
	flagDuration    = flag.Duration("duration", 30*time.Second, "measurement duration")
	flagWarmup      = flag.Duration("warmup", 2*time.Second, "warmup duration")
	flagTargetP99   = flag.Duration("target-p99", 50*time.Millisecond, "target p99 latency budget")
	flagMinBatch    = flag.Int("min-batch", 1, "minimum batch size")
	flagMaxBatch    = flag.Int("max-batch", 128, "maximum batch size")
	flagInitBatch   = flag.Int("initial-batch", 8, "initial batch size")
	flagWriteSQL    = flag.String("write-sql", "INSERT INTO smoke(v) VALUES(?)", "parameterized write SQL")
	flagSummary     = flag.String("summary", "", "summary JSON output path")
	flagCSV         = flag.String("csv", "", "per-request CSV path")
	flagLabel       = flag.String("label", "adaptive", "run label")
	flagSeed        = flag.Int64("seed", 42, "random seed")
	flagTransaction = flag.Bool("transaction", true, "use transaction batching")
)

func main() {
	flag.Parse()
	client := &http.Client{
		Timeout: 60 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:        512,
			MaxIdleConnsPerHost: 256,
			IdleConnTimeout:     90 * time.Second,
			DisableCompression:  true,
		},
	}

	var batch atomic.Int64
	batch.Store(int64(*flagInitBatch))
	latCh := make(chan int64, 8192)
	stop := make(chan struct{})
	start := time.Now()

	if *flagDuration > 0 {
		go func() {
			time.Sleep(*flagDuration)
			close(stop)
		}()
	}

	var timelineMu sync.Mutex
	var timeline []point
	go controller(latCh, &batch, &timelineMu, &timeline, stop, start)

	results := make([]workerResult, *flagConcurrency)
	var requests, errors, statements, violations int64
	var wg sync.WaitGroup
	for w := 0; w < *flagConcurrency; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			rnd := rand.New(rand.NewSource(*flagSeed + int64(w)*9973))
			var lats []int64
			for {
				select {
				case <-stop:
					results[w].latencies = lats
					return
				default:
				}
				b := int(batch.Load())
				if b < 1 {
					b = 1
				}
				t0 := time.Now()
				ok := sendBatch(client, *flagAddr, rnd, b)
				lat := time.Since(t0).Microseconds()
 if ok { results[w].allOK += int64(b) }
				// Only count requests that complete inside the measurement window,
				// mirroring rqload's accounting (warmup samples are excluded).
				if time.Since(start) >= *flagWarmup {
					atomic.AddInt64(&requests, 1)
					if !ok {
						atomic.AddInt64(&errors, 1)
					} else {
						atomic.AddInt64(&statements, int64(b))
					}
					if lat > flagTargetP99.Microseconds() {
						atomic.AddInt64(&violations, 1)
					}
					lats = append(lats, lat)
					select {
					case latCh <- lat:
					default:
					}
				}
			}
		}(w)
	}
	wg.Wait()
	end := time.Now()

	all := make([]int64, 0, 1<<20)
	for _, r := range results {
		all = append(all, r.latencies...)
	}
	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
	pct := func(p float64) float64 {
		if len(all) == 0 {
			return 0
		}
		return float64(all[int(float64(len(all)-1)*p)])
	}
	measure := end.Sub(start).Seconds() - flagWarmup.Seconds()
	if measure <= 0 {
		measure = end.Sub(start).Seconds()
	}
	reqs := atomic.LoadInt64(&requests)
	stmts := atomic.LoadInt64(&statements)
	s := summary{
		Label: *flagLabel, Mode: "adaptive-write", Addr: *flagAddr,
		Concurrency: *flagConcurrency, DurationSec: round(measure, 3),
		Requests: reqs, Errors: atomic.LoadInt64(&errors), Statements: stmts,
		StatementsPerSec: round(float64(stmts)/measure, 2),
		RequestsPerSec:   round(float64(reqs)/measure, 2),
		P50: pct(0.50), P95: pct(0.95), P99: pct(0.99), P999: pct(0.999),
		Max:           func() float64 { if len(all) == 0 { return 0 }; return float64(all[len(all)-1]) }(),
		TargetP99:     float64(flagTargetP99.Microseconds()),
		SLOViolations: atomic.LoadInt64(&violations),
		FinalBatch:    int(batch.Load()),
		MinBatch:      *flagMinBatch, MaxBatch: *flagMaxBatch,
	}
	timelineMu.Lock()
	s.Timeline = append([]point(nil), timeline...)
	timelineMu.Unlock()
	var totalOK int64
 for _, r := range results { totalOK += r.allOK }
 fmt.Printf("ALL_ACKNOWLEDGED=%d\n", totalOK)
 b, _ := json.MarshalIndent(s, "", "  ")
	fmt.Println(string(b))
	if *flagSummary != "" {
		_ = os.WriteFile(*flagSummary, b, 0o644)
	}
}

// controller adapts the batch size with symmetric multiplicative steps and a
// dead band. The p99 is compared against the target directly: at or above budget
// it shrinks (halving on consecutive overshoots), comfortably below budget it
// grows gently (x1.25), and inside [0.8*target, target) it holds steady. This
// converges quickly without the original x2 overshoot that inflated tail latency
// under transaction batching.
func controller(latCh <-chan int64, batch *atomic.Int64, mu *sync.Mutex, timeline *[]point, stop <-chan struct{}, start time.Time) {
	ticker := time.NewTicker(400 * time.Millisecond)
	defer ticker.Stop()
	var win []int64
	target := flagTargetP99.Microseconds()
	over := 0
	for {
		select {
		case <-stop:
			return
		case lat := <-latCh:
			win = append(win, lat)
			if len(win) > 20000 {
				win = win[len(win)-20000:]
			}
		case <-ticker.C:
			if len(win) < 8 {
				continue
			}
			sort.Slice(win, func(i, j int) bool { return win[i] < win[j] })
			p99 := win[int(float64(len(win)-1)*0.99)]
			var sum int64
			for _, v := range win {
				sum += v
			}
			avg := float64(sum) / float64(len(win))
			cur := int(batch.Load())
			next := cur

			if p99 >= target {
				// Tail at or over budget: shrink, halving on consecutive overshoots.
				over++
				if over >= 2 {
					next = cur / 2
				} else {
					next = cur * 3 / 4
				}
				if next < *flagMinBatch {
					next = *flagMinBatch
				}
			} else if p99 < int64(float64(target)*0.85) {
				// Comfortably below budget: multiplicative increase (x1.5).
				over = 0
				next = cur + cur/2
				if next == cur {
					next = cur + 1
				}
				if next > *flagMaxBatch {
					next = *flagMaxBatch
				}
			} else {
				// Dead band [0.8*target, target): hold steady.
				over = 0
			}

			batch.Store(int64(next))
			mu.Lock()
			*timeline = append(*timeline, point{
				Tms: time.Since(start).Milliseconds(), Batch: next,
				P99: float64(p99), Avg: avg,
			})
			mu.Unlock()
			win = win[:0]
		}
	}
}

func sendBatch(client *http.Client, addr string, rnd *rand.Rand, b int) bool {
	rows := make([][]any, 0, b)
	for i := 0; i < b; i++ {
		rows = append(rows, []any{*flagWriteSQL, "adaptive"})
	}
	body, _ := json.Marshal(rows)
	endpoint := "http://" + *flagAddr + "/db/execute"
	if *flagTransaction {
		u, _ := url.Parse(endpoint)
		q := u.Query(); q.Set("transaction", "true"); u.RawQuery = q.Encode()
		endpoint = u.String()
	}
	req, err := http.NewRequest(http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return false
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if resp.StatusCode != http.StatusOK {
		return false
	}
	// rqlite may return HTTP 200 with an error body (e.g. failed leader
	// forwarding); such responses must not count as acknowledged writes.
	var er struct {
		Results []map[string]any `json:"results"`
		Error   string           `json:"error"`
	}
	if err := json.Unmarshal(data, &er); err != nil {
		return false
	}
	if er.Error != "" {
		return false
	}
	for _, r := range er.Results {
		if e, ok := r["error"]; ok && e != nil && fmt.Sprint(e) != "" {
			return false
		}
	}
	return true
}

func round(v float64, places int) float64 {
	p := 1.0
	for i := 0; i < places; i++ {
		p *= 10
	}
	return float64(int64(v*p+0.5)) / p
}
