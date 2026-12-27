//go:build rqadapt

// rqadapt is an adaptive write batching client for the rqlite course project.
// It adjusts the number of statements per request online in order to keep the
// observed p99 latency within a target budget while maximizing throughput.
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net/http"
	"net/url"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

var (
	flagAddr        = flag.String("addr", "127.0.0.1:4001", "rqlite HTTP address")
	flagConcurrency = flag.Int("concurrency", 8, "number of concurrent clients")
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

var workload = flag.String("workload", "dynamic", "write workload: dynamic")

func main() {
	flag.Parse()
	explicit := make(map[string]bool)
	flag.Visit(func(f *flag.Flag) { explicit[f.Name] = true })
	switch *workload {
	case "dynamic":
		configureDynamic(explicit)
		runDynamic()
	default:
		fmt.Fprintln(os.Stderr, "workload must be dynamic")
		os.Exit(2)
	}
}

func configureDynamic(explicit map[string]bool) {
	if *feedback {
		if !explicit["flush-after"] {
			*flushAfter = 25 * time.Millisecond
		}
		if !explicit["min-batch"] {
			*flagMinBatch = min(8, *flagMaxBatch)
		}
		if !explicit["initial-batch"] {
			*flagInitBatch = *flagMaxBatch
		}
	}
	if !explicit["target-p99"] {
		*flagTargetP99 = 100 * time.Millisecond
	}
	if *flagConcurrency < 1 || *flagMinBatch < 1 || *flagInitBatch < *flagMinBatch ||
		*flagInitBatch > *flagMaxBatch || *flagTargetP99 <= 0 || *flushAfter < 0 ||
		math.IsNaN(*flagScale) || *flagScale <= 0 || *flagScale > 1 {
		fmt.Fprintln(os.Stderr, "invalid dynamic workload parameters")
		os.Exit(2)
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
		q := u.Query()
		q.Set("transaction", "true")
		u.RawQuery = q.Encode()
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

var flagScale = flag.Float64("time-scale", 1, "smoke-test only; formal=1")

type arrival struct {
	ns    int64
	phase int
}
type phaseSpec struct {
	Name       string
	Start, End float64
	Rate       int
}
type dynamicWorker struct {
	Lat        [8][]int64
	Service    []int64
	OK, Errors int64
}

func quant(xs []int64, p float64) float64 {
	if len(xs) == 0 {
		return 0
	}
	return float64(xs[int(float64(len(xs)-1)*p)])
}
func runDynamic() {
	specs := []phaseSpec{{"low1", 0, 30, 1000}, {"medium", 30, 60, 15000}, {"high1", 60, 90, 50000}, {"preburst", 90, 100, 5000}, {"burst", 100, 110, 60000}, {"postburst", 110, 120, 5000}, {"low2", 120, 150, 1000}, {"high2", 150, 180, 50000}}
	for i := range specs {
		specs[i].Start *= *flagScale
		specs[i].End *= *flagScale
	}
	total := 0
	for _, p := range specs {
		total += int((p.End - p.Start) * float64(p.Rate))
	}
	arrivals := make(chan arrival, total+1)
	client := &http.Client{Timeout: 60 * time.Second, Transport: &http.Transport{MaxIdleConns: 512, MaxIdleConnsPerHost: 256, IdleConnTimeout: 90 * time.Second, DisableCompression: true}}
	var batch atomic.Int64
	batch.Store(int64(*flagInitBatch))
	latCh := make(chan int64, 8192)
	stop := make(chan struct{})
	var csvMu sync.Mutex
	var records io.Writer = io.Discard
	if *flagCSV != "" {
		csv, err := os.Create(*flagCSV)
		if err != nil {
			panic(err)
		}
		defer csv.Close()
		records = csv
	}
	out := bufio.NewWriterSize(records, 1<<20)
	fmt.Fprintln(out, "start_s,end_s,batch,service_us,oldest_arrival_s,newest_arrival_s,ok,queue_after")
	start := time.Now()
	var arrived, completed atomic.Int64
	var feedbackTrace []feedbackPoint
	ctrlDone := make(chan struct{})
	go func() {
		defer close(ctrlDone)
		if *feedback {
			adjustWithFeedback(latCh, &batch, &arrived, &completed, arrivals, stop, start, &feedbackTrace)
		}
	}()
	var maxQueue atomic.Int64
	var maxLag atomic.Int64
	go func() {
		defer close(arrivals)
		for pi, p := range specs {
			n := int((p.End - p.Start) * float64(p.Rate))
			for k := 0; k < n; {
				now := time.Since(start).Nanoseconds()
				target := int64(p.Start*1e9) + int64(float64(k)*1e9/float64(p.Rate))
				if target > now {
					time.Sleep(time.Duration(target - now))
					continue
				}
				// Release all due arrivals without waiting for database completion.
				due := int(float64(now-int64(p.Start*1e9))*float64(p.Rate)/1e9) + 1
				if due > n {
					due = n
				}
				for ; k < due; k++ {
					scheduled := int64(p.Start*1e9) + int64(float64(k)*1e9/float64(p.Rate))
					lag := time.Since(start).Nanoseconds() - scheduled
					if lag > maxLag.Load() {
						maxLag.Store(lag)
					}
					arrivals <- arrival{scheduled, pi}
					if *feedback {
						arrived.Add(1)
					}
				}
				if q := int64(len(arrivals)); q > maxQueue.Load() {
					maxQueue.Store(q)
				}
			}
		}
	}()
	results := make([]dynamicWorker, *flagConcurrency)
	var wg sync.WaitGroup
	for w := range results {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			rnd := rand.New(rand.NewSource(*flagSeed + int64(w)*9973))
			r := &results[w]
			for {
				b := int(batch.Load())
				items := make([]arrival, 0, b)
				if *flushAfter > 0 {
					items = collect(arrivals, b, start)
				} else {
					for len(items) < b {
						a, ok := <-arrivals
						if !ok {
							break
						}
						items = append(items, a)
					}
				}
				if len(items) == 0 {
					return
				}
				t0 := time.Now()
				ok := sendBatch(client, *flagAddr, rnd, len(items))
				t1 := time.Now()
				service := t1.Sub(t0).Microseconds()
				r.Service = append(r.Service, service)
				if ok {
					r.OK += int64(len(items))
					if *feedback {
						completed.Add(int64(len(items)))
					}
				} else {
					r.Errors += int64(len(items))
				}
				for _, a := range items {
					r.Lat[a.phase] = append(r.Lat[a.phase], (t1.Sub(start).Nanoseconds()-a.ns)/1000)
				}
				if *feedback {
					select {
					case latCh <- service:
					default:
					}
				}
				csvMu.Lock()
				fmt.Fprintf(out, "%.6f,%.6f,%d,%d,%.6f,%.6f,%t,%d\n", t0.Sub(start).Seconds(), t1.Sub(start).Seconds(), len(items), service, float64(items[0].ns)/1e9, float64(items[len(items)-1].ns)/1e9, ok, len(arrivals))
				csvMu.Unlock()
			}
		}(w)
	}
	wg.Wait()
	elapsed := time.Since(start).Seconds()
	close(stop)
	<-ctrlDone
	out.Flush()
	var service []int64
	var all []int64
	var ack, errors int64
	phases := make([]map[string]any, 0, 8)
	for _, r := range results {
		service = append(service, r.Service...)
		ack += r.OK
		errors += r.Errors
	}
	for i, p := range specs {
		var lats []int64
		for _, r := range results {
			lats = append(lats, r.Lat[i]...)
		}
		all = append(all, lats...)
		sort.Slice(lats, func(i, j int) bool { return lats[i] < lats[j] })
		var viol int
		for _, v := range lats {
			if v > flagTargetP99.Microseconds() {
				viol++
			}
		}
		phases = append(phases, map[string]any{"name": p.Name, "start_s": p.Start, "end_s": p.End, "offered_rate": p.Rate, "statements": len(lats), "e2e_p50_us": quant(lats, .5), "e2e_p99_us": quant(lats, .99), "e2e_p999_us": quant(lats, .999), "slo_violations": viol})
	}
	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
	sort.Slice(service, func(i, j int) bool { return service[i] < service[j] })
	s := map[string]any{"label": *flagLabel, "offered_statements": total, "acknowledged_statements": ack, "error_statements": errors, "duration_sec": elapsed, "arrival_duration_sec": specs[7].End, "statements_per_sec": float64(ack) / elapsed, "e2e_p50_us": quant(all, .5), "e2e_p99_us": quant(all, .99), "e2e_p999_us": quant(all, .999), "service_p99_us": quant(service, .99), "max_queue": maxQueue.Load(), "max_generator_lag_ms": float64(maxLag.Load()) / 1e6, "final_batch": batch.Load(), "phases": phases, "target_p99_us": flagTargetP99.Microseconds(), "controller_signal": "fixed batch; feedback disabled", "time_scale": *flagScale}
	s["flush_after_ms"] = flushAfter.Milliseconds()
	if *feedback {
		s["controller_signal"] = "HTTP batch p99, actual arrivals/completions, channel backlog and change"
		s["feedback_timeline"] = feedbackTrace
	}
	data, _ := json.MarshalIndent(s, "", "  ")
	if *flagSummary == "" {
		fmt.Println(string(data))
	} else if err := os.WriteFile(*flagSummary, data, 0644); err != nil {
		panic(err)
	}
	fmt.Printf("offered=%d ack=%d errors=%d elapsed=%.3f e2e_p99_ms=%.3f\n", total, ack, errors, elapsed, quant(all, .99)/1000)
}

var flushAfter = flag.Duration("flush-after", 0, "max age of oldest collected SQL before submitting a partial batch")
var feedback = flag.Bool("feedback", true, "enable queue and completion rate feedback")

func collect(queue <-chan arrival, size int, start time.Time) []arrival {
	items := make([]arrival, 0, size)
	first, ok := <-queue
	if !ok {
		return items
	}
	items = append(items, first)
	deadline := start.Add(time.Duration(first.ns)).Add(*flushAfter)
	for len(items) < size {
		// Consume already available work even if it is overdue; never wait for
		// future arrivals past the deadline.
		select {
		case item, open := <-queue:
			if !open {
				return items
			}
			items = append(items, item)
			continue
		default:
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return items
		}
		timer := time.NewTimer(remaining)
		select {
		case item, open := <-queue:
			timer.Stop()
			if !open {
				return items
			}
			items = append(items, item)
		case <-timer.C:
			return items
		}
	}
	return items
}

type feedbackPoint struct {
	TimeMS             int64   `json:"t_ms"`
	ArrivalsPerSecond  float64 `json:"arrivals_per_second"`
	CompletedPerSecond float64 `json:"completed_per_second"`
	Queue              int     `json:"queue"`
	QueueChange        int     `json:"queue_change"`
	Samples            int     `json:"samples"`
	ServiceP99         float64 `json:"service_p99_us"`
	Batch              int     `json:"batch"`
	Decision           string  `json:"decision"`
}

func adjustWithFeedback(latencies <-chan int64, batch, arrived, completed *atomic.Int64,
	queue <-chan arrival, stop <-chan struct{}, start time.Time, trace *[]feedbackPoint) {
	ticker := time.NewTicker(400 * time.Millisecond)
	defer ticker.Stop()
	previousTime := start
	var previousArrivals, previousCompleted int64
	previousQueue, consecutiveHigh := 0, 0
	var samples []int64
	var trialRate float64
	trialBatch, holdWindows := 0, 0
	target := float64(flagTargetP99.Microseconds())
	for {
		select {
		case <-stop:
			return
		case latency := <-latencies:
			samples = append(samples, latency)
		case now := <-ticker.C:
			arrivals, completions := arrived.Load(), completed.Load()
			seconds := now.Sub(previousTime).Seconds()
			input := float64(arrivals-previousArrivals) / seconds
			output := float64(completions-previousCompleted) / seconds
			previousTime, previousArrivals, previousCompleted = now, arrivals, completions
			queued := len(queue)
			growth := queued - previousQueue
			previousQueue = queued
			current := int(batch.Load())
			next, reason := current, "hold"
			var p99 float64
			if len(samples) >= 8 {
				sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
				p99 = quant(samples, .99)
			}
			busy := queued >= *flagConcurrency*current
			switch {
			case p99 == 0:
				consecutiveHigh = 0
				reason = "insufficient_samples"
			case trialBatch != 0:
				holdWindows--
				reason = "observe_probe"
				if holdWindows == 0 {
					if busy && growth > 0 && output < trialRate*.9 {
						next, reason = trialBatch, "rollback_throughput_loss"
					}
					trialBatch, consecutiveHigh = 0, 0
				}
			case p99 >= target:
				consecutiveHigh++
				if consecutiveHigh >= 2 && current > *flagMinBatch {
					next = max(*flagMinBatch, current-current/8-1)
					trialBatch, trialRate, holdWindows = current, output, 3
					consecutiveHigh = 0
					reason = "probe_smaller_batch"
				}
			default:
				consecutiveHigh = 0
				if busy && growth > 0 && input > output && p99 < target*.85 && current < *flagMaxBatch {
					next = min(*flagMaxBatch, current+max(1, current/4))
					reason = "grow_to_drain_queue"
				}
			}
			batch.Store(int64(next))
			*trace = append(*trace, feedbackPoint{now.Sub(start).Milliseconds(), input, output, queued, growth, len(samples), p99, next, reason})
			samples = samples[:0]
		}
	}
}
