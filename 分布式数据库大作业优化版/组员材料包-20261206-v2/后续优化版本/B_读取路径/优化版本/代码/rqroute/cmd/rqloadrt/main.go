// rqloadrt is a read-only closed-loop load generator that uses rqroute as an
// in-process http.RoundTripper. It mirrors the read workload used by rqload,
// but sends every successful safe read directly to the chosen rqlite node.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"rqroute"
)

type latencyStats struct {
	Count int     `json:"count"`
	Mean  float64 `json:"mean_us"`
	P50   float64 `json:"p50_us"`
	P90   float64 `json:"p90_us"`
	P95   float64 `json:"p95_us"`
	P99   float64 `json:"p99_us"`
	P999  float64 `json:"p999_us"`
	Min   float64 `json:"min_us"`
	Max   float64 `json:"max_us"`
}

type summary struct {
	Label            string            `json:"label"`
	Mode             string            `json:"mode"`
	Addrs            []string          `json:"addrs"`
	Concurrency      int               `json:"concurrency"`
	DurationSec      float64           `json:"duration_sec"`
	Requests         int64             `json:"requests"`
	Errors           int64             `json:"errors"`
	Statements       int64             `json:"statements"`
	RequestsPerSec   float64           `json:"requests_per_sec"`
	StatementsPerSec float64           `json:"statements_per_sec"`
	Latency          latencyStats      `json:"latency"`
	Start            string            `json:"start"`
	End              string            `json:"end"`
	Extra            map[string]string `json:"extra,omitempty"`
	Routing          rqroute.Stats     `json:"routing"`
}

type workerResult struct {
	latencies []int64
	requests  int64
	errors    int64
}

var (
	flagLeader          = flag.String("leader", "127.0.0.1:4001", "rqlite leader HTTP address")
	flagReplicas        = flag.String("replicas", "127.0.0.1:4007,127.0.0.1:4009", "comma-separated read replica HTTP addresses")
	flagLagThreshold    = flag.Uint64("lag-threshold", 200, "maximum acceptable applied-index lag in Raft entries")
	flagPollInterval    = flag.Duration("poll-interval", 300*time.Millisecond, "replica and leader status poll interval")
	flagPollTimeout     = flag.Duration("poll-timeout", 800*time.Millisecond, "single status probe timeout")
	flagCooldown        = flag.Duration("cooldown", 3*time.Second, "unhealthy replica cooldown")
	flagReplicaTimeout  = flag.Duration("replica-timeout", 250*time.Millisecond, "short deadline for one replica attempt; 0 disables")
	flagConcurrency     = flag.Int("concurrency", 8, "number of concurrent closed-loop readers")
	flagDuration        = flag.Duration("duration", 10*time.Second, "total measurement duration including warmup")
	flagWarmup          = flag.Duration("warmup", 2*time.Second, "warmup excluded from recorded metrics")
	flagRequests        = flag.Int64("requests", 0, "if >0, stop after this many recorded requests")
	flagReadSQL         = flag.String("read-sql", "SELECT amount FROM orders WHERE id=?", "parameterized point-read SQL")
	flagLevel           = flag.String("level", "none", "read consistency level sent to rqlite")
	flagFreshness       = flag.String("freshness", "1s", "freshness value sent to rqlite; empty omits it")
	flagFreshnessStrict = flag.Bool("freshness-strict", false, "send freshness_strict=true")
	flagIDRange         = flag.Int64("id-range", 0, "id range for reads; 0 means -rows")
	flagRows            = flag.Int64("rows", 0, "number of preloaded rows; 0 falls back to 100000")
	flagSeed            = flag.Int64("seed", 42, "deterministic workload seed")
	flagTimeout         = flag.Duration("timeout", 60*time.Second, "whole HTTP client request timeout")
	flagSummary         = flag.String("summary", "", "optional JSON summary output path")
	flagLabel           = flag.String("label", "", "run label")
	flagMaxResponse     = flag.Int64("max-response-bytes", 64<<20, "maximum buffered replica response body")
)

func main() {
	flag.Parse()
	if *flagConcurrency < 1 || *flagDuration <= 0 || *flagWarmup < 0 || *flagWarmup >= *flagDuration {
		fmt.Fprintln(os.Stderr, "invalid concurrency/duration/warmup")
		os.Exit(2)
	}
	leader := normalize(*flagLeader)
	replicas := splitAddrs(*flagReplicas)
	route, err := rqroute.New(rqroute.Config{
		Leader:           leader,
		Replicas:         replicas,
		LagThreshold:     *flagLagThreshold,
		PollInterval:     *flagPollInterval,
		PollTimeout:      *flagPollTimeout,
		Cooldown:         *flagCooldown,
		ReplicaTimeout:   *flagReplicaTimeout,
		MaxResponseBytes: *flagMaxResponse,
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "rqroute:", err)
		os.Exit(2)
	}
	defer route.Close()
	// Prime health and lag before the warmup, so the first measured requests do
	// not all go to the leader merely because the first ticker is still pending.
	route.PollNow(context.Background())

	client := &http.Client{Timeout: *flagTimeout, Transport: route}
	start := time.Now()
	stop := make(chan struct{})
	timer := time.AfterFunc(*flagDuration, func() { close(stop) })
	defer timer.Stop()

	var globalReq atomic.Int64
	var globalStmt atomic.Int64
	var globalErr atomic.Int64
	results := make([]workerResult, *flagConcurrency)
	var wg sync.WaitGroup
	for w := 0; w < *flagConcurrency; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			runWorker(client, leader, w, start, stop, &globalReq, &globalStmt, &globalErr, &results[w])
		}(w)
	}
	wg.Wait()
	if !timer.Stop() {
		// The timer already fired; every worker has nevertheless exited after
		// observing stop, and end below includes only their final in-flight call.
	}
	end := time.Now()

	allLat := make([]int64, 0, globalReq.Load())
	for _, r := range results {
		allLat = append(allLat, r.latencies...)
	}
	elapsed := end.Sub(start).Seconds()
	measureSec := elapsed - flagWarmup.Seconds()
	if measureSec <= 0 {
		measureSec = elapsed
	}
	reqs := globalReq.Load()
	stmts := globalStmt.Load()
	s := summary{
		Label:            *flagLabel,
		Mode:             "read",
		Addrs:            []string{leader},
		Concurrency:      *flagConcurrency,
		DurationSec:      round(measureSec, 3),
		Requests:         reqs,
		Errors:           globalErr.Load(),
		Statements:       stmts,
		RequestsPerSec:   round(float64(reqs)/measureSec, 3),
		StatementsPerSec: round(float64(stmts)/measureSec, 3),
		Latency:          computeLatency(allLat),
		Start:            start.Format(time.RFC3339Nano),
		End:              end.Format(time.RFC3339Nano),
		Extra: map[string]string{
			"transport":         "in-process-roundtripper",
			"leader":            leader,
			"replicas":          strings.Join(replicas, ","),
			"lag_threshold":     strconv.FormatUint(*flagLagThreshold, 10),
			"level":             *flagLevel,
			"freshness":         *flagFreshness,
			"freshness_strict":  strconv.FormatBool(*flagFreshnessStrict),
			"warmup":            flagWarmup.String(),
			"total_elapsed_sec": strconv.FormatFloat(round(elapsed, 3), 'f', 3, 64),
		},
		Routing: route.Stats(),
	}
	b, _ := json.MarshalIndent(s, "", "  ")
	fmt.Println(string(b))
	if *flagSummary != "" {
		if err := os.WriteFile(*flagSummary, b, 0o644); err != nil {
			fmt.Fprintln(os.Stderr, "summary:", err)
			os.Exit(1)
		}
	}
}

func normalize(a string) string {
	a = strings.TrimSpace(a)
	if !strings.HasPrefix(a, "http://") && !strings.HasPrefix(a, "https://") {
		a = "http://" + a
	}
	return strings.TrimRight(a, "/")
}

func splitAddrs(s string) []string {
	var out []string
	for _, a := range strings.Split(s, ",") {
		if a = strings.TrimSpace(a); a != "" {
			out = append(out, normalize(a))
		}
	}
	return out
}

func runWorker(client *http.Client, base string, worker int, start time.Time, stop <-chan struct{}, globalReq, globalStmt, globalErr *atomic.Int64, out *workerResult) {
	rnd := rand.New(rand.NewSource(*flagSeed + int64(worker)*9973))
	for {
		select {
		case <-stop:
			return
		default:
		}
		if *flagRequests > 0 && globalReq.Load() >= *flagRequests {
			return
		}
		t0 := time.Now()
		ok := doRead(client, base, rnd)
		t1 := time.Now()
		if t1.Sub(start) < *flagWarmup {
			continue
		}
		latUS := t1.Sub(t0).Microseconds()
		if latUS < 0 {
			latUS = 0
		}
		globalReq.Add(1)
		out.requests++
		out.latencies = append(out.latencies, latUS)
		if ok {
			globalStmt.Add(1)
		} else {
			globalErr.Add(1)
			out.errors++
		}
	}
}

func doRead(client *http.Client, base string, rnd *rand.Rand) bool {
	maxID := *flagIDRange
	if maxID <= 0 {
		maxID = *flagRows
	}
	if maxID <= 0 {
		maxID = 100000
	}
	id := rnd.Int63n(maxID) + 1
	q := url.Values{}
	q.Set("q", strings.Replace(*flagReadSQL, "?", strconv.FormatInt(id, 10), 1))
	if *flagLevel != "" {
		q.Set("level", *flagLevel)
	}
	if *flagFreshness != "" {
		q.Set("freshness", *flagFreshness)
	}
	if *flagFreshnessStrict {
		q.Set("freshness_strict", "true")
	}
	req, err := http.NewRequest(http.MethodGet, base+"/db/query?"+q.Encode(), nil)
	if err != nil {
		return false
	}
	resp, err := client.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	data, readErr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if readErr != nil || resp.StatusCode != http.StatusOK {
		return false
	}
	return !bytes.Contains(data, []byte(`"error"`))
}

func computeLatency(v []int64) latencyStats {
	if len(v) == 0 {
		return latencyStats{}
	}
	sort.Slice(v, func(i, j int) bool { return v[i] < v[j] })
	var sum int64
	for _, x := range v {
		sum += x
	}
	pct := func(p float64) float64 {
		idx := int(float64(len(v)-1) * p)
		if idx < 0 {
			idx = 0
		}
		return float64(v[idx])
	}
	return latencyStats{
		Count: len(v), Mean: round(float64(sum)/float64(len(v)), 2),
		P50: pct(0.50), P90: pct(0.90), P95: pct(0.95), P99: pct(0.99), P999: pct(0.999),
		Min: float64(v[0]), Max: float64(v[len(v)-1]),
	}
}

func round(v float64, places int) float64 {
	p := 1.0
	for i := 0; i < places; i++ {
		p *= 10
	}
	return float64(int64(v*p+0.5)) / p
}
