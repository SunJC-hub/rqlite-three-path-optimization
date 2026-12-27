//go:build !rqadapt && !rqrouter && !rqsnap

// rqload is a small, dependency-free load generator for the rqlite course project.
// It supports closed-loop and open-loop write/read workloads, bulk writes,
// queued writes, deterministic data preloading and per-request CSV capture.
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
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type record struct {
	Worker   int    `json:"worker"`
	Seq      int64  `json:"seq"`
	StartNS  int64  `json:"start_ns"`
	LatencyU int64  `json:"latency_us"`
	Status   int    `json:"status"`
}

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
	Label           string            `json:"label"`
	Mode            string            `json:"mode"`
	Addrs           []string          `json:"addrs"`
	Concurrency     int               `json:"concurrency"`
	Batch           int               `json:"batch"`
	DurationSec     float64           `json:"duration_sec"`
	Requests        int64             `json:"requests"`
	Errors          int64             `json:"errors"`
	Statements      int64             `json:"statements"`
	RequestsPerSec  float64           `json:"requests_per_sec"`
	StatementsPerSec float64          `json:"statements_per_sec"`
	Latency         latencyStats      `json:"latency"`
	Start           string            `json:"start"`
	End             string            `json:"end"`
	Extra           map[string]string `json:"extra,omitempty"`
}

type workerResult struct {
	latencies []int64
	records   []record
	requests  int64
	errors    int64
}

var (
	flagAddrs      = flag.String("addr", "127.0.0.1:4001", "comma separated rqlite HTTP addresses")
	flagMode       = flag.String("mode", "write", "write|read|preload")
	flagConcurrency = flag.Int("concurrency", 1, "number of concurrent clients")
	flagDuration   = flag.Duration("duration", 10*time.Second, "measurement duration (closed loop); ignored in preload")
	flagRequests   = flag.Int64("requests", 0, "if >0, stop after this many requests in total")
	flagWarmup     = flag.Duration("warmup", 0, "warmup duration before recording metrics")
	flagBatch      = flag.Int("batch", 1, "statements per write request")
	flagQueue      = flag.Bool("queue", false, "use queued writes (/db/execute?queue)")
	flagTransaction = flag.Bool("transaction", false, "wrap bulk writes in a transaction")
	flagWriteSQL   = flag.String("write-sql", "INSERT INTO orders(id,user_id,amount,status,created_at,payload) VALUES(?,?,?,?,?,?)", "parameterized write SQL")
	flagWriteWithID = flag.Bool("write-with-id", true, "include explicit id as the first parameter in write SQL")
	flagReadSQL    = flag.String("read-sql", "SELECT amount FROM orders WHERE id=?", "parameterized read SQL")
	flagLevel      = flag.String("level", "", "read consistency level: none|weak|auto|linearizable|strong")
	flagFreshness  = flag.String("freshness", "", "read freshness, e.g. 100ms")
	flagIDStart    = flag.Int64("id-start", 100000000, "first explicit id used by write mode")
	flagIDRange    = flag.Int64("id-range", 0, "id range for read mode; 0 means same as -rows")
	flagRows       = flag.Int64("rows", 0, "preload mode: number of rows to insert")
	flagPayloadSize = flag.Int("payload-size", 96, "payload bytes for generated rows")
	flagSeed       = flag.Int64("seed", 42, "random seed")
	flagCSV        = flag.String("csv", "", "optional per-request CSV output path")
	flagSummary    = flag.String("summary", "", "optional JSON summary output path")
	flagLabel      = flag.String("label", "", "run label")
	flagRate       = flag.Int("rate", 0, "open-loop total requests/sec; 0 means closed loop")
	flagTimeout    = flag.Duration("timeout", 60*time.Second, "HTTP client timeout")
	flagProgress   = flag.Int64("progress", 0, "preload: print progress every N rows")
)

func main() {
	flag.Parse()
	addrs := splitAddrs(*flagAddrs)
	if len(addrs) == 0 {
		fmt.Fprintln(os.Stderr, "no address")
		os.Exit(2)
	}
	client := &http.Client{
		Timeout: *flagTimeout,
		Transport: &http.Transport{
			MaxIdleConns:        1024,
			MaxIdleConnsPerHost: 256,
			IdleConnTimeout:     90 * time.Second,
			DisableCompression:  true,
		},
	}

	if *flagMode == "preload" {
		runPreload(client, addrs)
		return
	}

	start := time.Now()
	stop := make(chan struct{})
	var globalReq int64
	var globalStmt int64
	var globalErr int64
	var idCounter int64 = *flagIDStart
	var wg sync.WaitGroup
	results := make([]workerResult, *flagConcurrency)

	if *flagDuration > 0 {
		go func() {
			time.Sleep(*flagDuration)
			close(stop)
		}()
	}

	for w := 0; w < *flagConcurrency; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			runWorker(client, addrs, w, stop, &globalReq, &globalStmt, &globalErr, &results[w], &idCounter)
		}(w)
	}
	wg.Wait()
	end := time.Now()

	allLat := make([]int64, 0, 1<<20)
	var records []record
	for _, r := range results {
		allLat = append(allLat, r.latencies...)
		records = append(records, r.records...)
	}
	if *flagCSV != "" {
		writeCSV(*flagCSV, records)
	}
	elapsed := end.Sub(start).Seconds()
	measureSec := elapsed - flagWarmup.Seconds()
	if measureSec <= 0 {
		measureSec = elapsed
	}
	reqs := atomic.LoadInt64(&globalReq)
	stmts := atomic.LoadInt64(&globalStmt)
	s := summary{
		Label:            *flagLabel,
		Mode:             *flagMode,
		Addrs:            addrs,
		Concurrency:      *flagConcurrency,
		Batch:            *flagBatch,
		DurationSec:      round(measureSec, 3),
		Requests:         reqs,
		Errors:           atomic.LoadInt64(&globalErr),
		Statements:       stmts,
		RequestsPerSec:   round(float64(reqs)/measureSec, 3),
		StatementsPerSec: round(float64(stmts)/measureSec, 3),
		Latency:          computeLatency(allLat),
		Start:            start.Format(time.RFC3339Nano),
		End:              end.Format(time.RFC3339Nano),
		Extra: map[string]string{
			"queue":       strconv.FormatBool(*flagQueue),
			"transaction": strconv.FormatBool(*flagTransaction),
			"level":       *flagLevel,
			"freshness":   *flagFreshness,
			"rate":        strconv.Itoa(*flagRate),
			"warmup":      flagWarmup.String(),
			"total_elapsed_sec": strconv.FormatFloat(round(elapsed, 3), 'f', 3, 64),
		},
	}
	b, _ := json.MarshalIndent(s, "", "  ")
	fmt.Println(string(b))
	if *flagSummary != "" {
		_ = os.WriteFile(*flagSummary, b, 0o644)
	}
}

func splitAddrs(s string) []string {
	var out []string
	for _, a := range strings.Split(s, ",") {
		a = strings.TrimSpace(a)
		if a == "" {
			continue
		}
		if !strings.HasPrefix(a, "http://") && !strings.HasPrefix(a, "https://") {
			a = "http://" + a
		}
		out = append(out, a)
	}
	return out
}

func runWorker(client *http.Client, addrs []string, worker int, stop <-chan struct{},
	globalReq, globalStmt, globalErr *int64, out *workerResult, idCounter *int64) {
	rnd := rand.New(rand.NewSource(*flagSeed + int64(worker)*9973))
	start := time.Now()
	seq := int64(0)
	var rrCounter int64

	var ticker *time.Ticker
	if *flagRate > 0 {
		interval := time.Duration(float64(time.Second) * float64(*flagConcurrency) / float64(*flagRate))
		if interval <= 0 {
			interval = time.Microsecond
		}
		ticker = time.NewTicker(interval)
		defer ticker.Stop()
	}

	for {
		select {
		case <-stop:
			return
		default:
		}
		if *flagRequests > 0 && atomic.LoadInt64(globalReq) >= *flagRequests {
			return
		}
		var intended time.Time
		if ticker != nil {
			<-ticker.C
			intended = time.Now()
		}

		var (
			addr  string
			nstmt int64
			ok    bool
		)
		if len(addrs) == 1 {
			addr = addrs[0]
		} else {
			addr = addrs[int(atomic.AddInt64(&rrCounter, 1))%len(addrs)]
		}

		t0 := time.Now()
		if intended.IsZero() {
			intended = t0
		}
		switch *flagMode {
		case "write":
			nstmt, ok = doWrite(client, addr, rnd, idCounter)
		case "read":
			nstmt, ok = doRead(client, addr, rnd)
		default:
			fmt.Fprintln(os.Stderr, "unknown mode:", *flagMode)
			return
		}
		t1 := time.Now()
		latUS := t1.Sub(intended).Microseconds()
		if latUS < 0 {
			latUS = 0
		}

		seq++
		measured := t1.Sub(start) >= *flagWarmup
		if measured {
			atomic.AddInt64(globalReq, 1)
			if !ok {
				atomic.AddInt64(globalErr, 1)
			} else {
				atomic.AddInt64(globalStmt, nstmt)
			}
			out.latencies = append(out.latencies, latUS)
			if *flagCSV != "" {
				status := -1
				if ok {
					status = http.StatusOK
				}
				out.records = append(out.records, record{
					Worker: worker, Seq: seq, StartNS: intended.UnixNano(),
					LatencyU: latUS, Status: status,
				})
			}
		}
	}
}

// parseExecuteResponse inspects an rqlite /db/execute body. rqlite may return
// HTTP 200 together with an error body (e.g. when a follower fails to forward a
// write to the leader: {"results":[],"error":"dial tcp ..."}). Treating only the
// status code as success over-counts acknowledged writes, so we check the body
// and report whether any statement in the batch failed.
func parseExecuteResponse(data []byte) bool {
	var resp struct {
		Results []map[string]any `json:"results"`
		Error   string           `json:"error"`
	}
	if err := json.Unmarshal(data, &resp); err != nil {
		return false
	}
	if resp.Error != "" {
		return false
	}
	for _, r := range resp.Results {
		if e, ok := r["error"]; ok && e != nil && fmt.Sprint(e) != "" {
			return false
		}
	}
	return true
}

func doWrite(client *http.Client, addr string, rnd *rand.Rand, idCounter *int64) (int64, bool) {
	batch := *flagBatch
	if batch < 1 {
		batch = 1
	}
	rows := make([][]any, 0, batch)
	for i := 0; i < batch; i++ {
		id := atomic.AddInt64(idCounter, 1)
		uid := rnd.Int63n(1_000_000)
		amount := float64(rnd.Int63n(100000)) / 100.0
		status := statuses[rnd.Intn(len(statuses))]
		ts := time.Now().Unix()
		payload := payloads[rnd.Intn(len(payloads))]
		if *flagWriteWithID {
			rows = append(rows, []any{*flagWriteSQL, id, uid, amount, status, ts, payload})
		} else {
			rows = append(rows, []any{*flagWriteSQL, uid, amount, status, ts, payload})
		}
	}
	body, _ := json.Marshal(rows)
	endpoint := "/db/execute"
	q := url.Values{}
	if *flagQueue {
		q.Set("queue", "")
	}
	if *flagTransaction {
		q.Set("transaction", "true")
	}
	if len(q) > 0 {
		endpoint += "?" + q.Encode()
	}
	req, err := http.NewRequest(http.MethodPost, addr+endpoint, bytes.NewReader(body))
	if err != nil {
		return 0, false
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return 0, false
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if resp.StatusCode != http.StatusOK {
		return 0, false
	}
	if !parseExecuteResponse(data) {
		return 0, false
	}
	return int64(batch), true
}

func doRead(client *http.Client, addr string, rnd *rand.Rand) (int64, bool) {
	max := *flagIDRange
	if max <= 0 {
		max = *flagRows
	}
	if max <= 0 {
		max = 100000
	}
	id := rnd.Int63n(max) + 1
	q := url.Values{}
	q.Set("q", *flagReadSQL)
	// rqlite parameterized query via POST body is simpler; use GET with a
	// parameterized body is not supported, so substitute id for the default SQL.
	sqlText := strings.Replace(*flagReadSQL, "?", strconv.FormatInt(id, 10), 1)
	q.Set("q", sqlText)
	if *flagLevel != "" {
		q.Set("level", *flagLevel)
	}
	if *flagFreshness != "" {
		q.Set("freshness", *flagFreshness)
	}
	req, err := http.NewRequest(http.MethodGet, addr+"/db/query?"+q.Encode(), nil)
	if err != nil {
		return 0, false
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, false
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusOK {
		return 0, false
	}
	if bytes.Contains(data, []byte(`"error"`)) {
		return 0, false
	}
	return 1, true
}

func runPreload(client *http.Client, addrs []string) {
	rows := *flagRows
	if rows <= 0 {
		fmt.Fprintln(os.Stderr, "-rows required in preload mode")
		os.Exit(2)
	}
	batch := *flagBatch
	if batch < 1 {
		batch = 1
	}
	var next atomic.Int64
	var done atomic.Int64
	var errs atomic.Int64
	var wg sync.WaitGroup
	start := time.Now()
	for w := 0; w < *flagConcurrency; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			rnd := rand.New(rand.NewSource(*flagSeed + int64(w)*7919))
			addr := addrs[w%len(addrs)]
			for {
				begin := next.Add(int64(batch)) - int64(batch)
				if begin >= rows {
					return
				}
				n := int64(batch)
				if begin+n > rows {
					n = rows - begin
				}
				rs := make([][]any, 0, n)
				for i := int64(0); i < n; i++ {
					id := begin + i + 1
					uid := rnd.Int63n(1_000_000)
					amount := float64(rnd.Int63n(100000)) / 100.0
					status := statuses[rnd.Intn(len(statuses))]
					ts := time.Now().Unix()
					payload := payloads[rnd.Intn(len(payloads))]
					rs = append(rs, []any{"INSERT INTO orders(id,user_id,amount,status,created_at,payload) VALUES(?,?,?,?,?,?)", id, uid, amount, status, ts, payload})
				}
				body, _ := json.Marshal(rs)
				req, _ := http.NewRequest(http.MethodPost, addr+"/db/execute?transaction=false", bytes.NewReader(body))
				req.Header.Set("Content-Type", "application/json")
				resp, err := client.Do(req)
				if err != nil {
					errs.Add(1)
					continue
				}
				data, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
				resp.Body.Close()
				if resp.StatusCode != http.StatusOK || !parseExecuteResponse(data) {
					errs.Add(1)
					continue
				}
				d := done.Add(n)
				if *flagProgress > 0 && d%*flagProgress < n {
					el := time.Since(start).Seconds()
					fmt.Fprintf(os.Stderr, "preload %d/%d rows, %.1f rows/s, errors=%d\n", d, rows, float64(d)/el, errs.Load())
				}
			}
		}(w)
	}
	wg.Wait()
	el := time.Since(start).Seconds()
	s := map[string]any{
		"label": *flagLabel, "rows": rows, "batch": batch, "concurrency": *flagConcurrency,
		"elapsed_sec": round(el, 3), "rows_per_sec": round(float64(rows)/el, 3),
		"errors": errs.Load(), "addrs": addrs,
	}
	b, _ := json.MarshalIndent(s, "", "  ")
	fmt.Println(string(b))
	if *flagSummary != "" {
		_ = os.WriteFile(*flagSummary, b, 0o644)
	}
}

func writeCSV(path string, recs []record) {
	f, err := os.Create(path)
	if err != nil {
		fmt.Fprintln(os.Stderr, "csv:", err)
		return
	}
	defer f.Close()
	_, _ = f.WriteString("worker,seq,start_ns,latency_us,status\n")
	buf := make([]byte, 0, 1<<20)
	for _, r := range recs {
		buf = append(buf, fmt.Sprintf("%d,%d,%d,%d,%d\n", r.Worker, r.Seq, r.StartNS, r.LatencyU, r.Status)...)
	}
	_, _ = f.Write(buf)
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
		Count: len(v),
		Mean:  round(float64(sum)/float64(len(v)), 2),
		P50:   pct(0.50), P90: pct(0.90), P95: pct(0.95), P99: pct(0.99), P999: pct(0.999),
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

var statuses = []string{"new", "paid", "shipped", "cancelled", "refunded"}

var payloads = func() []string {
	out := make([]string, 64)
	for i := range out {
		out[i] = strings.Repeat(string(rune('a'+i%26)), 96)
	}
	return out
}()
