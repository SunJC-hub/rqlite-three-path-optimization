//go:build rqrouter && !rqadapt

// rqrouter is a lag-aware HTTP read router for the rqlite course project.
// It polls each read replica's /status, routes eligible reads to the least
// loaded / least lagging replica, and falls back to the Leader when no replica
// is healthy or within the configured lag budget.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type raftStatus struct {
	Store struct {
		Raft struct {
			State        string `json:"state"`
			AppliedIndex uint64 `json:"applied_index"`
			CommitIndex  uint64 `json:"commit_index"`
		} `json:"raft"`
	} `json:"store"`
}

type replica struct {
	addr            string
	appliedIndex    atomic.Uint64
	healthy         atomic.Bool
	lastPoll        atomic.Int64
	blockedUntil    atomic.Int64
	inFlight        atomic.Int64
	successes       atomic.Int64
	cooldownEntries atomic.Int64
	attempts        atomic.Int64
	hits            atomic.Int64
	errors          atomic.Int64
}

type router struct {
	leaderAddr string
	replicas   []*replica
	client     *http.Client
	pollClient *http.Client

	lagThreshold uint64
	cooldown     time.Duration
	pollInterval time.Duration

	leaderCommit atomic.Uint64
	rr           atomic.Uint64

	totalRequests       atomic.Int64
	leaderHits          atomic.Int64
	replicaHits         atomic.Int64
	fallbacks           atomic.Int64
	errors              atomic.Int64
	clientErrors        atomic.Int64
	timeouts            atomic.Int64
	successfulFallbacks atomic.Int64
	statusErrors        atomic.Int64
	semanticErrors      atomic.Int64
	clientCancels       atomic.Int64
}

var (
	flagListen         = flag.String("listen", "127.0.0.1:5001", "router listen address")
	flagLeader         = flag.String("leader", "127.0.0.1:4001", "leader HTTP address")
	flagReplicas       = flag.String("replicas", "127.0.0.1:4007,127.0.0.1:4009", "comma separated read replica HTTP addresses")
	flagLagThreshold   = flag.Int("lag-threshold", 100, "maximum acceptable applied-index lag (entries)")
	flagPollInterval   = flag.Duration("poll-interval", 300*time.Millisecond, "replica status poll interval")
	flagPollTimeout    = flag.Duration("poll-timeout", 800*time.Millisecond, "replica /status health probe timeout")
	flagCooldown       = flag.Duration("cooldown", 3*time.Second, "unhealthy replica cooldown")
	flagTimeout        = flag.Duration("timeout", 10*time.Second, "upstream request timeout")
	flagFast           = flag.Bool("proxy-fast", true, "use pooled buffers and allocation-free selection")
	flagReplicaTimeout = flag.Duration("replica-timeout", 0, "replica-only deadline; 0 disables short deadline")
	flagDebug          = flag.Bool("debug", false, "log routing decisions")
)

func main() {
	flag.Parse()
	rt := &router{
		leaderAddr:   normalize(*flagLeader),
		lagThreshold: uint64(*flagLagThreshold),
		cooldown:     *flagCooldown,
		pollInterval: *flagPollInterval,
		client: &http.Client{
			Timeout: *flagTimeout,
			Transport: &http.Transport{
				MaxIdleConns:        256,
				MaxIdleConnsPerHost: 128,
				IdleConnTimeout:     60 * time.Second,
			},
		},
		// Health probes must fail fast: a stalled replica (e.g. SIGSTOP) must not
		// block the whole poll loop for the full upstream request timeout.
		pollClient: &http.Client{Timeout: *flagPollTimeout},
	}
	for _, a := range strings.Split(*flagReplicas, ",") {
		a = strings.TrimSpace(a)
		if a == "" {
			continue
		}
		r := &replica{addr: normalize(a)}
		r.healthy.Store(false)
		rt.replicas = append(rt.replicas, r)
	}
	if len(rt.replicas) == 0 {
		log.Fatal("no replicas configured")
	}
	go rt.pollLoop()
	mux := http.NewServeMux()
	mux.HandleFunc("/__router_stats", rt.handleStats)
	mux.HandleFunc("/", rt.handleProxy)
	addr := *flagListen
	log.Printf("rqrouter listening on %s, leader=%s replicas=%d lag_threshold=%d",
		addr, rt.leaderAddr, len(rt.replicas), rt.lagThreshold)
	log.Fatal(http.ListenAndServe(addr, mux))
}

func normalize(a string) string {
	if strings.HasPrefix(a, "http://") || strings.HasPrefix(a, "https://") {
		return strings.TrimRight(a, "/")
	}
	return "http://" + strings.TrimRight(a, "/")
}

func (rt *router) pollLoop() {
	t := time.NewTicker(rt.pollInterval)
	defer t.Stop()
	for range t.C {
		// Poll concurrently so one stalled replica cannot delay the probes of the
		// leader and the other replicas (and therefore route decisions).
		go rt.pollLeader()
		for _, rep := range rt.replicas {
			go rt.pollReplica(rep)
		}
	}
}

func (rt *router) pollLeader() {
	st, err := rt.fetchStatus(rt.pollClient, rt.leaderAddr)
	if err != nil {
		return
	}
	rt.leaderCommit.Store(st.Store.Raft.CommitIndex)
}

func (rt *router) pollReplica(rep *replica) {
	st, err := rt.fetchStatus(rt.pollClient, rep.addr)
	if err != nil {
		rt.markFailed(rep)
		rep.lastPoll.Store(time.Now().UnixNano())
		if *flagDebug {
			log.Printf("replica %s unhealthy: %v", rep.addr, err)
		}
		return
	}
	rep.appliedIndex.Store(st.Store.Raft.AppliedIndex)
	rep.lastPoll.Store(time.Now().UnixNano())
	rep.healthy.Store(true)
	if *flagDebug {
		log.Printf("replica %s applied=%d healthy=true", rep.addr, st.Store.Raft.AppliedIndex)
	}
}

func (rt *router) fetchStatus(client *http.Client, addr string) (*raftStatus, error) {
	req, err := http.NewRequest(http.MethodGet, addr+"/status", nil)
	if err != nil {
		return nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("status %d", resp.StatusCode)
	}
	var st raftStatus
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&st); err != nil {
		return nil, err
	}
	return &st, nil
}

func (rt *router) eligible() []*replica {
	commit := rt.leaderCommit.Load()
	out := make([]*replica, 0, len(rt.replicas))
	for _, rep := range rt.replicas {
		if !rt.canUse(rep, time.Now().UnixNano()) {
			continue
		}
		applied := rep.appliedIndex.Load()
		if applied == 0 {
			continue
		}
		var lag uint64
		if commit > applied {
			lag = commit - applied
		}
		if lag <= rt.lagThreshold {
			out = append(out, rep)
		}
	}
	return out
}

func (rt *router) markFailed(rep *replica) {
	rep.healthy.Store(false)
	rep.cooldownEntries.Add(1)
	until := time.Now().Add(rt.cooldown).UnixNano()
	for old := rep.blockedUntil.Load(); old < until; old = rep.blockedUntil.Load() {
		if rep.blockedUntil.CompareAndSwap(old, until) {
			break
		}
	}
}
func (rt *router) canUse(rep *replica, now int64) bool {
	return rep.healthy.Load() && now >= rep.blockedUntil.Load()
}
func (rt *router) pickReplica() *replica {
	if !*flagFast {
		return rt.pickReplicaLegacy()
	}
	// One consistent leader-index snapshot; rotate iteration order for tied lags.
	commit := rt.leaderCommit.Load()
	now := time.Now().UnixNano()
	start := int(rt.rr.Add(1) % uint64(len(rt.replicas)))
	var best *replica
	var bestLag uint64
	for i := 0; i < len(rt.replicas); i++ {
		rep := rt.replicas[(start+i)%len(rt.replicas)]
		if !rt.canUse(rep, now) {
			continue
		}
		applied := rep.appliedIndex.Load()
		if applied == 0 {
			continue
		}
		var lag uint64
		if commit > applied {
			lag = commit - applied
		}
		if lag > rt.lagThreshold {
			continue
		}
		if best == nil || lag < bestLag {
			best = rep
			bestLag = lag
		}
	}
	return best
}

func (rt *router) pickReplicaLegacy() *replica {
	cand := rt.eligible()
	if len(cand) == 0 {
		return nil
	}
	// choose the replica with the smallest lag; break ties round-robin
	best := cand[0]
	bestLag := rt.lagOf(best)
	for _, rep := range cand[1:] {
		if lag := rt.lagOf(rep); lag < bestLag {
			best, bestLag = rep, lag
		}
	}
	// if multiple replicas tie at the minimal lag, round-robin among them
	ties := make([]*replica, 0, len(cand))
	for _, rep := range cand {
		if rt.lagOf(rep) == bestLag {
			ties = append(ties, rep)
		}
	}
	if len(ties) == 1 {
		return ties[0]
	}
	return ties[int(rt.rr.Add(1))%len(ties)]
}

func (rt *router) lagOf(rep *replica) uint64 {
	commit := rt.leaderCommit.Load()
	applied := rep.appliedIndex.Load()
	if applied == 0 || commit <= applied {
		return 0
	}
	return commit - applied
}

// isReplicaSafeRead reports whether a query request may be served by a replica.
func isReplicaSafeRead(path string, query map[string][]string) bool {
	if path != "/db/query" {
		return false
	}
	level := ""
	if v, ok := query["level"]; ok && len(v) > 0 {
		level = strings.ToLower(v[0])
	}
	switch level {
	case "none", "auto":
		return true
	default:
		// weak / linearizable / strong / unset must be served by the leader
		return false
	}
}

func (rt *router) handleStats(w http.ResponseWriter, r *http.Request) {
	out := map[string]any{
		"leader":                  rt.leaderAddr,
		"leader_commit":           rt.leaderCommit.Load(),
		"total":                   rt.totalRequests.Load(),
		"leader_hits":             rt.leaderHits.Load(),
		"replica_hits":            rt.replicaHits.Load(),
		"fallbacks":               rt.fallbacks.Load(),
		"errors":                  rt.errors.Load(),
		"client_errors":           rt.clientErrors.Load(),
		"client_cancels":          rt.clientCancels.Load(),
		"replica_timeouts":        rt.timeouts.Load(),
		"successful_fallbacks":    rt.successfulFallbacks.Load(),
		"replica_status_errors":   rt.statusErrors.Load(),
		"replica_semantic_errors": rt.semanticErrors.Load(),
		"proxy_fast":              *flagFast,
		"replica_timeout_ms":      flagReplicaTimeout.Milliseconds(),
	}
	reps := make([]map[string]any, 0, len(rt.replicas))
	for _, rep := range rt.replicas {
		reps = append(reps, map[string]any{
			"addr":             rep.addr,
			"healthy":          rep.healthy.Load(),
			"applied_index":    rep.appliedIndex.Load(),
			"lag":              rt.lagOf(rep),
			"attempts":         rep.attempts.Load(),
			"hits":             rep.hits.Load(),
			"errors":           rep.errors.Load(),
			"successes":        rep.successes.Load(),
			"in_flight":        rep.inFlight.Load(),
			"blocked_until_ns": rep.blockedUntil.Load(),
			"cooldown_entries": rep.cooldownEntries.Load(),
		})
	}
	out["replicas"] = reps
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(out)
}

// Reuse bounded response buffers. Large bodies are never retained in the pool.
var responseBuffers = sync.Pool{New: func() any { return bytes.NewBuffer(make([]byte, 0, 4096)) }}

const maxBody = 64 << 20

func (rt *router) handleProxy(w http.ResponseWriter, r *http.Request) {
	rt.totalRequests.Add(1)
	var body []byte
	var err error
	// GET/empty requests need neither ReadAll's initial allocation nor a replay buffer.
	if !*flagFast || (r.Body != nil && r.Body != http.NoBody) {
		body, err = io.ReadAll(io.LimitReader(r.Body, maxBody+1))
		if err != nil || len(body) > maxBody {
			http.Error(w, "invalid or oversized request body", http.StatusBadRequest)
			return
		}
	}
	if r.Body != nil {
		_ = r.Body.Close()
	}
	safe := isReplicaSafeRead(r.URL.Path, r.URL.Query()) && (r.Method == http.MethodGet || r.Method == http.MethodHead || r.Method == http.MethodPost)
	target := rt.leaderAddr
	var selected *replica
	if safe {
		selected = rt.pickReplica()
	}
	if selected != nil {
		target = selected.addr
		selected.attempts.Add(1)
		selected.hits.Add(1)
		rt.replicaHits.Add(1)
	} else {
		rt.leaderHits.Add(1)
		if safe {
			rt.fallbacks.Add(1)
		}
	}
	if selected != nil {
		selected.inFlight.Add(1)
	}
	status, header, result, release, err := rt.forward(target, r, body)
	if selected != nil {
		selected.inFlight.Add(-1)
	}
	// A downstream cancellation is not evidence that the selected replica is
	// unhealthy. Do not put it into cooldown or replay a request nobody waits for.
	if selected != nil && err != nil && r.Context().Err() != nil {
		rt.clientErrors.Add(1)
		rt.clientCancels.Add(1)
		release()
		if errors.Is(r.Context().Err(), context.DeadlineExceeded) {
			http.Error(w, "client deadline exceeded", http.StatusGatewayTimeout)
		} else {
			http.Error(w, "client canceled", 499)
		}
		return
	}
	fallback := false
	retryReplica := false
	statusBased := false
	semanticReason := ""
	if selected != nil {
		if err != nil {
			retryReplica = true
		} else if retry, byStatus, reason := retryableReplicaResponse(status, header, result); retry {
			// rqlite can report semantic failures (notably "stale read" under
			// freshness checks, or a lost leader) as HTTP 200 with a top-level
			// error. They are replica failures for routing purposes even though
			// the transport succeeded.
			retryReplica = true
			statusBased = byStatus
			semanticReason = reason
		}
	}
	if retryReplica {
		rt.errors.Add(1)
		rt.fallbacks.Add(1)
		selected.errors.Add(1)
		rt.markFailed(selected)
		if err != nil && isTimeoutError(err) {
			rt.timeouts.Add(1)
		}
		if statusBased {
			rt.statusErrors.Add(1)
		} else if err == nil {
			rt.semanticErrors.Add(1)
			if *flagDebug {
				log.Printf("replica %s semantic failure: %s", selected.addr, semanticReason)
			}
		}
		release()
		target = rt.leaderAddr
		rt.leaderHits.Add(1)
		fallback = true
		status, header, result, release, err = rt.forward(target, r, body)
	}
	defer release()
	if err != nil {
		rt.errors.Add(1)
		rt.clientErrors.Add(1)
		http.Error(w, "router upstream error: "+err.Error(), http.StatusBadGateway)
		return
	}
	if status >= 200 && status < 300 {
		if fallback {
			rt.successfulFallbacks.Add(1)
		} else if selected != nil {
			selected.successes.Add(1)
		}
	}
	copyEndToEndHeaders(w.Header(), header)
	w.Header().Set("X-Rqrouter-Target", target)
	w.WriteHeader(status)
	_, _ = w.Write(result)
}

// isTimeoutError recognizes both context deadlines and network/client timeouts.
func isTimeoutError(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

// retryableReplicaResponse classifies failures that another replica or the
// leader can plausibly serve. A SQL error in results[].error is deliberately
// not retried: it is a query problem, not a replica availability problem.
func retryableReplicaResponse(status int, header http.Header, body []byte) (retry bool, byStatus bool, reason string) {
	switch status {
	case http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true, true, fmt.Sprintf("HTTP %d", status)
	}
	if status < 200 || status >= 300 {
		return false, false, ""
	}
	if len(body) == 0 || len(body) > 1<<20 {
		return false, false, ""
	}
	if ct := header.Get("Content-Type"); ct != "" && !strings.Contains(strings.ToLower(ct), "json") {
		return false, false, ""
	}
	// Fast path: a normal query result has neither key. Parsing every 2xx body
	// would add measurable CPU to the healthy read path; only inspect bodies
	// that could actually carry an error.
	if !bytes.Contains(body, []byte(`"error"`)) && !bytes.Contains(body, []byte(`"error_v2"`)) {
		return false, false, ""
	}
	var envelope struct {
		Error   string `json:"error"`
		ErrorV2 string `json:"error_v2"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		return false, false, ""
	}
	reason = strings.TrimSpace(strings.Join([]string{envelope.Error, envelope.ErrorV2}, " "))
	if reason == "" {
		return false, false, ""
	}
	lower := strings.ToLower(reason)
	for _, marker := range []string{
		"stale read",
		"not leader",
		"leader not found",
		"leadership lost",
		"leader is now unknown",
		"no leader",
		"connection refused",
		"connection reset",
		"broken pipe",
		"unexpected eof",
		"i/o timeout",
		"deadline exceeded",
		"service unavailable",
		"not ready",
	} {
		if strings.Contains(lower, marker) {
			return true, false, reason
		}
	}
	return false, false, reason
}

// Keep responses buffered until complete: body timeouts can then safely retry a
// read before any partial response is exposed. Streaming would lose that property.
func (rt *router) forward(target string, r *http.Request, body []byte) (int, http.Header, []byte, func(), error) {
	noop := func() {}
	ctx := r.Context()
	if target != rt.leaderAddr && *flagReplicaTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, *flagReplicaTimeout)
		defer cancel()
	}
	req, err := http.NewRequestWithContext(ctx, r.Method, target+r.URL.RequestURI(), bytes.NewReader(body))
	if err != nil {
		return 0, nil, nil, noop, err
	}
	copyEndToEndHeaders(req.Header, r.Header)
	resp, err := rt.client.Do(req)
	if err != nil {
		return 0, nil, nil, noop, err
	}
	defer resp.Body.Close()
	if !*flagFast {
		out, err := io.ReadAll(io.LimitReader(resp.Body, maxBody+1))
		if len(out) > maxBody {
			err = fmt.Errorf("upstream body exceeds limit")
		}
		return resp.StatusCode, resp.Header, out, noop, err
	}
	buf := responseBuffers.Get().(*bytes.Buffer)
	buf.Reset()
	release := func() {
		if buf.Cap() <= 64<<10 {
			buf.Reset()
			responseBuffers.Put(buf)
		}
	}
	_, err = buf.ReadFrom(io.LimitReader(resp.Body, maxBody+1))
	if buf.Len() > maxBody {
		err = fmt.Errorf("upstream body exceeds limit")
	}
	return resp.StatusCode, resp.Header, buf.Bytes(), release, err
}

func copyEndToEndHeaders(dst, src http.Header) {
	for k, vs := range src {
		switch http.CanonicalHeaderKey(k) {
		case "Host", "Connection", "Proxy-Connection", "Keep-Alive", "Proxy-Authenticate", "Proxy-Authorization", "Te", "Trailer", "Transfer-Encoding", "Upgrade":
			continue
		}
		blocked := false
		for _, list := range src.Values("Connection") {
			for _, name := range strings.Split(list, ",") {
				if strings.EqualFold(strings.TrimSpace(name), k) {
					blocked = true
				}
			}
		}
		if !blocked {
			dst[k] = append([]string(nil), vs...)
		}
	}
}
