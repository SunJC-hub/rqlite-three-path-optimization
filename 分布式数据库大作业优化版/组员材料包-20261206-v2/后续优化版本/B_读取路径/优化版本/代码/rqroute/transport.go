// Package rqroute implements lag-aware read routing as an in-process
// http.RoundTripper. It preserves the standalone router's safety rules while
// removing the extra HTTP proxy hop for Go clients.
package rqroute

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultMaxResponseBytes int64 = 64 << 20
	defaultMaxRequestBytes  int64 = 8 << 20
	maxStatusBytes                = 1 << 20
	maxRetainedBuffer             = 64 << 10
)

var (
	// ErrResponseTooLarge means a successful upstream response exceeded the
	// transport's buffering limit. It is a local policy error, so it neither
	// retries nor penalizes the selected replica.
	ErrResponseTooLarge = errors.New("rqroute: response body exceeds limit")
	// ErrRequestBodyTooLarge means a safe request with a non-replayable body
	// could not be buffered within MaxRequestBytes.
	ErrRequestBodyTooLarge = errors.New("rqroute: request body exceeds replay limit")
	errLocalRequest        = errors.New("rqroute: local request construction failed")
)

// Config controls routing, polling, and retry behavior. PollInterval and
// PollTimeout must be positive. Cooldown and ReplicaTimeout may be zero;
// ReplicaTimeout=0 disables the short replica deadline.
type Config struct {
	Leader           string
	Replicas         []string
	LagThreshold     uint64
	PollInterval     time.Duration
	PollTimeout      time.Duration
	Cooldown         time.Duration
	ReplicaTimeout   time.Duration
	MaxResponseBytes int64
	MaxRequestBytes  int64
	// Base is the transport that actually connects to each rqlite node. When
	// nil, an owned, connection-pooled http.Transport is created.
	Base http.RoundTripper
}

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
	addr   string
	origin *url.URL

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

// Transport is safe for concurrent use after construction. Call Close to stop
// its background poller when the client is no longer needed.
type Transport struct {
	cfg       Config
	leader    *url.URL
	leaderURL string
	replicas  []*replica
	base      http.RoundTripper
	ownBase   bool
	maxResp   int64
	maxReq    int64

	ctx       context.Context
	cancel    context.CancelFunc
	wg        sync.WaitGroup
	closeOnce sync.Once
	buffers   sync.Pool

	leaderCommit        atomic.Uint64
	leaderLastPollNS    atomic.Int64
	leaderPollErrors    atomic.Int64
	rr                  atomic.Uint64
	totalRequests       atomic.Int64
	leaderHits          atomic.Int64
	replicaHits         atomic.Int64
	fallbacks           atomic.Int64
	errorsCount         atomic.Int64
	clientErrors        atomic.Int64
	timeouts            atomic.Int64
	successfulFallbacks atomic.Int64
	statusErrors        atomic.Int64
	semanticErrors      atomic.Int64
	clientCancels       atomic.Int64
}

// ReplicaStats is one replica's point-in-time counters.
type ReplicaStats struct {
	Addr            string `json:"addr"`
	Healthy         bool   `json:"healthy"`
	AppliedIndex    uint64 `json:"applied_index"`
	Lag             uint64 `json:"lag"`
	Attempts        int64  `json:"attempts"`
	Hits            int64  `json:"hits"`
	Errors          int64  `json:"errors"`
	Successes       int64  `json:"successes"`
	InFlight        int64  `json:"in_flight"`
	BlockedUntilNS  int64  `json:"blocked_until_ns"`
	CooldownEntries int64  `json:"cooldown_entries"`
}

// Stats is a point-in-time snapshot. Errors includes recovered replica
// attempts and terminal upstream failures; ClientErrors counts only failed
// RoundTrip calls. Fallbacks includes safe reads sent directly to the leader
// because no replica was eligible, matching the standalone router's naming.
type Stats struct {
	Leader                string         `json:"leader"`
	LeaderCommit          uint64         `json:"leader_commit"`
	LeaderLastPollNS      int64          `json:"leader_last_poll_ns"`
	LeaderPollErrors      int64          `json:"leader_poll_errors"`
	ReplicaTimeoutMS      int64          `json:"replica_timeout_ms"`
	Total                 int64          `json:"total"`
	LeaderHits            int64          `json:"leader_hits"`
	ReplicaHits           int64          `json:"replica_hits"`
	Fallbacks             int64          `json:"fallbacks"`
	Errors                int64          `json:"errors"`
	ClientErrors          int64          `json:"client_errors"`
	ClientCancels         int64          `json:"client_cancels"`
	ReplicaTimeouts       int64          `json:"replica_timeouts"`
	SuccessfulFallbacks   int64          `json:"successful_fallbacks"`
	ReplicaStatusErrors   int64          `json:"replica_status_errors"`
	ReplicaSemanticErrors int64          `json:"replica_semantic_errors"`
	Replicas              []ReplicaStats `json:"replicas"`
}

// New validates cfg, creates per-node state, and starts the background poller.
// The first background poll happens after PollInterval. PollNow can be used to
// perform an immediate synchronous poll before accepting latency-sensitive
// traffic.
func New(cfg Config) (*Transport, error) {
	if strings.TrimSpace(cfg.Leader) == "" {
		return nil, errors.New("rqroute: leader address is required")
	}
	if len(cfg.Replicas) == 0 {
		return nil, errors.New("rqroute: at least one replica is required")
	}
	if cfg.PollInterval <= 0 {
		return nil, errors.New("rqroute: poll interval must be positive")
	}
	if cfg.PollTimeout <= 0 {
		return nil, errors.New("rqroute: poll timeout must be positive")
	}
	if cfg.Cooldown < 0 || cfg.ReplicaTimeout < 0 {
		return nil, errors.New("rqroute: cooldown and replica timeout cannot be negative")
	}
	if cfg.MaxResponseBytes < 0 || cfg.MaxRequestBytes < 0 {
		return nil, errors.New("rqroute: body limits cannot be negative")
	}

	leader, leaderURL, err := parseOrigin(cfg.Leader)
	if err != nil {
		return nil, fmt.Errorf("rqroute: leader: %w", err)
	}
	t := &Transport{
		cfg:       cfg,
		leader:    leader,
		leaderURL: leaderURL,
		maxResp:   cfg.MaxResponseBytes,
		maxReq:    cfg.MaxRequestBytes,
	}
	if t.maxResp == 0 {
		t.maxResp = defaultMaxResponseBytes
	}
	if t.maxReq == 0 {
		t.maxReq = defaultMaxRequestBytes
	}
	if cfg.Base != nil {
		t.base = cfg.Base
	} else {
		t.base = newBaseTransport()
		t.ownBase = true
	}
	for _, raw := range cfg.Replicas {
		origin, addr, err := parseOrigin(raw)
		if err != nil {
			return nil, fmt.Errorf("rqroute: replica %q: %w", raw, err)
		}
		rep := &replica{addr: addr, origin: origin}
		t.replicas = append(t.replicas, rep)
	}
	t.ctx, t.cancel = context.WithCancel(context.Background())
	t.buffers.New = func() any { return bytes.NewBuffer(make([]byte, 0, 4096)) }
	t.wg.Add(1)
	go t.pollLoop()
	return t, nil
}

func newBaseTransport() *http.Transport {
	d := &net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}
	return &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		DialContext:           d.DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          1024,
		MaxIdleConnsPerHost:   256,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: time.Second,
		DisableCompression:    true,
	}
}

func parseOrigin(raw string) (*url.URL, string, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return nil, "", errors.New("empty address")
	}
	if !strings.Contains(s, "://") {
		s = "http://" + s
	}
	u, err := url.Parse(s)
	if err != nil {
		return nil, "", err
	}
	if (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, "", errors.New("expected an http(s) origin")
	}
	if u.User != nil || (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" {
		return nil, "", errors.New("expected an origin without credentials, path, query, or fragment")
	}
	u.Path = ""
	u.RawPath = ""
	return u, u.Scheme + "://" + u.Host, nil
}

// Close stops background polling and releases idle connections owned by this
// transport. It is safe to call more than once. It does not cancel requests
// that callers already have in flight.
func (t *Transport) Close() error {
	t.closeOnce.Do(func() {
		t.cancel()
		t.wg.Wait()
		if t.ownBase {
			if tr, ok := t.base.(*http.Transport); ok {
				tr.CloseIdleConnections()
			}
		}
	})
	return nil
}

func (t *Transport) pollLoop() {
	defer t.wg.Done()
	ticker := time.NewTicker(t.cfg.PollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-t.ctx.Done():
			return
		case <-ticker.C:
			t.pollAll(t.ctx)
		}
	}
}

// PollNow performs one complete leader-plus-replica status poll and waits for
// all probes in that round. Probe failures are reflected in Stats and do not
// make PollNow fail as a whole.
func (t *Transport) PollNow(ctx context.Context) {
	if ctx == nil {
		ctx = context.Background()
	}
	t.pollAll(ctx)
}

func (t *Transport) pollAll(ctx context.Context) {
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		t.pollLeader(ctx)
	}()
	for _, rep := range t.replicas {
		wg.Add(1)
		go func(rep *replica) {
			defer wg.Done()
			t.pollReplica(ctx, rep)
		}(rep)
	}
	wg.Wait()
}

func (t *Transport) pollLeader(ctx context.Context) {
	st, err := t.fetchStatus(ctx, t.leaderURL)
	if err != nil {
		t.leaderPollErrors.Add(1)
		return
	}
	t.leaderCommit.Store(st.Store.Raft.CommitIndex)
	t.leaderLastPollNS.Store(time.Now().UnixNano())
}

func (t *Transport) pollReplica(ctx context.Context, rep *replica) {
	st, err := t.fetchStatus(ctx, rep.addr)
	if err != nil {
		t.markFailed(rep)
		rep.lastPoll.Store(time.Now().UnixNano())
		return
	}
	rep.appliedIndex.Store(st.Store.Raft.AppliedIndex)
	rep.lastPoll.Store(time.Now().UnixNano())
	rep.healthy.Store(true)
}

func (t *Transport) fetchStatus(parent context.Context, origin string) (*raftStatus, error) {
	ctx, cancel := context.WithTimeout(parent, t.cfg.PollTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, origin+"/status", nil)
	if err != nil {
		return nil, err
	}
	resp, err := t.base.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	if resp.Body == nil {
		resp.Body = http.NoBody
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("status %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxStatusBytes+1))
	if err != nil {
		return nil, err
	}
	if len(body) > maxStatusBytes {
		return nil, errors.New("status response too large")
	}
	var st raftStatus
	if err := json.Unmarshal(body, &st); err != nil {
		return nil, err
	}
	return &st, nil
}

func (t *Transport) markFailed(rep *replica) {
	rep.healthy.Store(false)
	rep.cooldownEntries.Add(1)
	until := time.Now().Add(t.cfg.Cooldown).UnixNano()
	for old := rep.blockedUntil.Load(); old < until; old = rep.blockedUntil.Load() {
		if rep.blockedUntil.CompareAndSwap(old, until) {
			break
		}
	}
}

func (t *Transport) canUse(rep *replica, now int64) bool {
	return rep.healthy.Load() && now >= rep.blockedUntil.Load()
}

func (t *Transport) pickReplica() *replica {
	commit := t.leaderCommit.Load()
	now := time.Now().UnixNano()
	start := int(t.rr.Add(1) % uint64(len(t.replicas)))
	var best *replica
	var bestLag uint64
	for i := 0; i < len(t.replicas); i++ {
		rep := t.replicas[(start+i)%len(t.replicas)]
		if !t.canUse(rep, now) {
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
		if lag > t.cfg.LagThreshold {
			continue
		}
		if best == nil || lag < bestLag {
			best = rep
			bestLag = lag
		}
	}
	return best
}

func (t *Transport) lagOf(rep *replica) uint64 {
	commit := t.leaderCommit.Load()
	applied := rep.appliedIndex.Load()
	if applied == 0 || commit <= applied {
		return 0
	}
	return commit - applied
}

// Stats returns an atomic point-in-time snapshot.
func (t *Transport) Stats() Stats {
	s := Stats{
		Leader:                t.leaderURL,
		LeaderCommit:          t.leaderCommit.Load(),
		LeaderLastPollNS:      t.leaderLastPollNS.Load(),
		LeaderPollErrors:      t.leaderPollErrors.Load(),
		ReplicaTimeoutMS:      t.cfg.ReplicaTimeout.Milliseconds(),
		Total:                 t.totalRequests.Load(),
		LeaderHits:            t.leaderHits.Load(),
		ReplicaHits:           t.replicaHits.Load(),
		Fallbacks:             t.fallbacks.Load(),
		Errors:                t.errorsCount.Load(),
		ClientErrors:          t.clientErrors.Load(),
		ClientCancels:         t.clientCancels.Load(),
		ReplicaTimeouts:       t.timeouts.Load(),
		SuccessfulFallbacks:   t.successfulFallbacks.Load(),
		ReplicaStatusErrors:   t.statusErrors.Load(),
		ReplicaSemanticErrors: t.semanticErrors.Load(),
		Replicas:              make([]ReplicaStats, 0, len(t.replicas)),
	}
	for _, rep := range t.replicas {
		s.Replicas = append(s.Replicas, ReplicaStats{
			Addr:            rep.addr,
			Healthy:         rep.healthy.Load(),
			AppliedIndex:    rep.appliedIndex.Load(),
			Lag:             t.lagOf(rep),
			Attempts:        rep.attempts.Load(),
			Hits:            rep.hits.Load(),
			Errors:          rep.errors.Load(),
			Successes:       rep.successes.Load(),
			InFlight:        rep.inFlight.Load(),
			BlockedUntilNS:  rep.blockedUntil.Load(),
			CooldownEntries: rep.cooldownEntries.Load(),
		})
	}
	return s
}

// RoundTrip routes a request and implements http.RoundTripper. Only explicitly
// relaxed reads can reach replicas; every other request goes to the leader.
func (t *Transport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req == nil || req.URL == nil {
		return nil, errors.New("rqroute: nil request or URL")
	}
	t.totalRequests.Add(1)
	safe := isReplicaSafeRequest(req)
	var selected *replica
	if safe {
		selected = t.pickReplica()
	}
	if selected == nil {
		if safe {
			t.fallbacks.Add(1)
		}
		return t.roundTripLeader(req, nil, 0, false)
	}

	body, err := t.prepareReplayBody(req)
	if err != nil {
		t.errorsCount.Add(1)
		t.clientErrors.Add(1)
		return nil, err
	}
	selected.attempts.Add(1)
	selected.hits.Add(1)
	t.replicaHits.Add(1)

	selected.inFlight.Add(1)
	lease, err := t.roundTripReplica(req, selected, body)
	selected.inFlight.Add(-1)
	if err != nil {
		if req.Context().Err() != nil {
			t.clientErrors.Add(1)
			t.clientCancels.Add(1)
			return nil, req.Context().Err()
		}
		if errors.Is(err, ErrResponseTooLarge) || errors.Is(err, errLocalRequest) {
			t.errorsCount.Add(1)
			t.clientErrors.Add(1)
			return nil, err
		}
		t.recordReplicaFailure(selected, false, "", err)
		return t.roundTripLeader(req, body, 1, true)
	}

	retry, byStatus, reason := retryableReplicaResponse(lease.resp.StatusCode, lease.resp.Header, lease.buf.Bytes())
	if retry {
		t.recordReplicaFailure(selected, byStatus, reason, nil)
		_ = lease.Close()
		return t.roundTripLeader(req, body, 1, true)
	}
	if lease.resp.StatusCode >= 200 && lease.resp.StatusCode < 300 {
		selected.successes.Add(1)
	}
	return lease.resp, nil
}

func (t *Transport) recordReplicaFailure(rep *replica, byStatus bool, _ string, err error) {
	t.errorsCount.Add(1)
	t.fallbacks.Add(1)
	rep.errors.Add(1)
	t.markFailed(rep)
	if err != nil && isTimeoutError(err) {
		t.timeouts.Add(1)
	}
	if byStatus {
		t.statusErrors.Add(1)
	} else if err == nil {
		t.semanticErrors.Add(1)
	}
}

func (t *Transport) roundTripLeader(req *http.Request, body *replayBody, attempt int, fallback bool) (*http.Response, error) {
	t.leaderHits.Add(1)
	out, err := t.newAttemptRequest(req, t.leader, req.Context(), body, attempt)
	if err != nil {
		t.errorsCount.Add(1)
		t.clientErrors.Add(1)
		return nil, err
	}
	resp, err := t.base.RoundTrip(out)
	if err != nil {
		t.errorsCount.Add(1)
		t.clientErrors.Add(1)
		if req.Context().Err() != nil {
			t.clientCancels.Add(1)
		}
		return nil, err
	}
	if fallback && resp.StatusCode >= 200 && resp.StatusCode < 300 {
		t.successfulFallbacks.Add(1)
	}
	return resp, nil
}

// roundTripReplica buffers the complete response before returning it. This is
// what makes a deadline while reading the response body safely retryable: no
// bytes have yet been exposed to the caller when the fallback happens.
func (t *Transport) roundTripReplica(req *http.Request, rep *replica, body *replayBody) (*bufferedBody, error) {
	ctx := req.Context()
	cancel := func() {}
	if t.cfg.ReplicaTimeout > 0 {
		ctx, cancel = context.WithTimeout(ctx, t.cfg.ReplicaTimeout)
	}
	out, err := t.newAttemptRequest(req, rep.origin, ctx, body, 0)
	if err != nil {
		cancel()
		return nil, fmt.Errorf("%w: %v", errLocalRequest, err)
	}
	resp, err := t.base.RoundTrip(out)
	if err != nil {
		cancel()
		return nil, err
	}
	if resp.Body == nil {
		resp.Body = http.NoBody
	}
	buf := t.buffers.Get().(*bytes.Buffer)
	buf.Reset()
	_, readErr := buf.ReadFrom(io.LimitReader(resp.Body, t.maxResp+1))
	_ = resp.Body.Close()
	cancel()
	if readErr != nil {
		t.releaseBuffer(buf)
		return nil, readErr
	}
	if int64(buf.Len()) > t.maxResp {
		t.releaseBuffer(buf)
		return nil, fmt.Errorf("%w: limit %d bytes", ErrResponseTooLarge, t.maxResp)
	}
	br := &bufferedBody{resp: resp, buf: buf, pool: &t.buffers}
	resp.Body = br
	return br, nil
}

type bufferedBody struct {
	resp *http.Response
	buf  *bytes.Buffer
	pool *sync.Pool
	once sync.Once
}

func (b *bufferedBody) Read(p []byte) (int, error) { return b.buf.Read(p) }

func (b *bufferedBody) Close() error {
	b.once.Do(func() { releasePooledBuffer(b.pool, b.buf) })
	return nil
}

func (t *Transport) releaseBuffer(buf *bytes.Buffer) {
	releasePooledBuffer(&t.buffers, buf)
}

func releasePooledBuffer(pool *sync.Pool, buf *bytes.Buffer) {
	if buf == nil {
		return
	}
	if buf.Cap() <= maxRetainedBuffer {
		buf.Reset()
		pool.Put(buf)
	}
}

type replayBody struct {
	original io.ReadCloser
	getBody  func() (io.ReadCloser, error)
	buffered bool
	data     []byte
}

func (b *replayBody) next(attempt int) (io.ReadCloser, error) {
	if b.buffered {
		return io.NopCloser(bytes.NewReader(b.data)), nil
	}
	if attempt == 0 {
		return b.original, nil
	}
	if b.getBody == nil {
		return nil, errors.New("request body cannot be replayed")
	}
	return b.getBody()
}

func (t *Transport) prepareReplayBody(req *http.Request) (*replayBody, error) {
	if req.Body == nil || req.Body == http.NoBody {
		return nil, nil
	}
	if req.GetBody != nil {
		return &replayBody{original: req.Body, getBody: req.GetBody}, nil
	}
	data, err := io.ReadAll(io.LimitReader(req.Body, t.maxReq+1))
	closeErr := req.Body.Close()
	if err != nil {
		return nil, fmt.Errorf("rqroute: buffer request body: %w", err)
	}
	if closeErr != nil {
		return nil, fmt.Errorf("rqroute: close request body after buffering: %w", closeErr)
	}
	if int64(len(data)) > t.maxReq {
		return nil, fmt.Errorf("%w: limit %d bytes", ErrRequestBodyTooLarge, t.maxReq)
	}
	return &replayBody{buffered: true, data: data}, nil
}

func (t *Transport) newAttemptRequest(req *http.Request, target *url.URL, ctx context.Context, body *replayBody, attempt int) (*http.Request, error) {
	out := req.Clone(ctx)
	u := *req.URL
	u.Scheme = target.Scheme
	u.Host = target.Host
	out.URL = &u
	out.Host = ""
	out.RequestURI = ""
	if body != nil {
		rc, err := body.next(attempt)
		if err != nil {
			return nil, err
		}
		out.Body = rc
	}
	return out, nil
}

// Compile-time checks for the public transport and response-body contracts.
var (
	_ http.RoundTripper = (*Transport)(nil)
	_ io.ReadCloser     = (*bufferedBody)(nil)
)
