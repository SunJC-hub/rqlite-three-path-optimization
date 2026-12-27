package rqroute

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func newTestTransport(t *testing.T, leader string, replicas []string, mutate func(*Config)) *Transport {
	t.Helper()
	cfg := Config{
		Leader:         leader,
		Replicas:       replicas,
		LagThreshold:   10,
		PollInterval:   time.Hour,
		PollTimeout:    200 * time.Millisecond,
		Cooldown:       80 * time.Millisecond,
		ReplicaTimeout: 0,
	}
	if mutate != nil {
		mutate(&cfg)
	}
	tr, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = tr.Close() })
	return tr
}

func markReady(tr *Transport, commit uint64, applied ...uint64) {
	tr.leaderCommit.Store(commit)
	for i, value := range applied {
		tr.replicas[i].appliedIndex.Store(value)
		tr.replicas[i].healthy.Store(true)
	}
}

func roundTripBody(t *testing.T, tr *Transport, method, target string, body io.Reader) (int, string, error) {
	t.Helper()
	req, err := http.NewRequest(method, "http://rqroute.local"+target, body)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	resp, err := tr.RoundTrip(req)
	if err != nil {
		return 0, "", err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	return resp.StatusCode, string(b), nil
}

func plainServer(t *testing.T, name string) *httptest.Server {
	t.Helper()
	// Some tests use this server for both /status and queries. The poller is
	// configured with a one-hour interval, so only /status JSON is relevant when
	// PollNow is called explicitly.
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/status" {
			_, _ = io.WriteString(w, `{"store":{"raft":{"applied_index":100,"commit_index":100}}}`)
			return
		}
		_, _ = io.WriteString(w, name)
	}))
	t.Cleanup(s.Close)
	return s
}

func TestRoutingPolicyAndLeastLag(t *testing.T) {
	leader := plainServer(t, "leader")
	repA := plainServer(t, "a")
	repB := plainServer(t, "b")
	tr := newTestTransport(t, leader.URL, []string{repA.URL, repB.URL}, nil)
	markReady(tr, 100, 98, 99)

	status, body, err := roundTripBody(t, tr, http.MethodGet, "/db/query?level=none", nil)
	if err != nil || status != 200 || body != "b" {
		t.Fatalf("least-lag replica: status=%d body=%q err=%v", status, body, err)
	}
	tr.replicas[0].appliedIndex.Store(100)
	tr.replicas[1].appliedIndex.Store(95)
	_, body, err = roundTripBody(t, tr, http.MethodGet, "/db/query?level=auto", nil)
	if err != nil || body != "a" {
		t.Fatalf("changed least-lag replica: body=%q err=%v", body, err)
	}

	for _, tc := range []struct{ method, target string }{{"GET", "/db/query?level=weak"}, {"GET", "/db/query?level=strong"}, {"GET", "/db/query?level=linearizable"}, {"GET", "/db/query"}, {"POST", "/db/execute?level=none"}, {"GET", "/db/execute?level=none"}, {"PUT", "/db/query?level=none"}} {
		_, body, err = roundTripBody(t, tr, tc.method, tc.target, nil)
		if err != nil || body != "leader" {
			t.Fatalf("unsafe %s %s reached %q (err=%v)", tc.method, tc.target, body, err)
		}
	}
	s := tr.Stats()
	if s.ReplicaHits != 2 || s.LeaderHits != 7 || s.Fallbacks != 0 || s.Total != 9 {
		t.Fatalf("unexpected routing stats: %+v", s)
	}
}

func TestReplicaSafeQueryParser(t *testing.T) {
	for raw, want := range map[string]bool{
		"":                            false,
		"q=select+1":                  false,
		"q=x&level=none":              true,
		"level=auto&q=x":              true,
		"level=NONE":                  true,
		"level=n%6Fne":                true,
		"%6cevel=auto":                true,
		"level=none&level=weak":       true,
		"level=weak&level=none":       false,
		"level=none%20":               false,
		"level=none;q=x":              false,
	} {
		if got := isReplicaSafeQuery(raw); got != want {
			t.Errorf("isReplicaSafeQuery(%q)=%v want %v", raw, got, want)
		}
	}
}

func TestNoEligibleReplicaFallsBackToLeader(t *testing.T) {
	leader := plainServer(t, "leader")
	rep := plainServer(t, "replica")
	tr := newTestTransport(t, leader.URL, []string{rep.URL}, nil)
	markReady(tr, 100, 80)
	_, body, err := roundTripBody(t, tr, "GET", "/db/query?level=none", nil)
	if err != nil || body != "leader" {
		t.Fatalf("lag-ineligible read: body=%q err=%v", body, err)
	}
	s := tr.Stats()
	if s.ReplicaHits != 0 || s.LeaderHits != 1 || s.Fallbacks != 1 || s.Errors != 0 {
		t.Fatalf("unexpected stats: %+v", s)
	}
	_, body, err = roundTripBody(t, tr, "POST", "/db/execute?level=none", nil)
	if err != nil || body != "leader" {
		t.Fatalf("unsafe lag-ineligible write: body=%q err=%v", body, err)
	}
	s = tr.Stats()
	if s.Fallbacks != 1 || s.LeaderHits != 2 {
		t.Fatalf("unsafe request should not count as fallback: %+v", s)
	}
}

func TestCooldownBlocksHealthyProbeUntilDeadline(t *testing.T) {
	leader := plainServer(t, "leader")
	rep := plainServer(t, "replica")
	tr := newTestTransport(t, leader.URL, []string{rep.URL}, nil)
	markReady(tr, 100, 100)
	state := tr.replicas[0]
	tr.markFailed(state)
	state.healthy.Store(true) // a successful status probe does not bypass cooldown
	_, body, err := roundTripBody(t, tr, "GET", "/db/query?level=none", nil)
	if err != nil || body != "leader" {
		t.Fatalf("request bypassed cooldown: body=%q err=%v", body, err)
	}
	time.Sleep(100 * time.Millisecond)
	_, body, err = roundTripBody(t, tr, "GET", "/db/query?level=none", nil)
	if err != nil || body != "replica" {
		t.Fatalf("request did not recover after cooldown: body=%q err=%v", body, err)
	}
	s := tr.Stats()
	if s.Fallbacks != 1 || s.ReplicaHits != 1 || s.Errors != 0 || s.ClientErrors != 0 || s.Replicas[0].CooldownEntries != 1 {
		t.Fatalf("unexpected cooldown stats: %+v", s)
	}
}

func TestReplicaBodyTimeoutFallsBackBeforePartialResponse(t *testing.T) {
	leader := plainServer(t, "leader")
	rep := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "partial")
		w.(http.Flusher).Flush()
		select {
		case <-r.Context().Done():
			return
		case <-time.After(2 * time.Second):
			_, _ = io.WriteString(w, "tail")
		}
	}))
	t.Cleanup(rep.Close)
	tr := newTestTransport(t, leader.URL, []string{rep.URL}, func(c *Config) { c.ReplicaTimeout = 30 * time.Millisecond })
	markReady(tr, 100, 100)
	start := time.Now()
	status, body, err := roundTripBody(t, tr, "GET", "/db/query?level=none", nil)
	elapsed := time.Since(start)
	if err != nil || status != 200 || body != "leader" {
		t.Fatalf("partial replica response: status=%d body=%q err=%v", status, body, err)
	}
	if elapsed < 20*time.Millisecond || elapsed > 500*time.Millisecond {
		t.Fatalf("fallback time %v does not look like the 30ms replica deadline", elapsed)
	}
	s := tr.Stats()
	if s.ReplicaTimeouts != 1 || s.Errors != 1 || s.Fallbacks != 1 || s.SuccessfulFallbacks != 1 || s.ClientErrors != 0 {
		t.Fatalf("unexpected timeout stats: %+v", s)
	}
	rs := s.Replicas[0]
	if rs.Healthy || rs.Errors != 1 || rs.Successes != 0 || rs.InFlight != 0 || rs.Attempts != 1 || rs.CooldownEntries != 1 {
		t.Fatalf("unexpected replica stats: %+v", rs)
	}
}

func TestSemanticFailuresFallBack(t *testing.T) {
	for name, response := range map[string]string{
		"stale_read":      `{"results":{},"error":"stale read"}`,
		"error_v2_object": `{"results":[],"error_v2":{"message":"leadership lost"}}`,
	} {
		t.Run(name, func(t *testing.T) {
			leader := plainServer(t, "leader")
			rep := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, response)
			}))
			t.Cleanup(rep.Close)
			tr := newTestTransport(t, leader.URL, []string{rep.URL}, nil)
			markReady(tr, 100, 100)
			status, body, err := roundTripBody(t, tr, "GET", "/db/query?level=none&freshness=1s", nil)
			if err != nil || status != 200 || body != "leader" {
				t.Fatalf("semantic response was not replaced by successful fallback: status=%d body=%q err=%v", status, body, err)
			}
			s := tr.Stats()
			if s.ReplicaSemanticErrors != 1 || s.ReplicaStatusErrors != 0 || s.ReplicaTimeouts != 0 || s.Errors != 1 || s.SuccessfulFallbacks != 1 || s.ClientErrors != 0 {
				t.Fatalf("unexpected semantic stats: %+v", s)
			}
			if s.Replicas[0].Healthy || s.Replicas[0].Successes != 0 || s.Replicas[0].Errors != 1 {
				t.Fatalf("unexpected replica stats: %+v", s.Replicas[0])
			}
		})
	}
}

func TestRetryableGatewayStatusesFallBack(t *testing.T) {
	for _, code := range []int{http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout} {
		t.Run(http.StatusText(code), func(t *testing.T) {
			leader := plainServer(t, "leader")
			rep := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				http.Error(w, "temporarily unavailable", code)
			}))
			t.Cleanup(rep.Close)
			tr := newTestTransport(t, leader.URL, []string{rep.URL}, nil)
			markReady(tr, 100, 100)
			_, body, err := roundTripBody(t, tr, "GET", "/db/query?level=none", nil)
			if err != nil || body != "leader" {
				t.Fatalf("HTTP %d fallback: body=%q err=%v", code, body, err)
			}
			s := tr.Stats()
			if s.ReplicaStatusErrors != 1 || s.ReplicaSemanticErrors != 0 || s.Fallbacks != 1 || s.SuccessfulFallbacks != 1 || s.ReplicaTimeouts != 0 {
				t.Fatalf("unexpected status stats: %+v", s)
			}
		})
	}
}

func TestSQLAndNonRetryableResponsesPassThrough(t *testing.T) {
	cases := []struct {
		name, contentType string
		status            int
		body              string
		wantSuccess       bool
	}{
		{"sql_error", "application/json", 200, `{"results":[{"error":"no such table: missing"}]}`, true},
		{"bad_request", "application/json", 400, `{"error":"not ready or bad syntax"}`, false},
		{"not_found", "text/plain", 404, `missing`, false},
		{"internal_error", "application/json", 500, `{"error":"leader not found"}`, false},
		{"non_json_200", "text/plain", 200, `text with "error" inside`, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			leader := plainServer(t, "leader")
			rep := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tc.contentType != "" {
					w.Header().Set("Content-Type", tc.contentType)
				}
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.body)
			}))
			t.Cleanup(rep.Close)
			tr := newTestTransport(t, leader.URL, []string{rep.URL}, nil)
			markReady(tr, 100, 100)
			status, body, err := roundTripBody(t, tr, "GET", "/db/query?level=none", nil)
			if err != nil || status != tc.status || body != tc.body {
				t.Fatalf("response changed: status=%d body=%q err=%v", status, body, err)
			}
			s := tr.Stats()
			if s.Fallbacks != 0 || s.Errors != 0 || s.ReplicaSemanticErrors != 0 || s.ReplicaStatusErrors != 0 {
				t.Fatalf("response was retried or classified as replica failure: %+v", s)
			}
			if !s.Replicas[0].Healthy {
				t.Fatalf("replica was penalized: %+v", s.Replicas[0])
			}
			wantSuccesses := int64(0)
			if tc.wantSuccess {
				wantSuccesses = 1
			}
			if s.Replicas[0].Successes != wantSuccesses {
				t.Fatalf("successes=%d want %d", s.Replicas[0].Successes, wantSuccesses)
			}
		})
	}
}

type trackingBody struct {
	*strings.Reader
	closed atomic.Bool
}

func (b *trackingBody) Close() error {
	b.closed.Store(true)
	return nil
}

func TestClientCancellationDoesNotPoisonReplica(t *testing.T) {
	for _, tc := range []struct {
		name    string
		useCtx  func() (context.Context, context.CancelFunc)
		wantErr error
	}{
		{"cancel", func() (context.Context, context.CancelFunc) {
			ctx, cancel := context.WithCancel(context.Background())
			go func() {
				time.Sleep(35 * time.Millisecond)
				cancel()
			}()
			return ctx, func() {}
		}, context.Canceled},
		{"client_deadline", func() (context.Context, context.CancelFunc) {
			return context.WithTimeout(context.Background(), 35*time.Millisecond)
		}, context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			entered := make(chan struct{})
			rep := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				close(entered)
				<-r.Context().Done()
			}))
			t.Cleanup(rep.Close)
			leaderCalls := atomic.Int64{}
			leader := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				leaderCalls.Add(1)
				_, _ = io.WriteString(w, "leader")
			}))
			t.Cleanup(leader.Close)
			tr := newTestTransport(t, leader.URL, []string{rep.URL}, nil)
			markReady(tr, 100, 100)
			ctx, cancel := tc.useCtx()
			defer cancel()
			req, _ := http.NewRequestWithContext(ctx, "GET", "http://rqroute.local/db/query?level=none", nil)
			resp, err := tr.RoundTrip(req)
			if resp != nil || !errors.Is(err, tc.wantErr) {
				t.Fatalf("RoundTrip resp=%v err=%v, want %v", resp, err, tc.wantErr)
			}
			select {
			case <-entered:
			default:
				t.Fatal("replica was never called")
			}
			s := tr.Stats()
			if s.ClientCancels != 1 || s.ClientErrors != 1 || s.Errors != 0 || s.Fallbacks != 0 || s.LeaderHits != 0 {
				t.Fatalf("unexpected cancellation stats: %+v", s)
			}
			rs := s.Replicas[0]
			if !rs.Healthy || rs.CooldownEntries != 0 || rs.Errors != 0 || rs.InFlight != 0 || leaderCalls.Load() != 0 {
				t.Fatalf("client cancellation poisoned replica or retried: rs=%+v leaderCalls=%d", rs, leaderCalls.Load())
			}
		})
	}
}

func TestPostBodyReplayedAfterSemanticFailure(t *testing.T) {
	const target = "/db/query?level=none&q=SELECT%201"
	const payload = `{"query":"select 1","n":2}`
	const want = "POST|/db/query?level=none&q=SELECT%201|abc|" + payload
	for _, replayable := range []bool{true, false} {
		name := "non_replayable_buffered_once"
		if replayable {
			name = "get_body_replay"
		}
		t.Run(name, func(t *testing.T) {
			repBodies := make(chan string, 1)
			rep := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				b, _ := io.ReadAll(r.Body)
				repBodies <- string(b)
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, `{"results":{},"error":"stale read"}`)
			}))
			t.Cleanup(rep.Close)
			leader := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				b, _ := io.ReadAll(r.Body)
				_, _ = io.WriteString(w, strings.Join([]string{r.Method, r.URL.RequestURI(), r.Header.Get("X-Test"), string(b)}, "|"))
			}))
			t.Cleanup(leader.Close)
			tr := newTestTransport(t, leader.URL, []string{rep.URL}, nil)
			markReady(tr, 100, 100)
			var body io.Reader
			var tracker *trackingBody
			if replayable {
				body = bytes.NewBufferString(payload)
			} else {
				tracker = &trackingBody{Reader: strings.NewReader(payload)}
				body = tracker
			}
			req, _ := http.NewRequest("POST", "http://rqroute.local"+target, body)
			req.Header.Set("X-Test", "abc")
			resp, err := tr.RoundTrip(req)
			if err != nil {
				t.Fatalf("RoundTrip: %v", err)
			}
			got, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if string(got) != want {
				t.Fatalf("leader got %q, want %q", got, want)
			}
			if gotRep := <-repBodies; gotRep != payload {
				t.Fatalf("replica got body %q", gotRep)
			}
			if !replayable && (tracker == nil || !tracker.closed.Load()) {
				t.Fatal("non-replayable original request body was not closed")
			}
			s := tr.Stats()
			if s.ReplicaSemanticErrors != 1 || s.Fallbacks != 1 || s.SuccessfulFallbacks != 1 || s.ClientErrors != 0 {
				t.Fatalf("unexpected replay stats: %+v", s)
			}
		})
	}
}

func TestResponseLimitDoesNotRetryOrPenalize(t *testing.T) {
	var small atomic.Bool
	leaderCalls := atomic.Int64{}
	leader := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		leaderCalls.Add(1)
		_, _ = io.WriteString(w, "leader")
	}))
	t.Cleanup(leader.Close)
	rep := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if small.Load() {
			_, _ = io.WriteString(w, "ok")
			return
		}
		_, _ = io.WriteString(w, strings.Repeat("x", 33))
	}))
	t.Cleanup(rep.Close)
	tr := newTestTransport(t, leader.URL, []string{rep.URL}, func(c *Config) { c.MaxResponseBytes = 32 })
	markReady(tr, 100, 100)
	_, _, err := roundTripBody(t, tr, "GET", "/db/query?level=none", nil)
	if !errors.Is(err, ErrResponseTooLarge) {
		t.Fatalf("oversized response error=%v, want ErrResponseTooLarge", err)
	}
	s := tr.Stats()
	if s.Errors != 1 || s.ClientErrors != 1 || s.Fallbacks != 0 || s.Replicas[0].Healthy == false || s.Replicas[0].Errors != 0 || s.Replicas[0].InFlight != 0 || leaderCalls.Load() != 0 {
		t.Fatalf("oversized response was retried or poisoned replica: stats=%+v leaderCalls=%d", s, leaderCalls.Load())
	}
	small.Store(true)
	_, body, err := roundTripBody(t, tr, "GET", "/db/query?level=none", nil)
	if err != nil || body != "ok" {
		t.Fatalf("transport did not recover after local size error: body=%q err=%v", body, err)
	}
	if s := tr.Stats(); s.Replicas[0].Successes != 1 || s.ReplicaHits != 2 {
		t.Fatalf("unexpected post-error stats: %+v", s)
	}
}

func TestNonReplayableRequestLimitIsLocal(t *testing.T) {
	leader := plainServer(t, "leader")
	repCalls := atomic.Int64{}
	rep := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		repCalls.Add(1)
		_, _ = io.WriteString(w, "replica")
	}))
	t.Cleanup(rep.Close)
	tr := newTestTransport(t, leader.URL, []string{rep.URL}, func(c *Config) { c.MaxRequestBytes = 8 })
	markReady(tr, 100, 100)
	tracker := &trackingBody{Reader: strings.NewReader("123456789")}
	req, _ := http.NewRequest("POST", "http://rqroute.local/db/query?level=none", tracker)
	resp, err := tr.RoundTrip(req)
	if resp != nil || !errors.Is(err, ErrRequestBodyTooLarge) {
		t.Fatalf("RoundTrip resp=%v err=%v, want ErrRequestBodyTooLarge", resp, err)
	}
	if !tracker.closed.Load() || repCalls.Load() != 0 {
		t.Fatalf("closed=%v replicaCalls=%d", tracker.closed.Load(), repCalls.Load())
	}
	s := tr.Stats()
	if s.Errors != 1 || s.ClientErrors != 1 || s.ReplicaHits != 0 || s.Fallbacks != 0 || !s.Replicas[0].Healthy {
		t.Fatalf("unexpected local request-limit stats: %+v", s)
	}
}
