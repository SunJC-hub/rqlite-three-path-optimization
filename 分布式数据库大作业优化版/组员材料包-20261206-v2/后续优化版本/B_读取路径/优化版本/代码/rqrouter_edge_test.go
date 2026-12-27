package main

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// TestSemanticStaleReadFallsBack covers the failure mode that is invisible to a
// transport-only retry policy: rqlite answers HTTP 200 with a top-level error
// when a replica rejects a none-read (e.g. "stale read" under freshness or a
// freshness_strict check).
func TestSemanticStaleReadFallsBack(t *testing.T) {
	rt, rep, closeFn := fixture(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"results":{},"error":"stale read"}`)
	})
	defer closeFn()
	w := httptest.NewRecorder()
	rt.handleProxy(w, httptest.NewRequest("GET", "/db/query?level=none&freshness=1s", nil))
	if w.Body.String() != "leader" || w.Header().Get("X-Rqrouter-Target") != rt.leaderAddr {
		t.Fatalf("stale-read response was not retried on leader: status=%d body=%q target=%q", w.Code, w.Body.String(), w.Header().Get("X-Rqrouter-Target"))
	}
	if rt.semanticErrors.Load() != 1 || rt.successfulFallbacks.Load() != 1 || rep.healthy.Load() {
		t.Fatalf("wrong counters/health: semantic=%d ok_fb=%d healthy=%v", rt.semanticErrors.Load(), rt.successfulFallbacks.Load(), rep.healthy.Load())
	}
}

func TestRetryable503FallsBack(t *testing.T) {
	rt, rep, closeFn := fixture(t, func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "leader not found", http.StatusServiceUnavailable)
	})
	defer closeFn()
	w := httptest.NewRecorder()
	rt.handleProxy(w, httptest.NewRequest("GET", "/db/query?level=none", nil))
	if w.Body.String() != "leader" || w.Header().Get("X-Rqrouter-Target") != rt.leaderAddr {
		t.Fatalf("HTTP 503 response was not retried on leader: status=%d body=%q target=%q", w.Code, strings.TrimSpace(w.Body.String()), w.Header().Get("X-Rqrouter-Target"))
	}
	if rt.statusErrors.Load() != 1 || rt.successfulFallbacks.Load() != 1 || rep.healthy.Load() {
		t.Fatalf("wrong counters/health: status=%d ok_fb=%d healthy=%v", rt.statusErrors.Load(), rt.successfulFallbacks.Load(), rep.healthy.Load())
	}
}

func TestClientCancelDoesNotPoisonReplica(t *testing.T) {
	entered := make(chan struct{})
	rt, rep, closeFn := fixture(t, func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		<-r.Context().Done()
	})
	defer closeFn()
	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequest("GET", "/db/query?level=none", nil).WithContext(ctx)
	w := httptest.NewRecorder()
	done := make(chan struct{})
	go func() {
		rt.handleProxy(w, req)
		close(done)
	}()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("replica was not called")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("handler did not return after client cancel")
	}
	if !rep.healthy.Load() || rep.cooldownEntries.Load() != 0 || rt.fallbacks.Load() != 0 || rt.errors.Load() != 0 || rt.leaderHits.Load() != 0 {
		t.Fatalf("client cancel penalized replica/triggered failover: healthy=%v cooldown=%d fallbacks=%d errors=%d leader_hits=%d",
			rep.healthy.Load(), rep.cooldownEntries.Load(), rt.fallbacks.Load(), rt.errors.Load(), rt.leaderHits.Load())
	}
	if w.Code != 499 || rt.clientCancels.Load() != 1 || rt.clientErrors.Load() != 1 {
		t.Fatalf("unexpected cancel result: code=%d cancels=%d client_errors=%d", w.Code, rt.clientCancels.Load(), rt.clientErrors.Load())
	}
}

func TestSQLErrorIsNotRetried(t *testing.T) {
	rt, rep, closeFn := fixture(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"results":[{"error":"no such table: missing"}]}`)
	})
	defer closeFn()
	w := httptest.NewRecorder()
	rt.handleProxy(w, httptest.NewRequest("GET", "/db/query?level=none", nil))
	if w.Body.String() != `{"results":[{"error":"no such table: missing"}]}` || rt.fallbacks.Load() != 0 || !rep.healthy.Load() {
		t.Fatalf("SQL error should be passed through without penalizing replica: body=%q fallbacks=%d healthy=%v", w.Body.String(), rt.fallbacks.Load(), rep.healthy.Load())
	}
}
