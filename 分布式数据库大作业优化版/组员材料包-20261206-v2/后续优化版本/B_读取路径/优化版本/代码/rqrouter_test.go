package main

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func fixture(t *testing.T, handler http.HandlerFunc) (*router, *replica, func()) {
	t.Helper()
	lead := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Origin", "leader")
		io.WriteString(w, "leader")
	}))
	rep := httptest.NewServer(handler)
	r := &replica{addr: rep.URL}
	r.healthy.Store(true)
	r.appliedIndex.Store(100)
	rt := &router{leaderAddr: lead.URL, replicas: []*replica{r}, lagThreshold: 10, cooldown: 80 * time.Millisecond, client: &http.Client{Timeout: time.Second}}
	rt.leaderCommit.Store(100)
	return rt, r, func() { rep.Close(); lead.Close() }
}
func TestCooldownAndSemantics(t *testing.T) {
	rt, rep, close := fixture(t, func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, "replica") })
	defer close()
	rt.markFailed(rep)
	rep.healthy.Store(true)
	if rt.pickReplica() != nil {
		t.Fatal("health poll bypassed cooldown")
	}
	time.Sleep(100 * time.Millisecond)
	if rt.pickReplica() != rep {
		t.Fatal("not recovered")
	}
	for _, path := range []string{"/db/query?level=weak", "/db/query?level=strong", "/db/query?level=linearizable", "/db/query", "/db/execute?level=none"} {
		w := httptest.NewRecorder()
		rt.handleProxy(w, httptest.NewRequest("GET", path, nil))
		if w.Body.String() != "leader" {
			t.Fatal(path, w.Body.String())
		}
	}
}
func TestBodyTimeoutRetriesBeforePartialResponse(t *testing.T) {
	old := *flagReplicaTimeout
	*flagReplicaTimeout = 30 * time.Millisecond
	defer func() { *flagReplicaTimeout = old }()
	rt, rep, close := fixture(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(200)
		io.WriteString(w, "partial")
		w.(http.Flusher).Flush()
		time.Sleep(120 * time.Millisecond)
		io.WriteString(w, "tail")
	})
	defer close()
	w := httptest.NewRecorder()
	rt.handleProxy(w, httptest.NewRequest("POST", "/db/query?level=none", strings.NewReader(`["SELECT 1"]`)))
	if w.Body.String() != "leader" || w.Header().Get("X-Rqrouter-Target") != rt.leaderAddr || rt.successfulFallbacks.Load() != 1 || rt.timeouts.Load() != 1 {
		t.Fatal(w.Body.String(), w.Header(), rt.successfulFallbacks.Load(), rt.timeouts.Load())
	}
	if rep.inFlight.Load() != 0 || rt.clientErrors.Load() != 0 {
		t.Fatal("bad counters")
	}
}
func TestBufferReuseAndHopHeaders(t *testing.T) {
	payload := strings.Repeat("abcdef", 12000)
	rt, _, close := fixture(t, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Connection", "X-Private")
		w.Header().Set("X-Private", "secret")
		io.WriteString(w, payload)
	})
	defer close()
	for i := 0; i < 3; i++ {
		w := httptest.NewRecorder()
		rt.handleProxy(w, httptest.NewRequest("GET", "/db/query?level=none", nil))
		if w.Body.String() != payload || w.Header().Get("X-Private") != "" {
			t.Fatal("corrupt body or hop header leaked")
		}
	}
}
func BenchmarkSelect(b *testing.B) {
	rt := &router{lagThreshold: 100}
	rt.leaderCommit.Store(100)
	for i := 0; i < 2; i++ {
		r := &replica{}
		r.healthy.Store(true)
		r.appliedIndex.Store(100)
		rt.replicas = append(rt.replicas, r)
	}
	b.Run("legacy", func(b *testing.B) {
		*flagFast = false
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			rt.pickReplica()
		}
	})
	b.Run("fast", func(b *testing.B) {
		*flagFast = true
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			rt.pickReplica()
		}
	})
}

var _ = bytes.MinRead
