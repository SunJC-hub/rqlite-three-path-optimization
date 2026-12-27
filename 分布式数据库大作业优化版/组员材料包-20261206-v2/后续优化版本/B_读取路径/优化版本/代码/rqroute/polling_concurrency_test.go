package rqroute

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func statusServer(t *testing.T, name string, healthy *atomic.Bool, applied *atomic.Uint64) *httptest.Server {
	t.Helper()
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/status" {
			if healthy != nil && !healthy.Load() {
				http.Error(w, "not healthy", http.StatusServiceUnavailable)
				return
			}
			var n uint64
			if applied != nil {
				n = applied.Load()
			}
			_, _ = fmt.Fprintf(w, `{"store":{"raft":{"state":"Follower","applied_index":%d,"commit_index":%d}}}`, n, n)
			return
		}
		_, _ = io.WriteString(w, name)
	}))
	t.Cleanup(s.Close)
	return s
}

func TestPollingUpdatesHealthLagAndRecovery(t *testing.T) {
	var leaderCommit atomic.Uint64
	leaderCommit.Store(500)
	leader := statusServer(t, "leader", nil, &leaderCommit)
	var h1, h2 atomic.Bool
	var a1, a2 atomic.Uint64
	h1.Store(true)
	h2.Store(true)
	a1.Store(490)
	a2.Store(499)
	rep1 := statusServer(t, "one", &h1, &a1)
	rep2 := statusServer(t, "two", &h2, &a2)
	tr := newTestTransport(t, leader.URL, []string{rep1.URL, rep2.URL}, func(c *Config) { c.Cooldown = 40 * time.Millisecond })
	tr.PollNow(context.Background())
	s := tr.Stats()
	if s.LeaderCommit != 500 || s.LeaderLastPollNS == 0 || s.LeaderPollErrors != 0 {
		t.Fatalf("leader state not polled: %+v", s)
	}
	if len(s.Replicas) != 2 || !s.Replicas[0].Healthy || !s.Replicas[1].Healthy || s.Replicas[0].AppliedIndex != 490 || s.Replicas[1].AppliedIndex != 499 {
		t.Fatalf("replica state not polled: %+v", s.Replicas)
	}
	if s.Replicas[0].Lag != 10 || s.Replicas[1].Lag != 1 || tr.pickReplica() != tr.replicas[1] {
		t.Fatalf("wrong lag or selected replica: %+v", s.Replicas)
	}
	_, body, err := roundTripBody(t, tr, "GET", "/db/query?level=none", nil)
	if err != nil || body != "two" {
		t.Fatalf("polled least-lag replica not used: body=%q err=%v", body, err)
	}

	// A failed status probe marks the replica unhealthy and starts cooldown.
	h2.Store(false)
	tr.PollNow(context.Background())
	s = tr.Stats()
	if s.Replicas[1].Healthy || s.Replicas[1].CooldownEntries != 1 || s.Replicas[1].BlockedUntilNS == 0 {
		t.Fatalf("failed probe did not trigger cooldown: %+v", s.Replicas[1])
	}
	_, body, err = roundTripBody(t, tr, "GET", "/db/query?level=none", nil)
	if err != nil || body != "one" {
		t.Fatalf("unhealthy replica was not avoided: body=%q err=%v", body, err)
	}

	// A successful probe during cooldown records health and applied index, but
	// cannot bypass blockedUntil. Once it expires, the caught-up replica returns.
	h2.Store(true)
	time.Sleep(60 * time.Millisecond)
	a2.Store(500)
	tr.PollNow(context.Background())
	s = tr.Stats()
	if !s.Replicas[1].Healthy || s.Replicas[1].AppliedIndex != 500 || s.Replicas[1].Lag != 0 {
		t.Fatalf("replica did not recover after probe: %+v", s.Replicas[1])
	}
	_, body, err = roundTripBody(t, tr, "GET", "/db/query?level=none", nil)
	if err != nil || body != "two" {
		t.Fatalf("caught-up replica did not return after cooldown: body=%q err=%v", body, err)
	}
}

func TestConcurrentHTTPClientRequests(t *testing.T) {
	leader := plainServer(t, "leader")
	rep := plainServer(t, "replica")
	tr := newTestTransport(t, leader.URL, []string{rep.URL}, nil)
	markReady(tr, 100, 100)
	client := &http.Client{Transport: tr, Timeout: 3 * time.Second}

	const workers = 12
	const perWorker = 50
	errCh := make(chan error, workers)
	var wg sync.WaitGroup
	for g := 0; g < workers; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				path := "/db/query?level=none"
				want := "replica"
				if (g*perWorker+i)%5 == 0 {
					path = "/db/query?level=strong"
					want = "leader"
				}
				resp, err := client.Get("http://rqroute.local" + path)
				if err != nil {
					errCh <- err
					return
				}
				b, err := io.ReadAll(resp.Body)
				_ = resp.Body.Close()
				if err != nil {
					errCh <- err
					return
				}
				if resp.StatusCode != 200 || string(b) != want {
					errCh <- fmt.Errorf("status=%d body=%q want=%q", resp.StatusCode, b, want)
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
	s := tr.Stats()
	if s.Total != workers*perWorker || s.ReplicaHits != workers*perWorker*4/5 || s.LeaderHits != workers*perWorker/5 || s.ClientErrors != 0 || s.Errors != 0 {
		t.Fatalf("unexpected concurrent stats: %+v", s)
	}
	if s.Replicas[0].InFlight != 0 || s.Replicas[0].Successes != workers*perWorker*4/5 {
		t.Fatalf("unexpected concurrent replica stats: %+v", s.Replicas[0])
	}
}

func TestNewRejectsInvalidConfig(t *testing.T) {
	valid := Config{Leader: "127.0.0.1:4001", Replicas: []string{"127.0.0.1:4007"}, PollInterval: time.Second, PollTimeout: time.Second}
	cases := []struct {
		name string
		edit func(*Config)
	}{
		{"missing_leader", func(c *Config) { c.Leader = "" }},
		{"missing_replicas", func(c *Config) { c.Replicas = nil }},
		{"bad_interval", func(c *Config) { c.PollInterval = 0 }},
		{"bad_poll_timeout", func(c *Config) { c.PollTimeout = -time.Second }},
		{"negative_cooldown", func(c *Config) { c.Cooldown = -time.Second }},
		{"negative_replica_timeout", func(c *Config) { c.ReplicaTimeout = -time.Second }},
		{"negative_limit", func(c *Config) { c.MaxResponseBytes = -1 }},
		{"bad_origin_path", func(c *Config) { c.Replicas = []string{"http://127.0.0.1:4007/path"} }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := valid
			cfg.Replicas = append([]string(nil), valid.Replicas...)
			tc.edit(&cfg)
			if tr, err := New(cfg); err == nil {
				_ = tr.Close()
				t.Fatal("New accepted invalid config")
			}
		})
	}
}

func BenchmarkPickReplica(b *testing.B) {
	tr := &Transport{cfg: Config{LagThreshold: 100}}
	tr.leaderCommit.Store(100)
	for i := 0; i < 2; i++ {
		r := &replica{}
		r.healthy.Store(true)
		r.appliedIndex.Store(uint64(100 - i))
		tr.replicas = append(tr.replicas, r)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = tr.pickReplica()
	}
}
