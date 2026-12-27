package rqroute

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// BenchmarkHealthyRoundTrip measures the complete RoundTripper path against
// real loopback HTTP servers. The raw variant is the unavoidable network and
// serialization floor; the difference shows allocations and policy overhead.
func BenchmarkHealthyRoundTrip(b *testing.B) {
	payload := []byte(`{"results":[{"columns":["amount"],"types":["real"],"values":[[42.5]]}]}`)
	leader := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(payload)
	}))
	defer leader.Close()
	replica := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(payload)
	}))
	defer replica.Close()

	tr, err := New(Config{Leader: leader.URL, Replicas: []string{replica.URL}, LagThreshold: 10, PollInterval: time.Hour, PollTimeout: time.Second, Cooldown: time.Second, ReplicaTimeout: 250 * time.Millisecond})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = tr.Close() })
	markReady(tr, 100, 100)

	b.Run("raw_replica", func(b *testing.B) {
		client := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 256}}
		defer client.CloseIdleConnections()
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			req, _ := http.NewRequest("GET", replica.URL+"/db/query?level=none", nil)
			resp, err := client.Do(req)
			if err != nil {
				b.Fatal(err)
			}
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
		}
	})
	b.Run("rqroute_replica", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			req, _ := http.NewRequest("GET", "http://rqroute.local/db/query?level=none", nil)
			resp, err := tr.RoundTrip(req)
			if err != nil {
				b.Fatal(err)
			}
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
		}
	})
}
