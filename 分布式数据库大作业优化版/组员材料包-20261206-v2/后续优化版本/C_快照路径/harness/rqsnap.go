//go:build rqsnap && !rqadapt && !rqrouter

// rqsnap is a load-aware snapshot scheduler for the rqlite course project.
// It polls leader status and the SQLite WAL size, then triggers snapshots in
// low-write-rate windows while enforcing hard bounds on log growth and WAL size.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"time"
)

type raftStatus struct {
	Store struct {
		Raft struct {
			State        string `json:"state"`
			AppliedIndex uint64 `json:"applied_index"`
			CommitIndex  uint64 `json:"commit_index"`
			LastLogIndex uint64 `json:"last_log_index"`
			LastSnapshot uint64 `json:"last_snapshot_index"`
		} `json:"raft"`
	} `json:"store"`
}

type event struct {
	Tms        int64  `json:"t_ms"`
	Reason     string `json:"reason"`
	Entries    uint64 `json:"entries_since_snapshot"`
	WalMB      int64  `json:"wal_mb"`
	Rate       uint64 `json:"entries_per_sec"`
	DurationMs int64  `json:"snapshot_duration_ms"`
	HTTPCode   int    `json:"http_code"`
}

type summary struct {
	Leader        string  `json:"leader"`
	DurationSec   float64 `json:"duration_sec"`
	Events        []event `json:"events"`
	SoftEntries   int     `json:"soft_entries"`
	HardEntries   int     `json:"hard_entries"`
	HardWalMB     int     `json:"hard_wal_mb"`
	LowRate       int     `json:"low_rate_entries_per_sec"`
	MinIntervalMs int64   `json:"min_interval_ms"`
	MaxIntervalMs int64   `json:"max_interval_ms"`
	FinalWalMB    int64   `json:"final_wal_mb"`
	FinalEntries  uint64  `json:"final_entries_since_snapshot"`
}

var (
	flagLeader      = flag.String("leader", "127.0.0.1:4001", "leader HTTP address")
	flagWalPath     = flag.String("wal-path", "/data/rqlite-course/node.1/db.sqlite-wal", "SQLite WAL path")
	flagSoftEntries = flag.Int("soft-entries", 1000, "soft log-entry threshold")
	flagHardEntries = flag.Int("hard-entries", 8000, "hard log-entry threshold (force)")
	flagHardWalMB   = flag.Int("hard-wal-mb", 64, "hard WAL size threshold in MB (force)")
	flagLowRate     = flag.Int("low-rate", 300, "write rate (entries/sec) considered low-load")
	flagMinInterval = flag.Duration("min-interval", 8*time.Second, "minimum interval between snapshots")
	flagMaxInterval = flag.Duration("max-interval", 45*time.Second, "maximum interval between snapshots")
	flagPoll        = flag.Duration("poll", time.Second, "status polling interval")
	flagTrailing    = flag.Int("trailing-logs", 1000, "snapshot trailing_logs parameter")
	flagDuration    = flag.Duration("duration", 0, "run duration (0 = forever)")
	flagSummaryPath = flag.String("summary", "", "summary JSON output path")
	flagDryRun      = flag.Bool("dry-run", false, "do not actually trigger snapshots")
	flagVerbose     = flag.Bool("debug-verbose", false, "log every poll tick (entries/rate/reason) for diagnosis")
	flagLegacyRate  = flag.Bool("legacy-rate", false, "use the old integer-second rate estimator (diagnostic only)")
)

func main() {
	flag.Parse()
	client := &http.Client{Timeout: 60 * time.Second}
	start := time.Now()
	lastTrigger := time.Now().Add(-*flagMinInterval)
	var events []event
	var lastLog uint64
	var lastPollTime time.Time
	// legacy 估计器（诊断用）的状态
	var lastLogT, lastTickTime uint64
	if !*flagDryRun && *flagDuration > 0 {
		// still terminate after duration
	}
	stopAt := time.Time{}
	if *flagDuration > 0 {
		stopAt = start.Add(*flagDuration)
	}
	ticker := time.NewTicker(*flagPoll)
	defer ticker.Stop()
	log.Printf("rqsnap started: leader=%s soft=%d hard=%d hard_wal=%dMB low_rate=%d min_interval=%s max_interval=%s",
		*flagLeader, *flagSoftEntries, *flagHardEntries, *flagHardWalMB, *flagLowRate, *flagMinInterval, *flagMaxInterval)
	for now := range ticker.C {
		if !stopAt.IsZero() && now.After(stopAt) {
			break
		}
		st, err := fetchStatus(client, *flagLeader)
		if err != nil {
			log.Printf("status error: %v", err)
			continue
		}
		raft := st.Store.Raft
		var entries uint64
		if raft.LastLogIndex > raft.LastSnapshot {
			entries = raft.LastLogIndex - raft.LastSnapshot
		}
		var rate uint64
		var deltaEntries uint64
		nowReal := time.Now()
		if *flagLegacyRate {
			// 旧实现：用 ticker 时间戳做整数秒除法估计速率（诊断对照用）。
			if lastTickTime > 0 && now.UnixNano() > int64(lastTickTime) {
				dt := (now.UnixNano() - int64(lastTickTime)) / int64(time.Second)
				if dt > 0 && raft.LastLogIndex >= lastLogT {
					deltaEntries = raft.LastLogIndex - lastLogT
					rate = deltaEntries / uint64(dt)
				}
			}
			lastLogT, lastTickTime = raft.LastLogIndex, uint64(now.UnixNano())
		} else {
			// Use real elapsed time between successful polls. The old code used the
			// ticker timestamp (integer second division), which yielded rate=0 when
			// the effective interval was slightly below 1s or when polls were delayed,
			// and therefore let the "low-load window" predicate fire during write
			// bursts. Integer second truncation also capped rates at 1 entry/s
			// granularity.
			if !lastPollTime.IsZero() {
				dtSec := nowReal.Sub(lastPollTime).Seconds()
				if dtSec > 0.05 && dtSec < 10 {
					if raft.LastLogIndex >= lastLog {
						deltaEntries = raft.LastLogIndex - lastLog
					}
					rate = uint64(float64(deltaEntries) / dtSec)
				}
			}
			lastLog = raft.LastLogIndex
			lastPollTime = nowReal
		}
		walMB := walSizeMB(*flagWalPath)

		reason := ""
		switch {
		case walMB >= int64(*flagHardWalMB):
			reason = "hard-wal"
		case entries >= uint64(*flagHardEntries):
			reason = "hard-entries"
		case entries >= uint64(*flagSoftEntries) && rate <= uint64(*flagLowRate):
			reason = "low-load-window"
		case entries >= uint64(*flagSoftEntries)/2 && now.Sub(lastTrigger) >= *flagMaxInterval:
			reason = "max-interval"
		}
		if *flagVerbose {
			log.Printf("tick t=%dms entries=%d last_log=%d delta=%d rate=%d/s wal=%dMB reason=%q min_interval_ok=%v",
				now.Sub(start).Milliseconds(), entries, raft.LastLogIndex, deltaEntries, rate, walMB, reason,
				now.Sub(lastTrigger) >= *flagMinInterval)
		}
		if reason == "" || now.Sub(lastTrigger) < *flagMinInterval {
			continue
		}
		t0 := time.Now()
		code := 0
		if !*flagDryRun {
			code = triggerSnapshot(client, *flagLeader, *flagTrailing)
		}
		dur := time.Since(t0).Milliseconds()
		ev := event{
			Tms: now.Sub(start).Milliseconds(), Reason: reason, Entries: entries,
			WalMB: walMB, Rate: rate, DurationMs: dur, HTTPCode: code,
		}
		events = append(events, ev)
		lastTrigger = time.Now()
		log.Printf("snapshot: reason=%s entries=%d wal=%dMB rate=%d/s duration=%dms http=%d",
			reason, entries, walMB, rate, dur, code)
	}
	s := summary{
		Leader: *flagLeader, DurationSec: time.Since(start).Seconds(),
		Events: events, SoftEntries: *flagSoftEntries, HardEntries: *flagHardEntries,
		HardWalMB: *flagHardWalMB, LowRate: *flagLowRate,
		MinIntervalMs: flagMinInterval.Milliseconds(), MaxIntervalMs: flagMaxInterval.Milliseconds(),
		FinalWalMB: walSizeMB(*flagWalPath),
	}
	if err := writeSummary(*flagSummaryPath, &s); err != nil {
		log.Printf("summary: %v", err)
	}
}

func fetchStatus(client *http.Client, leader string) (*raftStatus, error) {
	resp, err := client.Get("http://" + leader + "/status")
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

func triggerSnapshot(client *http.Client, leader string, trailing int) int {
	url := fmt.Sprintf("http://%s/snapshot?trailing_logs=%d", leader, trailing)
	req, err := http.NewRequest(http.MethodPost, url, nil)
	if err != nil {
		return 0
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode
}

func walSizeMB(path string) int64 {
	fi, err := os.Stat(path)
	if err != nil {
		return 0
	}
	return fi.Size() / 1024 / 1024
}

func writeSummary(path string, s *summary) error {
	if path == "" {
		return nil
	}
	b, err := json.MarshalIndent(s, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, b, 0o644)
}
