// rqverify restores the newest snapshot from an rqlite snapshot store directory
// into a destination SQLite database file, using the production snapshot.Store
// and snapshot.Restore code paths. It is used by the W3/W4 correctness tests for
// the snapshot/restore path (member C).
//
// Build (inside the rqlite v10.8.1 module tree):
//   go build -o /root/rqlite-course/bin/rqverify ./cmd/rqverify
// Usage:
//   rqverify -store /data/rqlite-course/node.1/wsnapshots -dst /tmp/restored.db
package main

import (
	"flag"
	"fmt"
	"os"

	"github.com/rqlite/rqlite/v10/snapshot"
)

func main() {
	storeDir := flag.String("store", "", "rqlite snapshot store directory (wsnapshots)")
	dst := flag.String("dst", "", "destination SQLite database file")
	flag.Parse()
	if *storeDir == "" || *dst == "" {
		fmt.Fprintln(os.Stderr, "usage: rqverify -store <wsnapshots> -dst <restored.db>")
		os.Exit(2)
	}

	store, err := snapshot.NewStore(*storeDir)
	if err != nil {
		fmt.Fprintf(os.Stderr, "rqverify: open store: %v\n", err)
		os.Exit(1)
	}
	metas, err := store.ListAll()
	if err != nil {
		fmt.Fprintf(os.Stderr, "rqverify: list snapshots: %v\n", err)
		os.Exit(1)
	}
	if len(metas) == 0 {
		fmt.Fprintln(os.Stderr, "rqverify: no snapshots in store")
		os.Exit(1)
	}
	meta := metas[0]
	_, rc, err := store.Open(meta.ID)
	if err != nil {
		fmt.Fprintf(os.Stderr, "rqverify: open snapshot %s: %v\n", meta.ID, err)
		os.Exit(1)
	}
	defer rc.Close()
	n, err := snapshot.Restore(rc, *dst)
	if err != nil {
		fmt.Fprintf(os.Stderr, "rqverify: restore snapshot %s: %v\n", meta.ID, err)
		os.Exit(1)
	}
	fmt.Printf("restored=true snapshot_id=%s index=%d term=%d bytes=%d dst=%s\n",
		meta.ID, meta.Index, meta.Term, n, *dst)
}
