// Command replay demonstrates that the operation log alone fully determines
// document state: it rebuilds a document from ops 1..N into a fresh replica,
// prints the text, and cross-checks the result against the snapshot-loading
// path the server uses (latest snapshot + tail). A digest mismatch would
// mean the persistence pipeline corrupted history — it is the offline audit
// for the append-only storage design.
//
// Usage: DATABASE_URL=postgres://... replay -doc <id>
package main

import (
	"context"
	"flag"
	"fmt"
	"os"

	"github.com/yajatmishra/crdt-collab/server/internal/crdt"
	"github.com/yajatmishra/crdt-collab/server/internal/store"
)

func main() {
	doc := flag.String("doc", "", "document id to replay")
	quiet := flag.Bool("q", false, "suppress document text, print only the audit result")
	flag.Parse()
	if *doc == "" {
		fmt.Fprintln(os.Stderr, "usage: DATABASE_URL=... replay -doc <id>")
		os.Exit(2)
	}
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		fmt.Fprintln(os.Stderr, "DATABASE_URL is required")
		os.Exit(2)
	}

	ctx := context.Background()
	st, err := store.NewPostgres(ctx, dsn)
	if err != nil {
		fatal(err)
	}
	defer st.Close()

	// Path A: pure log replay from genesis.
	ops, err := st.OpsAfter(ctx, *doc, 0, 0)
	if err != nil {
		fatal(err)
	}
	replayed := crdt.New("replay")
	for _, so := range ops {
		if _, err := replayed.Apply(so.Op); err != nil {
			fatal(fmt.Errorf("seq %d: %w", so.Seq, err))
		}
	}
	if n := replayed.PendingCount(); n != 0 {
		fatal(fmt.Errorf("log is causally incomplete: %d ops still pending", n))
	}

	// Path B: the server's loading path — latest snapshot plus tail.
	fromSnap := crdt.New("audit")
	snap, snapSeq, ok, err := st.LatestSnapshot(ctx, *doc)
	if err != nil {
		fatal(err)
	}
	if ok {
		if fromSnap, err = crdt.Load("audit", snap); err != nil {
			fatal(fmt.Errorf("corrupt snapshot at seq %d: %w", snapSeq, err))
		}
	}
	tail, err := st.OpsAfter(ctx, *doc, snapSeq, 0)
	if err != nil {
		fatal(err)
	}
	for _, so := range tail {
		if _, err := fromSnap.Apply(so.Op); err != nil {
			fatal(fmt.Errorf("seq %d: %w", so.Seq, err))
		}
	}

	if !*quiet {
		fmt.Println(replayed.Text())
	}
	fmt.Fprintf(os.Stderr, "replayed %d ops; snapshot at seq %d + %d tail ops\n", len(ops), snapSeq, len(tail))
	if replayed.StateDigest() != fromSnap.StateDigest() {
		fatal(fmt.Errorf("DIVERGENCE: log replay digest != snapshot+tail digest"))
	}
	fmt.Fprintln(os.Stderr, "audit ok: log replay ≡ snapshot+tail")
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "replay:", err)
	os.Exit(1)
}
