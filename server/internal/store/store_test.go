package store_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/yajatmishra/crdt-collab/server/internal/crdt"
	"github.com/yajatmishra/crdt-collab/server/internal/store"
)

// The same conformance suite runs against every Store implementation: hub
// correctness depends only on these semantics, so Memory passing means the
// logic verified in the (fast, hermetic) integration tests transfers to
// Postgres, and TestPostgresConformance closes the loop on the real engine.

func TestMemoryConformance(t *testing.T) {
	testConformance(t, store.NewMemory(), "doc")
}

func TestPostgresConformance(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set TEST_DATABASE_URL to run Postgres conformance tests")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	pg, err := store.NewPostgres(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pg.Close)
	// Unique doc id per run keeps cases independent without truncation.
	testConformance(t, pg, fmt.Sprintf("conformance-%d", time.Now().UnixNano()))
}

func ins(replica string, counter uint64, parent crdt.ID, v string) crdt.Op {
	return crdt.Op{Kind: crdt.OpInsert, ID: crdt.ID{Replica: replica, Counter: counter}, Parent: parent, Value: v}
}

func testConformance(t *testing.T, st store.Store, doc string) {
	ctx := context.Background()

	t.Run("missing doc errors", func(t *testing.T) {
		if _, err := st.LastSeq(ctx, doc+"-nope"); !errors.Is(err, store.ErrNoDoc) {
			t.Fatalf("LastSeq on missing doc: %v", err)
		}
		if _, err := st.OpsAfter(ctx, doc+"-nope", 0, 0); !errors.Is(err, store.ErrNoDoc) {
			t.Fatalf("OpsAfter on missing doc: %v", err)
		}
		if _, err := st.AppendOps(ctx, doc+"-nope", []crdt.Op{ins("a", 1, crdt.RootID, "x")}); !errors.Is(err, store.ErrNoDoc) {
			t.Fatalf("AppendOps on missing doc: %v", err)
		}
	})

	if err := st.EnsureDoc(ctx, doc); err != nil {
		t.Fatal(err)
	}
	if err := st.EnsureDoc(ctx, doc); err != nil {
		t.Fatalf("EnsureDoc not idempotent: %v", err)
	}

	opA := ins("a", 1, crdt.RootID, "x")
	opB := ins("a", 2, opA.ID, "y")
	opC := ins("b", 1, crdt.RootID, "z")

	t.Run("dense seqs in batch order", func(t *testing.T) {
		out, err := st.AppendOps(ctx, doc, []crdt.Op{opA, opB})
		if err != nil {
			t.Fatal(err)
		}
		if len(out) != 2 || out[0].Seq != 1 || out[1].Seq != 2 {
			t.Fatalf("got %+v", out)
		}
		if out[0].Op.ID != opA.ID || out[1].Op.ID != opB.ID {
			t.Fatalf("order not preserved: %+v", out)
		}
	})

	t.Run("dedup across calls and within batch", func(t *testing.T) {
		out, err := st.AppendOps(ctx, doc, []crdt.Op{opA, opC, opC})
		if err != nil {
			t.Fatal(err)
		}
		if len(out) != 1 || out[0].Seq != 3 || out[0].Op.ID != opC.ID {
			t.Fatalf("expected only opC at seq 3, got %+v", out)
		}
		last, err := st.LastSeq(ctx, doc)
		if err != nil || last != 3 {
			t.Fatalf("last=%d err=%v", last, err)
		}
	})

	t.Run("ranged reads", func(t *testing.T) {
		all, err := st.OpsAfter(ctx, doc, 0, 0)
		if err != nil || len(all) != 3 {
			t.Fatalf("all: %d ops, err=%v", len(all), err)
		}
		for i, so := range all {
			if so.Seq != uint64(i)+1 {
				t.Fatalf("gap or disorder at %d: %+v", i, so)
			}
		}
		mid, err := st.OpsAfter(ctx, doc, 1, 2)
		if err != nil || len(mid) != 1 || mid[0].Seq != 2 {
			t.Fatalf("(1,2]: %+v err=%v", mid, err)
		}
		none, err := st.OpsAfter(ctx, doc, 3, 0)
		if err != nil || len(none) != 0 {
			t.Fatalf("(3,∞): %+v err=%v", none, err)
		}
		// Round-trip fidelity: ops decode identical to what was stored.
		if all[1].Op != opB {
			t.Fatalf("op round trip mutated: %+v vs %+v", all[1].Op, opB)
		}
	})

	t.Run("snapshots", func(t *testing.T) {
		if _, _, ok, err := st.LatestSnapshot(ctx, doc); err != nil || ok {
			t.Fatalf("expected no snapshot, ok=%v err=%v", ok, err)
		}
		r := crdt.New("a")
		r.LocalInsert(0, 'x')
		snap1 := r.Snapshot()
		r.LocalInsert(1, 'y')
		snap2 := r.Snapshot()

		if err := st.SaveSnapshot(ctx, doc, 1, snap1); err != nil {
			t.Fatal(err)
		}
		if err := st.SaveSnapshot(ctx, doc, 2, snap2); err != nil {
			t.Fatal(err)
		}
		if err := st.SaveSnapshot(ctx, doc, 2, snap2); err != nil {
			t.Fatalf("duplicate seq save must be a no-op: %v", err)
		}
		got, seq, ok, err := st.LatestSnapshot(ctx, doc)
		if err != nil || !ok || seq != 2 {
			t.Fatalf("ok=%v seq=%d err=%v", ok, seq, err)
		}
		restored, err := crdt.Load("check", got)
		if err != nil {
			t.Fatal(err)
		}
		if restored.Text() != "xy" {
			t.Fatalf("snapshot round trip: %q", restored.Text())
		}
	})

	t.Run("concurrent appenders stay dense and deduplicated", func(t *testing.T) {
		cdoc := doc + "-concurrent"
		if err := st.EnsureDoc(ctx, cdoc); err != nil {
			t.Fatal(err)
		}
		const writers, opsEach = 4, 25
		var wg sync.WaitGroup
		for w := 0; w < writers; w++ {
			wg.Add(1)
			go func(w int) {
				defer wg.Done()
				replica := fmt.Sprintf("w%d", w)
				parent := crdt.RootID
				for i := 0; i < opsEach; i++ {
					op := ins(replica, uint64(i)+1, parent, "x")
					if _, err := st.AppendOps(ctx, cdoc, []crdt.Op{op, op}); err != nil {
						t.Error(err)
						return
					}
					parent = op.ID
				}
			}(w)
		}
		wg.Wait()
		all, err := st.OpsAfter(ctx, cdoc, 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		if len(all) != writers*opsEach {
			t.Fatalf("got %d ops, want %d (lost or duplicated)", len(all), writers*opsEach)
		}
		seen := make(map[crdt.ID]bool)
		for i, so := range all {
			if so.Seq != uint64(i)+1 {
				t.Fatalf("seq gap at %d: %d", i, so.Seq)
			}
			if seen[so.Op.ID] {
				t.Fatalf("op %v persisted twice", so.Op.ID)
			}
			seen[so.Op.ID] = true
		}
	})
}
