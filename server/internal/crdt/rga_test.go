package crdt

import (
	"strings"
	"testing"
)

func mustApply(t *testing.T, r *RGA, op Op) ApplyResult {
	t.Helper()
	res, err := r.Apply(op)
	if err != nil {
		t.Fatalf("apply %+v: %v", op, err)
	}
	return res
}

// typeString simulates a user typing s at visible position pos, returning the
// generated ops.
func typeString(r *RGA, pos int, s string) []Op {
	ops := make([]Op, 0, len(s))
	for i, ch := range []rune(s) {
		ops = append(ops, r.LocalInsert(pos+i, ch))
	}
	return ops
}

func TestSequentialTyping(t *testing.T) {
	r := New("a")
	typeString(r, 0, "hello")
	if got := r.Text(); got != "hello" {
		t.Fatalf("got %q", got)
	}
	typeString(r, 5, " world")
	r.LocalInsert(0, '>')
	if got := r.Text(); got != ">hello world" {
		t.Fatalf("got %q", got)
	}
	if r.Len() != 12 {
		t.Fatalf("len = %d", r.Len())
	}
}

func TestDeleteAndReinsert(t *testing.T) {
	r := New("a")
	typeString(r, 0, "abc")
	r.LocalDelete(1) // remove 'b'
	if got := r.Text(); got != "ac" {
		t.Fatalf("got %q", got)
	}
	// Insert where the tombstone sits; must land between a and c.
	r.LocalInsert(1, 'X')
	if got := r.Text(); got != "aXc" {
		t.Fatalf("got %q", got)
	}
}

// Two replicas insert at the same position concurrently. Sibling order is
// descending (counter, replica), so replica "b"'s element sorts first on
// both replicas regardless of delivery order.
func TestConcurrentInsertSamePositionDeterministicOrder(t *testing.T) {
	a, b := New("a"), New("b")
	opA := a.LocalInsert(0, 'A')
	opB := b.LocalInsert(0, 'B')

	mustApply(t, a, opB)
	mustApply(t, b, opA)

	if a.Text() != "BA" || b.Text() != "BA" {
		t.Fatalf("a=%q b=%q, want BA on both", a.Text(), b.Text())
	}
	if a.StateDigest() != b.StateDigest() {
		t.Fatal("digests diverged")
	}
}

// Concurrent runs typed left-to-right at the same spot must not interleave
// character-by-character: each run is a causal chain and chains travel as
// contiguous subtrees under the RGA skip rule.
func TestConcurrentRunsDoNotInterleave(t *testing.T) {
	a, b := New("a"), New("b")
	opsA := typeString(a, 0, "1111")
	opsB := typeString(b, 0, "2222")

	for _, op := range opsB {
		mustApply(t, a, op)
	}
	for _, op := range opsA {
		mustApply(t, b, op)
	}

	if a.Text() != b.Text() {
		t.Fatalf("diverged: a=%q b=%q", a.Text(), b.Text())
	}
	if a.Text() != "22221111" && a.Text() != "11112222" {
		t.Fatalf("runs interleaved: %q", a.Text())
	}
}

func TestIdempotency(t *testing.T) {
	a, b := New("a"), New("b")
	ops := typeString(a, 0, "dup")
	ops = append(ops, a.LocalDelete(1))

	for round := 0; round < 3; round++ {
		for _, op := range ops {
			res := mustApply(t, b, op)
			if round > 0 && res != Duplicate {
				t.Fatalf("round %d: expected Duplicate, got %v for %+v", round, res, op)
			}
		}
	}
	if b.Text() != a.Text() || b.StateDigest() != a.StateDigest() {
		t.Fatalf("diverged after duplicate delivery: %q vs %q", a.Text(), b.Text())
	}
}

func TestOutOfOrderDeliveryIsDeferredThenApplied(t *testing.T) {
	a, b := New("a"), New("b")
	ops := typeString(a, 0, "xyz") // each op's parent is the previous op

	// Deliver in reverse: z, y, x. z and y must defer.
	if res := mustApply(t, b, ops[2]); res != Deferred {
		t.Fatalf("expected Deferred, got %v", res)
	}
	if res := mustApply(t, b, ops[1]); res != Deferred {
		t.Fatalf("expected Deferred, got %v", res)
	}
	if b.PendingCount() != 2 {
		t.Fatalf("pending = %d", b.PendingCount())
	}
	if res := mustApply(t, b, ops[0]); res != Applied {
		t.Fatalf("expected Applied, got %v", res)
	}
	if b.PendingCount() != 0 {
		t.Fatalf("pending not drained: %d", b.PendingCount())
	}
	if b.Text() != "xyz" {
		t.Fatalf("got %q", b.Text())
	}
}

func TestDeleteBeforeInsertArrives(t *testing.T) {
	a, b := New("a"), New("b")
	ins := a.LocalInsert(0, 'q')
	del := a.LocalDelete(0)

	if res := mustApply(t, b, del); res != Deferred {
		t.Fatalf("expected Deferred, got %v", res)
	}
	mustApply(t, b, ins)
	if b.Text() != "" || b.PendingCount() != 0 {
		t.Fatalf("text=%q pending=%d", b.Text(), b.PendingCount())
	}
	if b.StateDigest() != a.StateDigest() {
		t.Fatal("diverged")
	}
}

func TestConcurrentDeleteSameTarget(t *testing.T) {
	a, b := New("a"), New("b")
	ins := a.LocalInsert(0, 'x')
	mustApply(t, b, ins)

	delA := a.LocalDelete(0)
	delB := b.LocalDelete(0)

	if res := mustApply(t, a, delB); res != Duplicate {
		t.Fatalf("expected Duplicate (already tombstoned), got %v", res)
	}
	if res := mustApply(t, b, delA); res != Duplicate {
		t.Fatalf("expected Duplicate, got %v", res)
	}
	if a.StateDigest() != b.StateDigest() {
		t.Fatal("diverged")
	}
}

func TestInsertAfterTombstone(t *testing.T) {
	// Replica b inserts after a character that replica a concurrently
	// deletes. The tombstone must still anchor the insert.
	a, b := New("a"), New("b")
	for _, op := range typeString(a, 0, "ab") {
		mustApply(t, b, op)
	}
	insAfterA := b.LocalInsert(1, 'X') // parent is 'a'
	delA := a.LocalDelete(0)           // tombstone 'a'

	mustApply(t, a, insAfterA)
	mustApply(t, b, delA)

	if a.Text() != "Xb" || b.Text() != "Xb" {
		t.Fatalf("a=%q b=%q", a.Text(), b.Text())
	}
	if a.StateDigest() != b.StateDigest() {
		t.Fatal("diverged")
	}
}

func TestUnicode(t *testing.T) {
	r := New("a")
	text := "汉字😀é→"
	typeString(r, 0, text)
	if r.Text() != text {
		t.Fatalf("got %q want %q", r.Text(), text)
	}
	if r.Len() != 5 {
		t.Fatalf("len = %d, want 5 code points", r.Len())
	}
	r.LocalDelete(2) // remove the emoji
	if r.Text() != "汉字é→" {
		t.Fatalf("got %q", r.Text())
	}
}

func TestSnapshotRoundTrip(t *testing.T) {
	a := New("a")
	typeString(a, 0, "snapshot test 😀")
	a.LocalDelete(3)
	a.LocalDelete(3)

	snap := a.Snapshot()
	b, err := Load("b", snap)
	if err != nil {
		t.Fatal(err)
	}
	if b.Text() != a.Text() || b.StateDigest() != a.StateDigest() {
		t.Fatalf("round trip diverged: %q vs %q", a.Text(), b.Text())
	}
	if b.Clock() < a.Clock() {
		t.Fatalf("clock regressed: %d < %d", b.Clock(), a.Clock())
	}

	// The restored replica must keep converging: apply a's future ops.
	op := a.LocalInsert(0, '!')
	mustApply(t, b, op)
	if b.Text() != a.Text() {
		t.Fatalf("diverged after restore: %q vs %q", a.Text(), b.Text())
	}
}

// The clock must cover delete-op counters even though deletes leave no
// element carrying their ID; otherwise a restored replica could mint an
// already-used ID.
func TestSnapshotClockCoversDeletes(t *testing.T) {
	a := New("a")
	typeString(a, 0, "zz")
	del := a.LocalDelete(0)
	snap := a.Snapshot()
	if snap.Clock < del.ID.Counter {
		t.Fatalf("snapshot clock %d below delete counter %d", snap.Clock, del.ID.Counter)
	}
}

func TestLoadRejectsCorruptSnapshots(t *testing.T) {
	good := SnapNode{ID: ID{"a", 1}, Value: "x"}
	cases := map[string]Snapshot{
		"unseen parent": {Nodes: []SnapNode{{ID: ID{"a", 2}, Parent: ID{"ghost", 1}, Value: "x"}}},
		"duplicate id":  {Nodes: []SnapNode{good, good}},
		"root id":       {Nodes: []SnapNode{{ID: RootID, Value: "x"}}},
		"empty value":   {Nodes: []SnapNode{{ID: ID{"a", 1}, Value: ""}}},
		"multi rune":    {Nodes: []SnapNode{{ID: ID{"a", 1}, Value: "ab"}}},
	}
	for name, snap := range cases {
		if _, err := Load("r", snap); err == nil {
			t.Errorf("%s: expected error", name)
		}
	}
}

func TestValidateRejectsMalformedOps(t *testing.T) {
	cases := map[string]Op{
		"root op id":          {Kind: OpInsert, ID: RootID, Value: "x"},
		"empty insert value":  {Kind: OpInsert, ID: ID{"a", 1}},
		"multi-rune value":    {Kind: OpInsert, ID: ID{"a", 1}, Value: "ab"},
		"self parent":         {Kind: OpInsert, ID: ID{"a", 1}, Parent: ID{"a", 1}, Value: "x"},
		"acausal counter":     {Kind: OpInsert, ID: ID{"a", 1}, Parent: ID{"b", 5}, Value: "x"},
		"delete sans target":  {Kind: OpDelete, ID: ID{"a", 1}},
		"delete with value":   {Kind: OpDelete, ID: ID{"a", 2}, Target: ID{"a", 1}, Value: "x"},
		"unknown kind":        {Kind: "mv", ID: ID{"a", 1}},
		"insert with target":  {Kind: OpInsert, ID: ID{"a", 2}, Value: "x", Target: ID{"a", 1}},
	}
	for name, op := range cases {
		if err := op.Validate(); err == nil {
			t.Errorf("%s: expected validation error for %+v", name, op)
		}
	}
}

func TestIDAtAndVisibleIndexOf(t *testing.T) {
	r := New("a")
	ops := typeString(r, 0, "abcd")
	if got := r.IDAt(-1); !got.IsRoot() {
		t.Fatalf("IDAt(-1) = %v", got)
	}
	if got := r.IDAt(2); got != ops[2].ID {
		t.Fatalf("IDAt(2) = %v", got)
	}
	if got := r.VisibleIndexOf(ops[2].ID); got != 3 {
		t.Fatalf("VisibleIndexOf(c) = %d, want 3 (cursor sits after the element)", got)
	}
	// After deleting 'b', a cursor anchored to it degrades to where it was.
	r.LocalDelete(1)
	if got := r.VisibleIndexOf(ops[1].ID); got != 1 {
		t.Fatalf("VisibleIndexOf(tombstoned b) = %d, want 1", got)
	}
	if got := r.VisibleIndexOf(ID{"ghost", 99}); got != r.Len() {
		t.Fatalf("VisibleIndexOf(unknown) = %d, want end", got)
	}
}

func TestLargeSequentialDocument(t *testing.T) {
	r := New("a")
	var want strings.Builder
	for i := 0; i < 5000; i++ {
		ch := rune('a' + i%26)
		r.LocalInsert(r.Len(), ch)
		want.WriteRune(ch)
	}
	if r.Text() != want.String() {
		t.Fatal("large append diverged")
	}
}

func BenchmarkAppendInsert(b *testing.B) {
	r := New("bench")
	for i := 0; b.Loop(); i++ {
		r.LocalInsert(r.Len(), 'x')
	}
}

func BenchmarkRemoteApplyAppend(b *testing.B) {
	// A remote replica streaming sequential typing: each apply is O(1)
	// (parent lookup + empty skip scan), unlike index-based local edits.
	ops := make([]Op, 0, b.N)
	prev := RootID
	for i := 0; i < b.N; i++ {
		id := ID{Replica: "src", Counter: uint64(i + 1)}
		ops = append(ops, Op{Kind: OpInsert, ID: id, Parent: prev, Value: "x"})
		prev = id
	}
	dst := New("dst")
	b.ResetTimer()
	for _, op := range ops {
		dst.Apply(op)
	}
}
