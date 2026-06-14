package crdt

import (
	"fmt"
	"math/rand"
	"testing"
)

// alphabet deliberately mixes ASCII, combining-free accents, CJK, and an
// astral-plane emoji so convergence is exercised across UTF-8 widths (and,
// via the golden vectors, across Go strings vs JS UTF-16).
var alphabet = []rune("abcdefgh XYZ éß 汉字 😀🚀")

// sim drives N replicas through an adversarial schedule: interleaved local
// edits, out-of-order delivery, duplicated delivery, and long partitions
// (a replica simply not receiving anything for a while *is* a partition —
// there is no other channel).
type sim struct {
	rng     *rand.Rand
	reps    []*RGA
	inboxes [][]Op // per replica: undelivered remote ops, drawn in random order
	all     []Op   // every op ever generated, in generation order
}

func newSim(rng *rand.Rand, n int) *sim {
	s := &sim{rng: rng}
	for i := 0; i < n; i++ {
		s.reps = append(s.reps, New(fmt.Sprintf("r%d", i)))
		s.inboxes = append(s.inboxes, nil)
	}
	return s
}

// localEdit performs a random insert (70%) or delete (30%) on replica i and
// broadcasts the op into every other replica's inbox.
func (s *sim) localEdit(i int) {
	r := s.reps[i]
	var op Op
	if r.Len() == 0 || s.rng.Intn(10) < 7 {
		pos := s.rng.Intn(r.Len() + 1)
		ch := alphabet[s.rng.Intn(len(alphabet))]
		op = r.LocalInsert(pos, ch)
	} else {
		op = r.LocalDelete(s.rng.Intn(r.Len()))
	}
	s.all = append(s.all, op)
	for j := range s.reps {
		if j != i {
			s.inboxes[j] = append(s.inboxes[j], op)
		}
	}
}

// deliverRandom delivers one randomly chosen inbox entry to replica i —
// random *position*, so delivery order is unrelated to send order. With
// probability dupP the entry stays in the inbox and will be delivered again.
func (s *sim) deliverRandom(t *testing.T, i int, dupP float64) {
	box := s.inboxes[i]
	if len(box) == 0 {
		return
	}
	k := s.rng.Intn(len(box))
	op := box[k]
	if s.rng.Float64() >= dupP {
		box[k] = box[len(box)-1]
		s.inboxes[i] = box[:len(box)-1]
	}
	if _, err := s.reps[i].Apply(op); err != nil {
		t.Fatalf("replica %d apply: %v", i, err)
	}
}

func (s *sim) drainAll(t *testing.T) {
	for i := range s.reps {
		for len(s.inboxes[i]) > 0 {
			s.deliverRandom(t, i, 0)
		}
	}
}

func (s *sim) assertConverged(t *testing.T, seed int64) {
	t.Helper()
	want := s.reps[0]
	for i, r := range s.reps {
		if r.PendingCount() != 0 {
			t.Fatalf("seed %d: replica %d has %d pending ops after full delivery", seed, i, r.PendingCount())
		}
		if r.Text() != want.Text() || r.StateDigest() != want.StateDigest() {
			t.Fatalf("seed %d: divergence\nreplica 0: %q\nreplica %d: %q", seed, want.Text(), i, r.Text())
		}
	}
}

// TestConvergenceUnderChaos is the core property test: for many seeds, run an
// interleaved schedule of edits and adversarial deliveries, then assert every
// replica reaches an identical state. Any violation of commutativity,
// idempotency, or the integration rule shows up here as divergence.
func TestConvergenceUnderChaos(t *testing.T) {
	seeds := 60
	if testing.Short() {
		seeds = 10
	}
	for seed := int64(0); seed < int64(seeds); seed++ {
		seed := seed
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			t.Parallel()
			rng := rand.New(rand.NewSource(seed))
			s := newSim(rng, 3+rng.Intn(3))
			steps := 400 + rng.Intn(400)
			for step := 0; step < steps; step++ {
				i := rng.Intn(len(s.reps))
				if rng.Intn(100) < 55 {
					s.localEdit(i)
				} else {
					s.deliverRandom(t, i, 0.15) // 15% duplicated deliveries
				}
			}
			s.drainAll(t)
			// Re-deliver a random sample of history once more: full-history
			// idempotency on top of converged state.
			for i := range s.reps {
				for k := 0; k < 50 && len(s.all) > 0; k++ {
					op := s.all[rng.Intn(len(s.all))]
					if _, err := s.reps[i].Apply(op); err != nil {
						t.Fatal(err)
					}
				}
			}
			s.assertConverged(t, seed)
		})
	}
}

// TestPairwiseCommutativity checks the algebraic property directly: from any
// reachable state, two concurrent ops applied in either order produce
// identical states.
func TestPairwiseCommutativity(t *testing.T) {
	for seed := int64(0); seed < 40; seed++ {
		rng := rand.New(rand.NewSource(seed))
		s := newSim(rng, 2)
		// Build a random shared prefix.
		for step := 0; step < 60; step++ {
			if rng.Intn(2) == 0 {
				s.localEdit(rng.Intn(2))
			} else {
				s.deliverRandom(t, rng.Intn(2), 0)
			}
		}
		s.drainAll(t) // both replicas now identical

		// Generate one op on each replica, concurrently.
		s.localEdit(0)
		s.localEdit(1)
		opA, opB := s.all[len(s.all)-2], s.all[len(s.all)-1]

		// Replica 0 has opA applied; deliver opB. Replica 1 has opB; deliver
		// opA. Same set, opposite order.
		mustApply(t, s.reps[0], opB)
		mustApply(t, s.reps[1], opA)

		if s.reps[0].StateDigest() != s.reps[1].StateDigest() {
			t.Fatalf("seed %d: ops do not commute:\nA=%+v\nB=%+v\n%q vs %q",
				seed, opA, opB, s.reps[0].Text(), s.reps[1].Text())
		}
		s.inboxes[0], s.inboxes[1] = nil, nil
	}
}

// TestFullHistoryReplayInAnyOrder rebuilds fresh replicas from the complete
// op log delivered in random permutations with injected duplicates — the
// strongest order-independence statement: the final state is a pure function
// of the op *set*.
func TestFullHistoryReplayInAnyOrder(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	s := newSim(rng, 4)
	for step := 0; step < 500; step++ {
		i := rng.Intn(len(s.reps))
		if rng.Intn(100) < 60 {
			s.localEdit(i)
		} else {
			s.deliverRandom(t, i, 0.1)
		}
	}
	s.drainAll(t)
	want := s.reps[0].StateDigest()
	wantText := s.reps[0].Text()

	for trial := 0; trial < 20; trial++ {
		order := rng.Perm(len(s.all))
		fresh := New(fmt.Sprintf("replay%d", trial))
		for _, k := range order {
			mustApply2(t, fresh, s.all[k])
			if rng.Intn(100) < 10 { // duplicate ~10% of deliveries
				mustApply2(t, fresh, s.all[k])
			}
		}
		if fresh.PendingCount() != 0 {
			t.Fatalf("trial %d: %d ops still pending", trial, fresh.PendingCount())
		}
		if fresh.StateDigest() != want {
			t.Fatalf("trial %d: replay diverged: %q vs %q", trial, fresh.Text(), wantText)
		}
	}
}

func mustApply2(t *testing.T, r *RGA, op Op) {
	t.Helper()
	if _, err := r.Apply(op); err != nil {
		t.Fatal(err)
	}
}

// TestSnapshotMidStream restores a replica from another's snapshot mid-run
// and verifies it keeps converging on the remaining traffic — the reconnect-
// from-snapshot path.
func TestSnapshotMidStream(t *testing.T) {
	rng := rand.New(rand.NewSource(99))
	s := newSim(rng, 3)
	for step := 0; step < 300; step++ {
		i := rng.Intn(3)
		if rng.Intn(2) == 0 {
			s.localEdit(i)
		} else {
			s.deliverRandom(t, i, 0)
		}
	}
	s.drainAll(t)

	restored, err := Load("late-joiner", s.reps[0].Snapshot())
	if err != nil {
		t.Fatal(err)
	}

	// More traffic, now delivered to the restored replica too.
	for step := 0; step < 200; step++ {
		i := rng.Intn(3)
		s.localEdit(i)
	}
	s.drainAll(t)
	// Deliver everything generated after the snapshot to the restored
	// replica (idempotency makes over-delivery safe: send the entire log).
	for _, op := range s.all {
		mustApply2(t, restored, op)
	}
	if restored.StateDigest() != s.reps[0].StateDigest() {
		t.Fatalf("restored replica diverged: %q vs %q", restored.Text(), s.reps[0].Text())
	}
}
