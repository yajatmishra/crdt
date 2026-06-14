package crdt

import (
	"errors"
	"fmt"
	"unicode/utf8"
)

// OpKind discriminates the two operation types of the RGA.
type OpKind string

const (
	OpInsert OpKind = "ins"
	OpDelete OpKind = "del"
)

// Op is the unit of replication. It is self-contained: a replica can apply it
// with no context other than its own copy of the document.
//
//   - ins: ID is both the op identity and the identity of the new element.
//     Parent is the element it was typed after (RootID for position 0).
//     Value is exactly one Unicode code point.
//   - del: ID is the op identity (drawn from the deleter's clock, used for
//     persistence-level dedup); Target is the element to tombstone.
//
// (Replica, Counter) pairs are never reused, so Op.ID is a globally unique,
// stable identity for exactly-once persistence even when the network
// delivers the op many times.
type Op struct {
	Kind   OpKind `json:"kind"`
	ID     ID     `json:"id"`
	Parent ID     `json:"parent,omitzero"`
	Value  string `json:"value,omitempty"`
	Target ID     `json:"target,omitzero"`
}

var (
	ErrMalformedOp = errors.New("crdt: malformed op")
)

// Validate rejects structurally invalid operations before they can corrupt
// replica state. Anything arriving off the network goes through this.
func (op Op) Validate() error {
	if op.ID.IsRoot() {
		return fmt.Errorf("%w: op id must not be the root sentinel", ErrMalformedOp)
	}
	switch op.Kind {
	case OpInsert:
		if utf8.RuneCountInString(op.Value) != 1 {
			return fmt.Errorf("%w: insert value must be exactly one code point, got %q", ErrMalformedOp, op.Value)
		}
		if op.Parent == op.ID {
			return fmt.Errorf("%w: insert cannot be its own parent", ErrMalformedOp)
		}
		if !op.Target.IsRoot() {
			return fmt.Errorf("%w: insert must not carry a target", ErrMalformedOp)
		}
		// Lamport causality: a parent must have been observed before the
		// insert was generated, so the insert's counter must exceed the
		// parent's. An op violating this could break integration ordering.
		if !op.Parent.IsRoot() && op.ID.Counter <= op.Parent.Counter {
			return fmt.Errorf("%w: insert counter %d not greater than parent counter %d", ErrMalformedOp, op.ID.Counter, op.Parent.Counter)
		}
	case OpDelete:
		if op.Target.IsRoot() {
			return fmt.Errorf("%w: delete must name a target", ErrMalformedOp)
		}
		if op.Value != "" || !op.Parent.IsRoot() {
			return fmt.Errorf("%w: delete must not carry a value or parent", ErrMalformedOp)
		}
	default:
		return fmt.Errorf("%w: unknown kind %q", ErrMalformedOp, op.Kind)
	}
	return nil
}

// rune returns the single code point of an insert's value.
func (op Op) rune() rune {
	r, _ := utf8.DecodeRuneInString(op.Value)
	return r
}
