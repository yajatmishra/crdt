// Package protocol defines the wire format shared by the Go server, the Go
// test client, and the TypeScript client (web/src/net/protocol.ts mirrors
// these shapes). One envelope struct with a type tag keeps decoding a single
// switch and the schema obvious; docs/PROTOCOL.md is the human-readable spec.
package protocol

import (
	"encoding/json"
	"fmt"

	"github.com/yajatmishra/crdt-collab/server/internal/crdt"
)

// Message types, client → server.
const (
	// Hello must be the first message on a connection. LastSeq is the highest
	// server sequence number the client has integrated; 0 (or a value the
	// server cannot satisfy) yields a full-snapshot welcome, otherwise the
	// welcome backfills ops after LastSeq.
	TypeHello = "hello"
	// Ops carries client-generated CRDT operations, in the client's
	// generation order (an op's dependencies precede it in the batch or were
	// sent earlier). Safe to resend: the server deduplicates by op identity.
	TypeOps = "ops"
	// Presence announces name + cursor. Cursor is the identity of the
	// element left of the caret — stable under concurrent edits, unlike an
	// index. Doubles as a liveness heartbeat.
	TypePresence = "presence"
)

// Message types, server → client.
const (
	// Welcome is the first server message. Exactly one of Snapshot / SeqOps
	// is set (SeqOps may be empty when the client is already current). Seq is
	// the sequence number the client state corresponds to after applying it.
	TypeWelcome = "welcome"
	// TypeOps (shared constant) from the server carries sequence-stamped ops:
	// both other replicas' edits and echoes of the client's own ops — the
	// echo is the durability acknowledgment that lets the client trim its
	// resend buffer.
	// TypePresence (shared constant) from the server carries one peer update.
	TypeError = "error"
)

// SeqOp is an operation together with its position in the document's
// append-only log. Seqs are dense (1,2,3, ... no gaps), which lets replicas
// detect missed messages and fetch exactly the gap.
type SeqOp struct {
	Seq uint64  `json:"seq"`
	Op  crdt.Op `json:"op"`
}

// Peer is presence state for one connected replica.
type Peer struct {
	Replica string  `json:"replica"`
	Name    string  `json:"name"`
	Cursor  crdt.ID `json:"cursor,omitzero"`
}

// Msg is the wire envelope. Fields are populated according to Type.
type Msg struct {
	Type string `json:"type"`

	// hello
	Doc     string `json:"doc,omitempty"`
	Replica string `json:"replica,omitempty"`
	Name    string `json:"name,omitempty"`
	LastSeq uint64 `json:"lastSeq,omitempty"`

	// ops: client → server payload
	Ops []crdt.Op `json:"ops,omitempty"`

	// welcome / ops: server → client payload
	Seq      uint64         `json:"seq,omitempty"`
	Snapshot *crdt.Snapshot `json:"snapshot,omitempty"`
	SeqOps   []SeqOp        `json:"seqOps,omitempty"`

	// presence
	Peer  *Peer  `json:"peer,omitempty"`
	Peers []Peer `json:"peers,omitempty"`
	Gone  bool   `json:"gone,omitempty"`

	// error
	Msg string `json:"msg,omitempty"`
}

// MaxMessageBytes bounds inbound frames; a malicious or broken client cannot
// make the server buffer unbounded payloads. Generous enough for large paste
// batches.
const MaxMessageBytes = 1 << 20

// Decode parses and minimally validates an inbound client frame.
func Decode(data []byte) (Msg, error) {
	var m Msg
	if err := json.Unmarshal(data, &m); err != nil {
		return Msg{}, fmt.Errorf("protocol: bad frame: %w", err)
	}
	if m.Type == "" {
		return Msg{}, fmt.Errorf("protocol: frame missing type")
	}
	return m, nil
}

// Encode serializes a frame. Marshalling these types cannot fail; the
// panic-on-error keeps call sites honest without error plumbing.
func Encode(m Msg) []byte {
	data, err := json.Marshal(m)
	if err != nil {
		panic("protocol: encode: " + err.Error())
	}
	return data
}
