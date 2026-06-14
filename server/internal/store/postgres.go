package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/yajatmishra/crdt-collab/server/internal/crdt"
	"github.com/yajatmishra/crdt-collab/server/internal/protocol"
)

// Postgres implements Store on an append-only schema.
//
// Concurrency correctness: AppendOps serializes writers per document with
// `SELECT ... FOR UPDATE` on the document row, which makes the
// check-duplicate / assign-seq / insert sequence atomic across server
// instances and keeps sequence numbers dense and gap-free (an aborted
// transaction rolls back its counter bump, so no gaps from failures either).
// The UNIQUE (doc_id, replica, counter) index is a belt-and-suspenders
// guarantee that an op can never be persisted twice even if a future code
// path skips the row lock.
type Postgres struct {
	pool *pgxpool.Pool
}

const schema = `
CREATE TABLE IF NOT EXISTS documents (
	id         TEXT PRIMARY KEY,
	last_seq   BIGINT NOT NULL DEFAULT 0,
	created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS operations (
	doc_id     TEXT   NOT NULL REFERENCES documents(id),
	seq        BIGINT NOT NULL,
	replica    TEXT   NOT NULL,
	counter    BIGINT NOT NULL,
	op         JSONB  NOT NULL,
	created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
	PRIMARY KEY (doc_id, seq),
	UNIQUE (doc_id, replica, counter)
);
CREATE TABLE IF NOT EXISTS snapshots (
	doc_id     TEXT   NOT NULL REFERENCES documents(id),
	seq        BIGINT NOT NULL,
	state      JSONB  NOT NULL,
	created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
	PRIMARY KEY (doc_id, seq)
);
`

// NewPostgres connects and applies the (idempotent) schema.
func NewPostgres(ctx context.Context, url string) (*Postgres, error) {
	pool, err := pgxpool.New(ctx, url)
	if err != nil {
		return nil, fmt.Errorf("store: connect postgres: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("store: ping postgres: %w", err)
	}
	if _, err := pool.Exec(ctx, schema); err != nil {
		pool.Close()
		return nil, fmt.Errorf("store: apply schema: %w", err)
	}
	return &Postgres{pool: pool}, nil
}

func (p *Postgres) EnsureDoc(ctx context.Context, doc string) error {
	_, err := p.pool.Exec(ctx,
		`INSERT INTO documents (id) VALUES ($1) ON CONFLICT (id) DO NOTHING`, doc)
	return err
}

func (p *Postgres) AppendOps(ctx context.Context, doc string, ops []crdt.Op) ([]protocol.SeqOp, error) {
	if len(ops) == 0 {
		return nil, nil
	}
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)

	var lastSeq int64
	err = tx.QueryRow(ctx,
		`SELECT last_seq FROM documents WHERE id = $1 FOR UPDATE`, doc).Scan(&lastSeq)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNoDoc
	}
	if err != nil {
		return nil, err
	}

	var out []protocol.SeqOp
	for _, op := range ops {
		var exists bool
		err := tx.QueryRow(ctx,
			`SELECT EXISTS (SELECT 1 FROM operations WHERE doc_id=$1 AND replica=$2 AND counter=$3)`,
			doc, op.ID.Replica, int64(op.ID.Counter)).Scan(&exists)
		if err != nil {
			return nil, err
		}
		if exists {
			continue
		}
		payload, err := json.Marshal(op)
		if err != nil {
			return nil, err
		}
		lastSeq++
		if _, err := tx.Exec(ctx,
			`INSERT INTO operations (doc_id, seq, replica, counter, op) VALUES ($1,$2,$3,$4,$5)`,
			doc, lastSeq, op.ID.Replica, int64(op.ID.Counter), payload); err != nil {
			return nil, err
		}
		out = append(out, protocol.SeqOp{Seq: uint64(lastSeq), Op: op})
	}
	if len(out) > 0 {
		if _, err := tx.Exec(ctx,
			`UPDATE documents SET last_seq = $2 WHERE id = $1`, doc, lastSeq); err != nil {
			return nil, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return out, nil
}

func (p *Postgres) OpsAfter(ctx context.Context, doc string, after, until uint64) ([]protocol.SeqOp, error) {
	if err := p.requireDoc(ctx, doc); err != nil {
		return nil, err
	}
	q := `SELECT seq, op FROM operations WHERE doc_id = $1 AND seq > $2`
	args := []any{doc, int64(after)}
	if until > 0 {
		q += ` AND seq <= $3`
		args = append(args, int64(until))
	}
	q += ` ORDER BY seq ASC`
	rows, err := p.pool.Query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []protocol.SeqOp
	for rows.Next() {
		var seq int64
		var payload []byte
		if err := rows.Scan(&seq, &payload); err != nil {
			return nil, err
		}
		var op crdt.Op
		if err := json.Unmarshal(payload, &op); err != nil {
			return nil, fmt.Errorf("store: corrupt op at seq %d: %w", seq, err)
		}
		out = append(out, protocol.SeqOp{Seq: uint64(seq), Op: op})
	}
	return out, rows.Err()
}

func (p *Postgres) LastSeq(ctx context.Context, doc string) (uint64, error) {
	var last int64
	err := p.pool.QueryRow(ctx,
		`SELECT last_seq FROM documents WHERE id = $1`, doc).Scan(&last)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, ErrNoDoc
	}
	return uint64(last), err
}

func (p *Postgres) SaveSnapshot(ctx context.Context, doc string, seq uint64, snap crdt.Snapshot) error {
	state, err := json.Marshal(snap)
	if err != nil {
		return err
	}
	// ON CONFLICT DO NOTHING: state at a seq is deterministic, so two
	// instances saving the same point are equivalent.
	_, err = p.pool.Exec(ctx,
		`INSERT INTO snapshots (doc_id, seq, state) VALUES ($1,$2,$3) ON CONFLICT DO NOTHING`,
		doc, int64(seq), state)
	return err
}

func (p *Postgres) LatestSnapshot(ctx context.Context, doc string) (crdt.Snapshot, uint64, bool, error) {
	var seq int64
	var state []byte
	err := p.pool.QueryRow(ctx,
		`SELECT seq, state FROM snapshots WHERE doc_id = $1 ORDER BY seq DESC LIMIT 1`, doc).
		Scan(&seq, &state)
	if errors.Is(err, pgx.ErrNoRows) {
		return crdt.Snapshot{}, 0, false, nil
	}
	if err != nil {
		return crdt.Snapshot{}, 0, false, err
	}
	var snap crdt.Snapshot
	if err := json.Unmarshal(state, &snap); err != nil {
		return crdt.Snapshot{}, 0, false, fmt.Errorf("store: corrupt snapshot at seq %d: %w", seq, err)
	}
	return snap, uint64(seq), true, nil
}

func (p *Postgres) requireDoc(ctx context.Context, doc string) error {
	var ok bool
	if err := p.pool.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM documents WHERE id = $1)`, doc).Scan(&ok); err != nil {
		return err
	}
	if !ok {
		return ErrNoDoc
	}
	return nil
}

func (p *Postgres) Close() { p.pool.Close() }
