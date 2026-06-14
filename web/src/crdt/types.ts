// Wire types shared with the Go server (internal/crdt, internal/protocol).
// docs/PROTOCOL.md is the spec; the golden-vector test suite pins both
// implementations to identical semantics.

/** Operation / element identity: a Lamport-timestamped (replica, counter). */
export interface ID {
  r: string;
  c: number;
}

/** The head sentinel: inserts at position 0 name this as their parent. */
export const ROOT: ID = { r: "", c: 0 };

export function isRoot(id: ID): boolean {
  return id.r === "" && id.c === 0;
}

export function sameID(a: ID, b: ID): boolean {
  return a.c === b.c && a.r === b.r;
}

/**
 * Strict total order on IDs: by Lamport counter, then replica. The
 * deterministic tie-break for concurrent inserts at the same position —
 * must match crdt.ID.Less on the server exactly.
 */
export function lessID(a: ID, b: ID): boolean {
  return a.c !== b.c ? a.c < b.c : a.r < b.r;
}

export function keyOf(id: ID): string {
  return `${id.r}:${id.c}`;
}

/**
 * An operation. `parent` is omitted on the wire when it is ROOT (Go's
 * omitzero); insert `value` is exactly one Unicode code point.
 */
export interface Op {
  kind: "ins" | "del";
  id: ID;
  parent?: ID;
  value?: string;
  target?: ID;
}

/** Snapshot element; order in the array is document order. */
export interface SnapNode {
  id: ID;
  parent?: ID;
  value: string;
  deleted?: boolean;
}

export interface Snapshot {
  clock: number;
  nodes: SnapNode[];
}

/** A change the editor must reflect; pos is a code-point index. */
export interface Patch {
  type: "ins" | "del";
  pos: number;
  value: string;
}
