// Wire envelope — mirrors server/internal/protocol/messages.go.

import type { ID, Op, Snapshot } from "../crdt/types";

export interface SeqOp {
  seq: number;
  op: Op;
}

export interface Peer {
  replica: string;
  name: string;
  cursor?: ID;
}

export interface Msg {
  type: "hello" | "ops" | "presence" | "welcome" | "error";

  // hello
  doc?: string;
  replica?: string;
  name?: string;
  lastSeq?: number;

  // ops client → server
  ops?: Op[];

  // welcome / ops server → client
  seq?: number;
  snapshot?: Snapshot;
  seqOps?: SeqOp[];

  // presence
  peer?: Peer;
  peers?: Peer[];
  gone?: boolean;

  // error
  msg?: string;
}
