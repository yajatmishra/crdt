// Test-only helper (imported by *.test.ts, never by app code): byte-exact
// port of Go's RGA.StateDigest, so the golden-vector suite can assert that
// the two implementations reach identical states — order, identities,
// values, and tombstones included.

import { createHash } from "node:crypto";
import type { RGA } from "./rga";

export function stateDigest(r: RGA): string {
  const h = createHash("sha256");
  const u64 = Buffer.alloc(8);
  for (const n of r.snapshot().nodes) {
    h.update(Buffer.from(n.id.r, "utf8"));
    u64.writeBigUInt64LE(BigInt(n.id.c));
    h.update(u64);
    const cp = n.value.codePointAt(0) ?? 0;
    const v = Buffer.alloc(8);
    v.writeBigUInt64LE(BigInt(cp));
    h.update(v);
    h.update(Buffer.from([n.deleted ? 1 : 0]));
  }
  return h.digest("hex");
}
