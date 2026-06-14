// Editor: a textarea kept in lockstep with the CRDT replica.
//
// Local changes: the DOM is diffed against the replica text (common
// prefix/suffix in code-point space) and the difference becomes CRDT ops —
// this captures typing, paste, cut, autocomplete, and drag-drop uniformly,
// with IME composition deferred until compositionend.
//
// Remote changes: the session reports patches; the caret is mapped through
// them (an insert before the caret shifts it right, a delete before it
// shifts it left) and restored after React commits the new text.

import { useCallback, useEffect, useLayoutEffect, useRef, useSyncExternalStore } from "react";
import type { DocSession } from "../session";
import type { Patch } from "../crdt/types";
import { cpToUtf16, utf16ToCp } from "../util/unicode";

export function Editor({ session }: { session: DocSession }) {
  const text = useSyncExternalStore(
    useCallback((fn: () => void) => session.subscribe(fn), [session]),
    () => session.text(),
  );
  const taRef = useRef<HTMLTextAreaElement>(null);
  const composing = useRef(false);
  const pendingSel = useRef<{ start: number; end: number } | null>(null); // code points

  useEffect(() => {
    session.onRemotePatches = (patches: Patch[], oldText: string) => {
      const ta = taRef.current;
      if (!ta || document.activeElement !== ta) return;
      let start = utf16ToCp(oldText, ta.selectionStart);
      let end = utf16ToCp(oldText, ta.selectionEnd);
      if (patches.length === 0) {
        // Snapshot reset: no patch trail; clamp rather than map.
        pendingSel.current = { start, end };
        return;
      }
      for (const p of patches) {
        if (p.type === "ins") {
          if (p.pos <= start) start++;
          if (p.pos <= end) end++;
        } else {
          if (p.pos < start) start--;
          if (p.pos < end) end--;
        }
      }
      pendingSel.current = { start: Math.max(0, start), end: Math.max(0, end) };
    };
    return () => {
      session.onRemotePatches = null;
    };
  }, [session]);

  useLayoutEffect(() => {
    const ta = taRef.current;
    const sel = pendingSel.current;
    if (!ta || !sel) return;
    pendingSel.current = null;
    const max = ta.value.length;
    ta.setSelectionRange(
      Math.min(cpToUtf16(ta.value, sel.start), max),
      Math.min(cpToUtf16(ta.value, sel.end), max),
    );
  }, [text]);

  const syncFromDom = useCallback(() => {
    const ta = taRef.current;
    if (!ta || composing.current) return;
    const oldText = session.text();
    const newText = ta.value;
    if (oldText === newText) return;

    const oldCp = [...oldText];
    const newCp = [...newText];
    let prefix = 0;
    while (prefix < oldCp.length && prefix < newCp.length && oldCp[prefix] === newCp[prefix]) prefix++;
    let suffix = 0;
    while (
      suffix < oldCp.length - prefix &&
      suffix < newCp.length - prefix &&
      oldCp[oldCp.length - 1 - suffix] === newCp[newCp.length - 1 - suffix]
    ) {
      suffix++;
    }
    const deleted = oldCp.length - prefix - suffix;
    const inserted = newCp.slice(prefix, newCp.length - suffix).join("");
    if (deleted > 0) session.deleteLocal(prefix, deleted);
    if (inserted.length > 0) session.insertLocal(prefix, inserted);
    reportCursor();
  }, [session]);

  const reportCursor = useCallback(() => {
    const ta = taRef.current;
    if (!ta) return;
    session.setCursor(utf16ToCp(ta.value, ta.selectionStart));
  }, [session]);

  return (
    <textarea
      ref={taRef}
      className="editor"
      value={text}
      placeholder="Start typing — open this page in a second window to collaborate…"
      spellCheck={false}
      onChange={syncFromDom}
      onCompositionStart={() => {
        composing.current = true;
      }}
      onCompositionEnd={() => {
        composing.current = false;
        syncFromDom();
      }}
      onSelect={reportCursor}
      onKeyUp={reportCursor}
      onClick={reportCursor}
    />
  );
}
