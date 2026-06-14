import { useEffect, useMemo, useState, useSyncExternalStore, useCallback } from "react";
import { DocSession } from "../session";
import { Editor } from "./Editor";

function docFromHash(): string {
  const h = window.location.hash.replace(/^#\/?/, "");
  return /^[A-Za-z0-9_-]{1,64}$/.test(h) ? h : "demo";
}

function defaultName(): string {
  const saved = window.localStorage.getItem("collab-name");
  if (saved) return saved;
  const name = `user-${Math.random().toString(36).slice(2, 6)}`;
  window.localStorage.setItem("collab-name", name);
  return name;
}

function wsURL(): string {
  const proto = window.location.protocol === "https:" ? "wss" : "ws";
  return `${proto}://${window.location.host}/ws`;
}

function colorFor(replica: string): string {
  let h = 0;
  for (const ch of replica) h = (h * 31 + ch.codePointAt(0)!) >>> 0;
  return `hsl(${h % 360} 70% 55%)`;
}

export function App() {
  const [doc, setDoc] = useState(docFromHash);
  const [name, setName] = useState(defaultName);
  const [nameDraft, setNameDraft] = useState(name);
  // The session is created in an effect (not useMemo) so each mount owns and
  // disposes its own instance — under React StrictMode's double-mount, a
  // memoized session would be disposed once and stay dead.
  const [session, setSession] = useState<DocSession | null>(null);

  useEffect(() => {
    const onHash = () => setDoc(docFromHash());
    window.addEventListener("hashchange", onHash);
    return () => window.removeEventListener("hashchange", onHash);
  }, []);

  useEffect(() => {
    const s = new DocSession({ url: wsURL(), doc, name });
    setSession(s);
    return () => s.dispose();
  }, [doc, name]);

  if (!session) return null;
  return <Workspace key={`${doc}/${name}`} session={session} doc={doc} name={name} nameDraft={nameDraft} setNameDraft={setNameDraft} setName={setName} />;
}

interface WorkspaceProps {
  session: DocSession;
  doc: string;
  name: string;
  nameDraft: string;
  setNameDraft: (v: string) => void;
  setName: (v: string) => void;
}

function Workspace({ session, doc, name, nameDraft, setNameDraft, setName }: WorkspaceProps) {
  const [networkOn, setNetworkOn] = useState(true);

  const subscribe = useCallback((fn: () => void) => session.subscribe(fn), [session]);
  const status = useSyncExternalStore(subscribe, () => session.status);
  const synced = useSyncExternalStore(subscribe, () => session.synced);
  const pending = useSyncExternalStore(subscribe, () => session.pendingCount());
  const lastSeq = useSyncExternalStore(subscribe, () => session.lastSeq);
  const peersKey = useSyncExternalStore(subscribe, () =>
    JSON.stringify(session.peers()),
  );
  const peers = useMemo(() => session.peers(), [peersKey, session]);

  const statusLabel = !networkOn
    ? "partitioned (simulated)"
    : status === "online"
      ? synced
        ? "connected"
        : "syncing…"
      : status;
  const statusClass = !networkOn || status === "offline" ? "bad" : status === "online" && synced ? "good" : "warn";

  return (
    <div className="app">
      <header>
        <h1>
          CRDT Editor <span className="docid">#{doc}</span>
        </h1>
        <div className="controls">
          <form
            onSubmit={(e) => {
              e.preventDefault();
              const trimmed = nameDraft.trim();
              if (trimmed && trimmed !== name) {
                window.localStorage.setItem("collab-name", trimmed);
                setName(trimmed);
              }
            }}
          >
            <input
              value={nameDraft}
              onChange={(e) => setNameDraft(e.target.value)}
              maxLength={24}
              aria-label="display name"
            />
          </form>
          <button
            className={networkOn ? "" : "engaged"}
            onClick={() => {
              const next = !networkOn;
              setNetworkOn(next);
              session.setNetworkEnabled(next);
            }}
            title="Simulate a network partition: edits buffer locally and sync on reconnect"
          >
            {networkOn ? "Go offline" : "Reconnect"}
          </button>
        </div>
      </header>

      <div className="statusbar">
        <span className={`dot ${statusClass}`} />
        <span>{statusLabel}</span>
        <span className="sep" />
        <span>{pending === 0 ? "all changes saved" : `${pending} ops awaiting ack`}</span>
        <span className="sep" />
        <span>log seq {lastSeq}</span>
        <span className="sep" />
        <span className="replica" title="replica id">
          {session.replica}
        </span>
      </div>

      <main>
        <Editor session={session} />
        <aside>
          <h2>Editing now</h2>
          <ul className="peers">
            <li>
              <span className="swatch" style={{ background: colorFor(session.replica) }} />
              <span className="peername">{name} (you)</span>
            </li>
            {peers.map((p) => (
              <li key={p.replica}>
                <span className="swatch" style={{ background: colorFor(p.replica) }} />
                <span className="peername">{p.name}</span>
                <span className="cursorpos">@ {p.cursorPos}</span>
              </li>
            ))}
          </ul>
          <p className="hint">
            Share <code>{window.location.origin}/#{doc}</code> to collaborate, or open it in a
            second window. Use “Go offline” in both windows to stage a partition, edit on each
            side, then reconnect and watch the states merge.
          </p>
        </aside>
      </main>
    </div>
  );
}
