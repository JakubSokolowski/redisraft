import * as net from "node:net";
import * as sdk from "@jakubsokolowski/savescum";

const REDIS_NODES = (
  process.env.REDIS_NODES ??
  "redis1:6379,redis2:6379,redis3:6379,redis4:6379,redis5:6379"
)
  .split(",")
  .map((s) => s.trim())
  .filter(Boolean);

const INITIAL_CLUSTER_SIZE = Math.min(
  REDIS_NODES.length,
  Math.max(3, Number(process.env.INITIAL_CLUSTER_SIZE ?? "3"))
);

const WORKER_COUNT = 3;

type RespValue =
  | { kind: "simple"; value: string }
  | { kind: "error"; value: string }
  | { kind: "integer"; value: number }
  | { kind: "bulk"; value: string }
  | { kind: "null" }
  | { kind: "array"; value: RespValue[] }
  | { kind: "malformed"; raw: string };

interface CmdResult {
  ok: boolean;
  reply: RespValue | null;
}

function encodeRespCommand(args: string[]): Buffer {
  const parts: Buffer[] = [Buffer.from(`*${args.length}\r\n`, "utf8")];
  for (const arg of args) {
    const b = Buffer.from(arg, "utf8");
    parts.push(Buffer.from(`$${b.length}\r\n`, "utf8"), b, Buffer.from("\r\n", "utf8"));
  }
  return Buffer.concat(parts);
}

function parseRespAt(buf: Buffer, offset: number): { val: RespValue; next: number } | null {
  if (offset >= buf.length) return null;
  const crlf = buf.indexOf("\r\n", offset);
  if (crlf === -1) return null;

  const prefix = String.fromCharCode(buf[offset]);
  const line = buf.subarray(offset + 1, crlf).toString("utf8");
  const afterLine = crlf + 2;

  if (prefix === "+") return { val: { kind: "simple", value: line }, next: afterLine };
  if (prefix === "-") return { val: { kind: "error", value: line }, next: afterLine };
  if (prefix === ":") {
    const n = Number(line);
    if (!Number.isFinite(n)) {
      return { val: { kind: "malformed", raw: `:${line}` }, next: afterLine };
    }
    return { val: { kind: "integer", value: n }, next: afterLine };
  }
  if (prefix === "$") {
    const len = Number(line);
    if (!Number.isInteger(len) || len < -1) {
      return { val: { kind: "malformed", raw: `$${line}` }, next: afterLine };
    }
    if (len === -1) return { val: { kind: "null" }, next: afterLine };
    const end = afterLine + len + 2;
    if (buf.length < end) return null;
    const val = buf.subarray(afterLine, afterLine + len).toString("utf8");
    return { val: { kind: "bulk", value: val }, next: end };
  }
  if (prefix === "*") {
    const count = Number(line);
    if (!Number.isInteger(count) || count < -1) {
      return { val: { kind: "malformed", raw: `*${line}` }, next: afterLine };
    }
    if (count === -1) return { val: { kind: "null" }, next: afterLine };
    let pos = afterLine;
    const items: RespValue[] = [];
    for (let i = 0; i < count; i++) {
      const parsed = parseRespAt(buf, pos);
      if (!parsed) return null;
      items.push(parsed.val);
      pos = parsed.next;
    }
    return { val: { kind: "array", value: items }, next: pos };
  }
  return { val: { kind: "malformed", raw: `${prefix}${line}` }, next: afterLine };
}

function summarizeResp(v: RespValue | null): string {
  if (!v) return "null_transport";
  if (v.kind === "null") return "nil";
  if (v.kind === "array") return `array(${v.value.length})`;
  if (v.kind === "malformed") return `malformed(${v.raw.slice(0, 40)})`;
  return `${v.kind}(${String(v.value).slice(0, 40)})`;
}

class SimpleRedisClient {
  readonly addr: string;
  readonly serviceName: string;
  readonly host: string;
  readonly port: number;
  private sock: net.Socket | null = null;
  private buf: Buffer = Buffer.alloc(0);
  private connected = false;
  private inFlight: {
    expected: number;
    replies: RespValue[];
    resolve: (r: CmdResult[]) => void;
    timer: ReturnType<typeof setTimeout>;
  } | null = null;
  private chain: Promise<unknown> = Promise.resolve();

  constructor(addr: string) {
    this.addr = addr;
    const [host, portStr] = addr.split(":");
    this.host = host;
    this.serviceName = host.split(".")[0];
    this.port = Number(portStr ?? "6379");
  }

  close(): void {
    this.connected = false;
    if (this.sock) {
      try {
        this.sock.destroy();
      } catch {
        // ignore
      }
      this.sock = null;
    }
    this.buf = Buffer.alloc(0);
    if (this.inFlight) {
      const cur = this.inFlight;
      this.inFlight = null;
      clearTimeout(cur.timer);
      const out: CmdResult[] = cur.replies.map((reply) => ({ ok: true, reply }));
      while (out.length < cur.expected) out.push({ ok: false, reply: null });
      cur.resolve(out);
    }
  }

  private async ensureConnected(timeoutMs: number): Promise<boolean> {
    if (this.connected && this.sock && !this.sock.destroyed) return true;
    this.close();
    return new Promise<boolean>((resolve) => {
      let settled = false;
      const done = (ok: boolean) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        if (!ok) this.close();
        resolve(ok);
      };
      const timer = setTimeout(() => done(false), timeoutMs);
      const sock = net.createConnection({ host: this.host, port: this.port });
      this.sock = sock;
      this.buf = Buffer.alloc(0);
      sock.on("connect", () => {
        this.connected = true;
        done(true);
      });
      sock.on("error", () => done(false));
      sock.on("close", () => {
        if (!settled) done(false);
        else this.close();
      });
      sock.on("data", (chunk: Buffer) => {
        this.buf = Buffer.concat([this.buf, chunk]);
        this.tryDispatch();
      });
    });
  }

  private tryDispatch(): void {
    while (this.inFlight) {
      const parsed = parseRespAt(this.buf, 0);
      if (!parsed) return;
      this.buf = this.buf.subarray(parsed.next);
      const cur = this.inFlight;
      cur.replies.push(parsed.val);
      if (parsed.val.kind === "malformed") {
        this.inFlight = null;
        clearTimeout(cur.timer);
        this.close();
        const out: CmdResult[] = cur.replies.map((reply) => ({ ok: true, reply }));
        while (out.length < cur.expected) out.push({ ok: false, reply: null });
        cur.resolve(out);
        return;
      }
      if (cur.replies.length >= cur.expected) {
        this.inFlight = null;
        clearTimeout(cur.timer);
        cur.resolve(cur.replies.map((reply) => ({ ok: true, reply })));
      }
    }
  }

  private async execBatchOnce(cmds: string[][], timeoutMs: number): Promise<CmdResult[]> {
    if (cmds.length === 0) return [];
    const ok = await this.ensureConnected(Math.min(timeoutMs, 400));
    if (!ok || !this.sock || this.sock.destroyed) {
      return cmds.map(() => ({ ok: false, reply: null }));
    }
    if (this.buf.length > 0) {
      this.close();
      const ok2 = await this.ensureConnected(Math.min(timeoutMs, 400));
      if (!ok2 || !this.sock || this.sock.destroyed) {
        return cmds.map(() => ({ ok: false, reply: null }));
      }
    }
    const wire = Buffer.concat(cmds.map((args) => encodeRespCommand(args)));
    return new Promise<CmdResult[]>((resolve) => {
      const timer = setTimeout(() => {
        if (this.inFlight) {
          const cur = this.inFlight;
          this.inFlight = null;
          this.close();
          const out: CmdResult[] = cur.replies.map((reply) => ({ ok: true, reply }));
          while (out.length < cur.expected) out.push({ ok: false, reply: null });
          resolve(out);
        }
      }, timeoutMs);
      this.inFlight = { expected: cmds.length, replies: [], resolve, timer };
      try {
        this.sock!.write(wire);
      } catch {
        clearTimeout(timer);
        this.inFlight = null;
        this.close();
        resolve(cmds.map(() => ({ ok: false, reply: null })));
      }
    });
  }

  private async execOnce(args: string[], timeoutMs: number): Promise<CmdResult> {
    const res = await this.execBatchOnce([args], timeoutMs);
    return res[0] ?? { ok: false, reply: null };
  }

  command(args: string[], timeoutMs = 1200): Promise<CmdResult> {
    const p = this.chain.then(() => this.execOnce(args, timeoutMs));
    this.chain = p.catch(() => {});
    return p;
  }

  pipeline(cmds: string[][], timeoutMs = 1200): Promise<CmdResult[]> {
    const p = this.chain.then(() => this.execBatchOnce(cmds, timeoutMs));
    this.chain = p.catch(() => {});
    return p;
  }

  async session<T>(
    fn: (send: (args: string[], timeoutMs?: number) => Promise<CmdResult>) => Promise<T>
  ): Promise<T> {
    let result!: T;
    const p = this.chain.then(async () => {
      result = await fn((args, timeoutMs = 1200) => this.execOnce(args, timeoutMs));
    });
    this.chain = p.catch(() => {});
    await p;
    return result;
  }
}

const clients = REDIS_NODES.map((addr) => new SimpleRedisClient(addr));
const txnClients = REDIS_NODES.map((addr) => new SimpleRedisClient(addr));
// Persistent client pool per node (models real pooled/pipelined Redis clients)
const burstPools = REDIS_NODES.map((addr) =>
  Array.from({ length: 4 }, () => new SimpleRedisClient(addr))
);
// Track which node indices are believed to be in the Raft cluster (vs standby)
const activeMemberIndices = new Set<number>(
  Array.from({ length: INITIAL_CLUSTER_SIZE }, (_, i) => i)
);

interface RaftInfo {
  nodeId: number;
  state: string;
  role: string;
  leaderId: number;
  currentTerm: number;
  numNodes: number;
  numVotingNodes: number;
}

function parseRaftInfo(raw: string): RaftInfo {
  const map = new Map<string, string>();
  for (const line of raw.split(/\r?\n/)) {
    const idx = line.indexOf(":");
    if (idx > 0 && !line.startsWith("#")) {
      map.set(line.slice(0, idx).trim(), line.slice(idx + 1).trim());
    }
  }
  return {
    nodeId: Number(map.get("node_id") ?? "0"),
    state: map.get("state") ?? "",
    role: map.get("role") ?? "",
    leaderId: Number(map.get("leader_id") ?? "-1"),
    currentTerm: Number(map.get("current_term") ?? "0"),
    numNodes: Number(map.get("num_nodes") ?? "0"),
    numVotingNodes: Number(map.get("num_voting_nodes") ?? "0"),
  };
}

async function getRaftInfo(client: SimpleRedisClient, timeoutMs = 800): Promise<RaftInfo | null> {
  const r = await client.command(["RAFT.INFO"], timeoutMs);
  if (!r.ok || !r.reply) return null;
  if (r.reply.kind !== "bulk" && r.reply.kind !== "simple") return null;
  return parseRaftInfo(r.reply.value);
}

async function dumpDiag(tag: string): Promise<void> {
  for (const c of clients) {
    const info = await getRaftInfo(c, 500);
    if (!info) {
      console.error(`DIAG_RR[${tag}] ${c.addr} unreachable`);
    } else {
      console.error(
        `DIAG_RR[${tag}] ${c.addr} id=${info.nodeId} state=${info.state} role=${info.role} leader=${info.leaderId} term=${info.currentTerm} voting=${info.numVotingNodes}`
      );
    }
  }
}

async function waitForClusterReady(): Promise<void> {
  console.log(
    `driver: waiting for ${REDIS_NODES.length}-node pool (initial cluster=${INITIAL_CLUSTER_SIZE})`
  );
  for (let attempt = 1; attempt <= 200; attempt++) {
    let up = 0;
    for (const c of clients) {
      const r = await c.command(["PING"], 500);
      if (r.ok && r.reply?.kind === "simple" && r.reply.value === "PONG") up += 1;
    }
    if (up === clients.length) {
      console.log(`driver: all ${clients.length} redis nodes responding to PING attempt=${attempt}`);
      break;
    }
    if (attempt === 200) throw new Error("timed out waiting for redis nodes PING");
    await Bun.sleep(100);
  }

  const info1 = await getRaftInfo(clients[0], 1000);
  if (info1 && info1.state === "uninitialized") {
    const initRes = await clients[0].command(["RAFT.CLUSTER", "INIT"], 2000);
    console.log(`driver: RAFT.CLUSTER INIT on ${clients[0].addr} -> ${summarizeResp(initRes.reply)}`);
  }

  for (let attempt = 1; attempt <= 150; attempt++) {
    const info = await getRaftInfo(clients[0], 800);
    if (info && info.state === "up" && info.role === "leader") break;
    if (attempt === 150) throw new Error("timed out waiting for redis1 leader");
    await Bun.sleep(100);
  }

  for (let i = 1; i < INITIAL_CLUSTER_SIZE; i++) {
    const info = await getRaftInfo(clients[i], 800);
    if (info && info.state === "uninitialized") {
      const joinRes = await clients[i].command(["RAFT.CLUSTER", "JOIN", REDIS_NODES[0]], 2000);
      console.log(`driver: RAFT.CLUSTER JOIN on ${clients[i].addr} -> ${summarizeResp(joinRes.reply)}`);
    }
  }

  for (let attempt = 1; attempt <= 200; attempt++) {
    let leaders = 0;
    let ready = 0;
    for (let i = 0; i < INITIAL_CLUSTER_SIZE; i++) {
      const info = await getRaftInfo(clients[i], 800);
      if (info && info.state === "up" && info.numVotingNodes >= INITIAL_CLUSTER_SIZE) {
        ready += 1;
        if (info.role === "leader") leaders += 1;
      }
    }
    if (ready === INITIAL_CLUSTER_SIZE && leaders === 1) {
      const w = await clients[0].command(["SET", "_init_probe", "ok"], 1500);
      if (w.ok && w.reply?.kind === "simple" && w.reply.value === "OK") {
        console.log(
          `driver: ${INITIAL_CLUSTER_SIZE}-node cluster healthy (+ ${clients.length - INITIAL_CLUSTER_SIZE} standby) attempt=${attempt}`
        );
        return;
      }
    }
    await Bun.sleep(100);
  }
  throw new Error("timed out waiting for Redis-Raft cluster formation");
}

await waitForClusterReady();

const prepared = await sdk.prepareWorkload({ defaultEngine: "swarm" });
sdk.setupComplete();
await sdk.flush();
console.log(
  `driver: setup_complete sent, starting Redis-Raft ${REDIS_NODES.length}-node pool ${prepared.engine} workload`
);

// --- Ground truth trackers ---

interface KvRecord {
  key: string;
  ackedVer: number;
  ackedVal: string;
  clean: boolean;
}
let kvCounter = 0;
const workerKv: KvRecord[] = Array.from({ length: WORKER_COUNT + 1 }, (_, i) => ({
  key: `kv_w${i}_${++kvCounter}`,
  ackedVer: 0,
  ackedVal: "",
  clean: true,
}));
const ackedKvMap = new Map<string, KvRecord>();

interface ListTracker {
  key: string;
  ackedTokens: string[];
  maybeTokens: Set<string>;
}
const workerLists: ListTracker[] = Array.from({ length: WORKER_COUNT + 1 }, (_, i) => ({
  key: `list_w${i}`,
  ackedTokens: [],
  maybeTokens: new Set<string>(),
}));
let listSeq = 0;

const workerCounters = Array.from({ length: WORKER_COUNT + 1 }, (_, i) => ({
  key: `ctr_w${i}`,
  ackedVal: 0,
}));

interface TxnRecord {
  listKey: string;
  ctrKey: string;
  token: string;
  expectedCtr: number;
}
const ackedTxns: TxnRecord[] = [];
// Tokens whose writes received a definite server error reply (e.g. -ERR NOLEADER) or confirmed DISCARD
const abortedListTokensByKey = new Map<string, Map<string, string>>();
function isDefiniteAbortError(msg: string): boolean {
  const upper = msg.toUpperCase();
  if (upper.includes("TIMEOUT") || upper.includes("TIMED OUT")) return false;
  return true;
}

function recordAbortedListToken(key: string, tok: string, reason: string): void {
  if (!isDefiniteAbortError(reason)) return;
  let m = abortedListTokensByKey.get(key);
  if (!m) {
    m = new Map<string, string>();
    abortedListTokensByKey.set(key, m);
  }
  m.set(tok, reason);
}
let txnSeq = 0;
let setnxSlot = 0;
const leadersByTerm = new Map<number, Set<number>>();
let membershipBusy = false;

function pickActiveClient(): SimpleRedisClient {
  const idxs = Array.from(activeMemberIndices);
  if (idxs.length === 0) return sdk.randomChoice(clients);
  return clients[sdk.randomChoice(idxs)];
}

function pickActiveTxnClient(): SimpleRedisClient {
  const idxs = Array.from(activeMemberIndices);
  if (idxs.length === 0) return sdk.randomChoice(txnClients);
  return txnClients[sdk.randomChoice(idxs)];
}

function isErrorReply(r: CmdResult): boolean {
  return Boolean(r.ok && r.reply && r.reply.kind === "error");
}

async function quorumBarrier(): Promise<number | null> {
  for (let i = 0; i < clients.length; i++) {
    const c = pickActiveClient();
    const r = await c.command(["INCR", "_barrier"], 1500);
    if (r.ok && r.reply?.kind === "integer") return r.reply.value;
  }
  return null;
}

// --- Operations ---

async function opKvWrite(workerId: number): Promise<void> {
  const rec = workerKv[workerId];
  const nextVer = rec.ackedVer + 1;
  const val = `v${nextVer}_${workerId}_${sdk.randomU32().toString(16)}`;
  const client = pickActiveClient();
  const r = await client.command(["SET", rec.key, val], 1200);
  if (!r.ok || !r.reply || r.reply.kind === "error") {
    const existing = ackedKvMap.get(rec.key);
    if (existing) existing.clean = false;
    workerKv[workerId] = {
      key: `kv_w${workerId}_${++kvCounter}`,
      ackedVer: 0,
      ackedVal: "",
      clean: true,
    };
    sdk.reachable("kv_write_failed");
    return;
  }
  const okType = r.reply.kind === "simple" && r.reply.value === "OK";
  sdk.always("rr_set_reply_type", okType, `key=${rec.key}_got=${summarizeResp(r.reply)}_node=${client.addr}`);
  if (!okType) {
    console.error(`DEFECT rr_set_reply_type key=${rec.key} got=${summarizeResp(r.reply)} node=${client.addr}`);
    await dumpDiag("set_reply_type");
    await sdk.flush();
    return;
  }
  rec.ackedVer = nextVer;
  rec.ackedVal = val;
  ackedKvMap.set(rec.key, { ...rec });
  sdk.reachable("kv_write_acked");
  sdk.explore("kv_acked_count", String(Math.min(40, ackedKvMap.size)));
}

async function opListAppend(workerId: number): Promise<void> {
  const tracker = workerLists[workerId];
  const tok = `t${++listSeq}_w${workerId}_${sdk.randomU32().toString(16)}`;
  const client = pickActiveClient();
  const r = await client.command(["RPUSH", tracker.key, tok], 1200);
  if (!r.ok || !r.reply || r.reply.kind === "error") {
    if (r.ok && r.reply?.kind === "error") {
      // Definite server rejection (not a timeout/disconnect): token must not become visible
      recordAbortedListToken(tracker.key, tok, `rpush_err:${r.reply.value.slice(0, 40)}`);
      sdk.reachable("list_append_rejected");
    } else {
      tracker.maybeTokens.add(tok);
    }
    sdk.reachable("list_append_failed");
    return;
  }
  const okType = r.reply.kind === "integer" && r.reply.value >= 1;
  sdk.always("rr_rpush_reply_type", okType, `key=${tracker.key}_got=${summarizeResp(r.reply)}_node=${client.addr}`);
  if (!okType) {
    console.error(`DEFECT rr_rpush_reply_type key=${tracker.key} got=${summarizeResp(r.reply)} node=${client.addr}`);
    await dumpDiag("rpush_reply_type");
    await sdk.flush();
    return;
  }
  tracker.ackedTokens.push(tok);
  sdk.reachable("list_append_acked");
  sdk.explore("list_len", String(Math.min(40, tracker.ackedTokens.length)));
}

async function opCounterIncr(workerId: number): Promise<void> {
  const ctr = workerCounters[workerId];
  const client = pickActiveClient();
  const r = await client.command(["INCR", ctr.key], 1200);
  if (!r.ok || !r.reply || r.reply.kind === "error") {
    sdk.reachable("incr_failed");
    return;
  }
  const okType = r.reply.kind === "integer" && r.reply.value >= 1;
  sdk.always("rr_incr_reply_type", okType, `key=${ctr.key}_got=${summarizeResp(r.reply)}_node=${client.addr}`);
  if (!okType) {
    console.error(`DEFECT rr_incr_reply_type key=${ctr.key} got=${summarizeResp(r.reply)} node=${client.addr}`);
    await dumpDiag("incr_reply_type");
    await sdk.flush();
    return;
  }
  const mono = r.reply.value > ctr.ackedVal;
  sdk.always("rr_incr_monotonic", mono, `key=${ctr.key}_prev=${ctr.ackedVal}_got=${r.reply.value}_node=${client.addr}`);
  if (!mono) {
    console.error(`DEFECT rr_incr_monotonic key=${ctr.key} prev=${ctr.ackedVal} got=${r.reply.value} node=${client.addr}`);
    await dumpDiag("incr_mono");
    await sdk.flush();
  }
  if (r.reply.value > ctr.ackedVal) ctr.ackedVal = r.reply.value;
  sdk.reachable("incr_acked");
}

async function opMultiTxn(workerId: number): Promise<void> {
  const client = pickActiveTxnClient();
  const listKey = `txlist_${workerId}`;
  const ctrKey = `txctr_${workerId}`;
  const tok = `tx${++txnSeq}_w${workerId}_${sdk.randomU32().toString(16)}`;
  const doDiscard = sdk.randomInt(3) === 0;

  await client.session(async (send) => {
    const m = await send(["MULTI"], 1000);
    if (!m.ok || !m.reply || m.reply.kind !== "simple" || m.reply.value !== "OK") {
      client.close();
      return;
    }
    const q1 = await send(["RPUSH", listKey, tok], 1000);
    if (!q1.ok || !q1.reply || q1.reply.kind !== "simple" || q1.reply.value !== "QUEUED") {
      await send(["DISCARD"], 600);
      return;
    }
    const q2 = await send(["INCR", ctrKey], 1000);
    if (!q2.ok || !q2.reply || q2.reply.kind !== "simple" || q2.reply.value !== "QUEUED") {
      await send(["DISCARD"], 600);
      return;
    }

    if (doDiscard) {
      const d = await send(["DISCARD"], 1000);
      if (d.ok && d.reply) {
        if (d.reply.kind === "simple" && d.reply.value === "OK") {
          recordAbortedListToken(listKey, tok, "discarded");
        }
        const probe = await send(["GET", ctrKey], 1000);
        if (probe.ok && probe.reply) {
          const notStuck = !(probe.reply.kind === "simple" && probe.reply.value === "QUEUED");
          sdk.always(
            "rr_multi_no_stuck_state",
            notStuck,
            `after=DISCARD_d=${summarizeResp(d.reply)}_probe=${summarizeResp(probe.reply)}_node=${client.addr}`
          );
          if (!notStuck) {
            console.error(
              `DEFECT rr_multi_no_stuck_state after DISCARD(${summarizeResp(d.reply)}) follow-up GET returned QUEUED on ${client.addr}`
            );
            await dumpDiag("multi_stuck_discard");
            await sdk.flush();
            client.close();
          } else {
            sdk.reachable("multi_discard_clean");
          }
        }
      }
      return;
    }

    const ex = await send(["EXEC"], 1200);
    if (!ex.ok || !ex.reply) return;
    if (ex.reply.kind === "error") {
      const probe = await send(["GET", ctrKey], 1000);
      if (probe.ok && probe.reply) {
        const notStuck = !(probe.reply.kind === "simple" && probe.reply.value === "QUEUED");
        sdk.always(
          "rr_multi_no_stuck_state",
          notStuck,
          `after=EXEC_ERR_e=${summarizeResp(ex.reply)}_probe=${summarizeResp(probe.reply)}_node=${client.addr}`
        );
        if (!notStuck) {
          console.error(
            `DEFECT rr_multi_no_stuck_state after EXEC error(${summarizeResp(ex.reply)}) follow-up GET returned QUEUED on ${client.addr}`
          );
          await dumpDiag("multi_stuck_exec_err");
          await sdk.flush();
          client.close();
        }
      }
      return;
    }
    if (ex.reply.kind === "null") return;
    const validExec =
      ex.reply.kind === "array" &&
      ex.reply.value.length === 2 &&
      ex.reply.value[0].kind === "integer" &&
      ex.reply.value[1].kind === "integer";
    sdk.always("rr_exec_reply_valid", validExec, `got=${summarizeResp(ex.reply)}_node=${client.addr}`);
    if (!validExec) {
      console.error(`DEFECT rr_exec_reply_valid got=${summarizeResp(ex.reply)} node=${client.addr}`);
      await dumpDiag("exec_reply_invalid");
      await sdk.flush();
      client.close();
      return;
    }
    const expectedCtr = (ex.reply.value[1] as { kind: "integer"; value: number }).value;
    ackedTxns.push({ listKey, ctrKey, token: tok, expectedCtr });
    sdk.reachable("multi_exec_acked");
  });
}

// Concurrent pipelined & transaction burst against a persistent follower pool
async function opProxyBurst(): Promise<void> {
  let targetIdx = -1;
  for (const idx of activeMemberIndices) {
    const info = await getRaftInfo(clients[idx], 400);
    if (info && info.state === "up" && info.role === "follower") {
      targetIdx = idx;
      break;
    }
  }
  if (targetIdx < 0) {
    const idxs = Array.from(activeMemberIndices);
    targetIdx = idxs.length > 0 ? sdk.randomChoice(idxs) : 0;
  }
  const targetAddr = clients[targetIdx].addr;
  const burstClients = burstPools[targetIdx];

  await Promise.all([
    // Socket 0: pipelined LRANGE + GET batch expecting array then bulk/null
    (async () => {
      const [r1, r2] = await burstClients[0].pipeline(
        [
          ["LRANGE", "proxy_list", "0", "-1"],
          ["GET", "proxy_ctr"],
        ],
        1000
      );
      if (r1?.ok && r1.reply && !isErrorReply(r1)) {
        const valid =
          r1.reply.kind === "array" && r1.reply.value.every((el) => el.kind === "bulk");
        sdk.always("rr_lrange_reply_type", valid, `key=proxy_list_got=${summarizeResp(r1.reply)}_node=${targetAddr}`);
        if (!valid) {
          console.error(`DEFECT rr_lrange_reply_type burst got=${summarizeResp(r1.reply)} node=${targetAddr}`);
          await dumpDiag("proxy_burst_lrange");
          await sdk.flush();
        }
      }
      if (r2?.ok && r2.reply && !isErrorReply(r2)) {
        const valid = r2.reply.kind === "bulk" || r2.reply.kind === "null";
        sdk.always("rr_kv_reply_type", valid, `key=proxy_ctr_got=${summarizeResp(r2.reply)}_node=${targetAddr}`);
        if (!valid) {
          console.error(`DEFECT rr_kv_reply_type burst got=${summarizeResp(r2.reply)} node=${targetAddr}`);
          await dumpDiag("proxy_burst_get");
          await sdk.flush();
        }
      }
    })(),
    // Socket 1: pipelined RPUSH + INCR expecting integer replies
    (async () => {
      const tok = `pb_${sdk.randomU32().toString(16)}`;
      const [r1, r2] = await burstClients[1].pipeline(
        [
          ["RPUSH", "proxy_list", tok],
          ["INCR", "proxy_ctr"],
        ],
        1000
      );
      if (r1?.ok && r1.reply) {
        if (r1.reply.kind === "error") {
          recordAbortedListToken("proxy_list", tok, `burst_rpush_err:${r1.reply.value.slice(0, 40)}`);
        } else {
          const valid = r1.reply.kind === "integer" && r1.reply.value >= 1;
          sdk.always("rr_rpush_reply_type", valid, `key=proxy_list_got=${summarizeResp(r1.reply)}_node=${targetAddr}`);
          if (!valid) {
            console.error(`DEFECT rr_rpush_reply_type burst got=${summarizeResp(r1.reply)} node=${targetAddr}`);
            await dumpDiag("proxy_burst_rpush");
            await sdk.flush();
          }
        }
      }
      if (r2?.ok && r2.reply && !isErrorReply(r2)) {
        const valid = r2.reply.kind === "integer" && r2.reply.value >= 1;
        sdk.always("rr_incr_reply_type", valid, `key=proxy_ctr_got=${summarizeResp(r2.reply)}_node=${targetAddr}`);
      }
    })(),
    // Socket 2: persistent MULTI + RPUSH + DISCARD + GET (keeps socket open across errors)
    (async () => {
      await burstClients[2].session(async (send) => {
        const m = await send(["MULTI"], 800);
        if (!m.ok || m.reply?.kind !== "simple" || m.reply.value !== "OK") return;
        const discTok = `disc_${sdk.randomU32().toString(16)}`;
        const q = await send(["RPUSH", "proxy_list", discTok], 800);
        if (!q.ok || q.reply?.kind !== "simple" || q.reply.value !== "QUEUED") {
          await send(["DISCARD"], 600);
          return;
        }
        const d = await send(["DISCARD"], 800);
        if (d.ok && d.reply) {
          if (d.reply.kind === "simple" && d.reply.value === "OK") {
            recordAbortedListToken("proxy_list", discTok, "burst_discarded");
          }
          const probe = await send(["GET", "_init_probe"], 800);
          if (probe.ok && probe.reply) {
            const notStuck = !(probe.reply.kind === "simple" && probe.reply.value === "QUEUED");
            sdk.always(
              "rr_multi_no_stuck_state",
              notStuck,
              `after=BURST_DISCARD_d=${summarizeResp(d.reply)}_probe=${summarizeResp(probe.reply)}_node=${targetAddr}`
            );
            if (!notStuck) {
              console.error(
                `DEFECT rr_multi_no_stuck_state burst DISCARD(${summarizeResp(d.reply)}) -> QUEUED on ${targetAddr}`
              );
              await dumpDiag("proxy_burst_stuck");
              await sdk.flush();
              burstClients[2].close();
            }
          }
        }
      });
    })(),
    // Socket 3: persistent MULTI + INCR + EXEC expecting array[1] integer
    (async () => {
      await burstClients[3].session(async (send) => {
        const m = await send(["MULTI"], 800);
        if (!m.ok || m.reply?.kind !== "simple" || m.reply.value !== "OK") return;
        const q = await send(["INCR", "proxy_ctr"], 800);
        if (!q.ok || q.reply?.kind !== "simple" || q.reply.value !== "QUEUED") {
          await send(["DISCARD"], 600);
          return;
        }
        const ex = await send(["EXEC"], 1000);
        if (ex.ok && ex.reply && ex.reply.kind !== "error" && ex.reply.kind !== "null") {
          const valid =
            ex.reply.kind === "array" &&
            ex.reply.value.length === 1 &&
            ex.reply.value[0].kind === "integer";
          sdk.always("rr_exec_reply_valid", valid, `burst_got=${summarizeResp(ex.reply)}_node=${targetAddr}`);
          if (!valid) {
            console.error(`DEFECT rr_exec_reply_valid burst got=${summarizeResp(ex.reply)} node=${targetAddr}`);
            await dumpDiag("proxy_burst_exec");
            await sdk.flush();
          }
        }
      });
    })(),
  ]);
  sdk.reachable("proxy_burst_done");
}

// Dynamic Raft membership churn: ADD standby nodes and REMOVE + wipeRestart non-leader nodes
async function opMembershipChurn(): Promise<void> {
  if (membershipBusy || clients.length <= 3) return;
  membershipBusy = true;
  try {
    let leader: { idx: number; client: SimpleRedisClient; info: RaftInfo } | null = null;
    const followers: Array<{ idx: number; client: SimpleRedisClient; info: RaftInfo }> = [];
    const standbys: Array<{ idx: number; client: SimpleRedisClient; info: RaftInfo }> = [];

    for (let i = 0; i < clients.length; i++) {
      const info = await getRaftInfo(clients[i], 500);
      if (!info) continue;
      if (info.state === "uninitialized") {
        activeMemberIndices.delete(i);
        standbys.push({ idx: i, client: clients[i], info });
      } else if (info.state === "up") {
        activeMemberIndices.add(i);
        if (info.role === "leader") {
          leader = { idx: i, client: clients[i], info };
        } else {
          followers.push({ idx: i, client: clients[i], info });
        }
      }
    }

    if (!leader) return;
    const liveClusterCount = 1 + followers.length;

    // Prefer joining when below 4 members, or 50% chance when standby exists
    const shouldJoin =
      standbys.length > 0 && (liveClusterCount <= 3 || sdk.randomInt(2) === 0);

    if (shouldJoin) {
      const target = sdk.randomChoice(standbys);
      const res = await target.client.command(["RAFT.CLUSTER", "JOIN", leader.client.addr], 2000);
      sdk.reachable("membership_join_requested");
      if (res.ok && res.reply?.kind === "simple" && res.reply.value === "OK") {
        activeMemberIndices.add(target.idx);
        sdk.reachable("membership_join_acked");
        sdk.explore("cluster_membership", `join_${target.client.serviceName}`);
      }
      return;
    }

    // Remove a follower only when >= 4 live nodes so removing 1 keeps >= 3 for quorum
    if (liveClusterCount >= 4 && followers.length >= 2) {
      const victim = sdk.randomChoice(followers);
      if (victim.info.nodeId <= 0) return;
      const rem = await leader.client.command(
        ["RAFT.NODE", "REMOVE", String(victim.info.nodeId)],
        2000
      );
      if (rem.ok && rem.reply?.kind === "simple" && rem.reply.value === "OK") {
        activeMemberIndices.delete(victim.idx);
        sdk.reachable("membership_remove_acked");
        sdk.explore("cluster_membership", `remove_${victim.client.serviceName}`);

        // Give the cluster a beat to replicate REMOVE_NODE, then wipe & restart the removed node
        // back to a pristine uninitialized state so it can rejoin cleanly later.
        await Bun.sleep(200);
        victim.client.close();
        txnClients[victim.idx].close();
        for (const bc of burstPools[victim.idx]) bc.close();
        const wiped = await sdk.wipeRestart(victim.client.serviceName);
        sdk.always(
          "rr_wipe_restart_ok",
          wiped,
          `service=${victim.client.serviceName}_nodeId=${victim.info.nodeId}`
        );
        if (wiped) {
          sdk.reachable("membership_wipe_restart_ok");
          // Wait briefly for the freshly wiped container to bind port 6379 and confirm clean state
          for (let attempt = 0; attempt < 25; attempt++) {
            await Bun.sleep(80);
            const postInfo = await getRaftInfo(victim.client, 400);
            if (postInfo) {
              const isClean = postInfo.state === "uninitialized";
              sdk.always(
                "rr_wipe_restart_clean_state",
                isClean,
                `service=${victim.client.serviceName}_state=${postInfo.state}`
              );
              if (isClean) {
                sdk.reachable("membership_wipe_verified_clean");
              }
              break;
            }
          }
        }
      }
    }
  } finally {
    membershipBusy = false;
  }
}

async function opSetNxRace(): Promise<void> {
  const slot = ++setnxSlot;
  const key = `nx_${slot}`;
  const c1 = pickActiveClient();
  const c2 = pickActiveClient();
  const [r1, r2] = await Promise.all([
    c1.command(["SET", key, "w1", "NX"], 1000),
    c2.command(["SET", key, "w2", "NX"], 1000),
  ]);
  const w1 = Boolean(r1.ok && r1.reply?.kind === "simple" && r1.reply.value === "OK");
  const w2 = Boolean(r2.ok && r2.reply?.kind === "simple" && r2.reply.value === "OK");
  const ok = !(w1 && w2);
  sdk.always("rr_setnx_mutual_exclusion", ok, `slot=${slot}_n1=${c1.addr}_n2=${c2.addr}`);
  if (!ok) {
    console.error(`DEFECT rr_setnx_mutual_exclusion slot=${slot} both SET NX succeeded!`);
    await dumpDiag(`setnx_${slot}`);
    await sdk.flush();
  }
  if (w1 || w2) sdk.reachable("setnx_winner");
}

async function opChurnWrite(): Promise<void> {
  const idx = sdk.randomInt(16);
  const payload = `c_${sdk.randomU32().toString(16)}_` + "Z".repeat(4096);
  const r = await pickActiveClient().command(["SET", `churn_${idx}`, payload], 1000);
  if (r.ok && r.reply?.kind === "simple" && r.reply.value === "OK") {
    sdk.reachable("churn_write_acked");
  }
}

async function opVerify(): Promise<void> {
  const client = pickActiveClient();

  if (ackedKvMap.size > 0) {
    const keys = Array.from(ackedKvMap.keys());
    const key = keys[sdk.randomInt(keys.length)];
    const exp = ackedKvMap.get(key)!;
    const minVer = exp.ackedVer;
    const r = await client.command(["GET", key], 1200);
    if (r.ok && r.reply && !isErrorReply(r)) {
      const validType = r.reply.kind === "bulk" || r.reply.kind === "null";
      sdk.always("rr_kv_reply_type", validType, `key=${key}_got=${summarizeResp(r.reply)}_node=${client.addr}`);
      if (!validType) {
        console.error(`DEFECT rr_kv_reply_type key=${key} got=${summarizeResp(r.reply)} node=${client.addr}`);
        await dumpDiag("kv_reply_type");
        await sdk.flush();
      } else {
        const gotVer =
          r.reply.kind === "bulk" ? Number(r.reply.value.split("_")[0]?.slice(1) ?? "-1") : 0;
        const staleOrMissing =
          r.reply.kind === "null" || !Number.isFinite(gotVer) || gotVer < minVer;
        if (staleOrMissing) {
          sdk.always(
            "rr_quorum_read_no_stale",
            false,
            `key=${key}_minVer=${minVer}_got=${summarizeResp(r.reply)}_node=${client.addr}`
          );
          console.error(
            `DEFECT rr_quorum_read_no_stale key=${key} minVer=${minVer} got=${summarizeResp(r.reply)} node=${client.addr}`
          );
          await dumpDiag(`kv_stale_${key}`);
          await sdk.flush();

          const barrier = await quorumBarrier();
          if (barrier !== null) {
            const r2 = await pickActiveClient().command(["GET", key], 1200);
            if (r2.ok && r2.reply && (r2.reply.kind === "bulk" || r2.reply.kind === "null")) {
              const gotVer2 =
                r2.reply.kind === "bulk" ? Number(r2.reply.value.split("_")[0]?.slice(1) ?? "-1") : 0;
              const lost = r2.reply.kind === "null" || !Number.isFinite(gotVer2) || gotVer2 < minVer;
              sdk.always(
                "rr_kv_durable",
                !lost,
                `key=${key}_minVer=${minVer}_got2=${summarizeResp(r2.reply)}_barrier=${barrier}`
              );
              if (lost) {
                console.error(
                  `DEFECT rr_kv_durable key=${key} minVer=${minVer} got2=${summarizeResp(r2.reply)} after barrier=${barrier}`
                );
                await dumpDiag(`kv_lost_${key}`);
                await sdk.flush();
              }
            }
          }
        } else {
          sdk.always("rr_quorum_read_no_stale", true);
          sdk.always("rr_kv_durable", true);
          sdk.reachable("kv_verified");
        }
      }
    }
  }

  const nonEmptyLists = workerLists.filter((l) => l.ackedTokens.length > 0);
  if (nonEmptyLists.length > 0) {
    const tracker = nonEmptyLists[sdk.randomInt(nonEmptyLists.length)];
    const expectedBeforeRead = [...tracker.ackedTokens];
    const r = await client.command(["LRANGE", tracker.key, "0", "-1"], 1200);
    if (r.ok && r.reply && !isErrorReply(r)) {
      const validType =
        r.reply.kind === "array" && r.reply.value.every((el) => el.kind === "bulk");
      sdk.always("rr_lrange_reply_type", validType, `key=${tracker.key}_got=${summarizeResp(r.reply)}_node=${client.addr}`);
      if (!validType) {
        console.error(`DEFECT rr_lrange_reply_type key=${tracker.key} got=${summarizeResp(r.reply)} node=${client.addr}`);
        await dumpDiag("lrange_reply_type");
        await sdk.flush();
      } else {
        const elems = (r.reply.value as Array<{ kind: "bulk"; value: string }>).map((e) => e.value);
        const seen = new Set<string>();
        let dupTok: string | null = null;
        for (const el of elems) {
          if (seen.has(el)) {
            dupTok = el;
            break;
          }
          seen.add(el);
        }
        sdk.always("rr_list_no_duplicate", dupTok === null, `key=${tracker.key}_dup=${dupTok ?? "none"}`);
        if (dupTok !== null) {
          console.error(`DEFECT rr_list_no_duplicate key=${tracker.key} duplicate=${dupTok} node=${client.addr}`);
          await dumpDiag("list_dup");
          await sdk.flush();
        }

        let lastIdx = -1;
        let orderOk = true;
        let missingTok: string | null = null;
        for (const tok of expectedBeforeRead) {
          const idx = elems.indexOf(tok);
          if (idx === -1) {
            if (missingTok === null) missingTok = tok;
          } else {
            if (idx < lastIdx) orderOk = false;
            lastIdx = idx;
          }
        }
        sdk.always("rr_list_order_preserved", orderOk, `key=${tracker.key}_node=${client.addr}`);
        if (!orderOk) {
          console.error(`DEFECT rr_list_order_preserved key=${tracker.key} out of order on ${client.addr}`);
          await dumpDiag("list_order");
          await sdk.flush();
        }

        if (missingTok !== null) {
          sdk.always(
            "rr_quorum_read_no_stale",
            false,
            `list=${tracker.key}_missing=${missingTok}_len=${elems.length}_node=${client.addr}`
          );
          console.error(
            `DEFECT rr_quorum_read_no_stale list=${tracker.key} missing=${missingTok} len=${elems.length} node=${client.addr}`
          );
          await dumpDiag("list_stale");
          await sdk.flush();

          const barrier = await quorumBarrier();
          if (barrier !== null) {
            const r2 = await pickActiveClient().command(["LRANGE", tracker.key, "0", "-1"], 1200);
            if (r2.ok && r2.reply?.kind === "array") {
              const elems2 = r2.reply.value
                .filter((e): e is { kind: "bulk"; value: string } => e.kind === "bulk")
                .map((e) => e.value);
              const stillMissing = !elems2.includes(missingTok);
              sdk.always(
                "rr_list_append_durable",
                !stillMissing,
                `list=${tracker.key}_missing=${missingTok}_barrier=${barrier}`
              );
              if (stillMissing) {
                console.error(
                  `DEFECT rr_list_append_durable list=${tracker.key} token=${missingTok} lost after barrier=${barrier}`
                );
                await dumpDiag("list_lost");
                await sdk.flush();
              }
            }
          }
        } else {
          sdk.always("rr_list_append_durable", true);
          sdk.reachable("list_verified");
        }
      }
    }
  }

  const activeCtrs = workerCounters.filter((c) => c.ackedVal > 0);
  if (activeCtrs.length > 0) {
    const ctr = activeCtrs[sdk.randomInt(activeCtrs.length)];
    const minVal = ctr.ackedVal;
    const r = await client.command(["GET", ctr.key], 1200);
    if (r.ok && r.reply && !isErrorReply(r) && (r.reply.kind === "bulk" || r.reply.kind === "null")) {
      const got = r.reply.kind === "bulk" ? Number(r.reply.value) : 0;
      if (got < minVal) {
        const barrier = await quorumBarrier();
        if (barrier !== null) {
          const r2 = await pickActiveClient().command(["GET", ctr.key], 1200);
          if (r2.ok && r2.reply && (r2.reply.kind === "bulk" || r2.reply.kind === "null")) {
            const got2 = r2.reply.kind === "bulk" ? Number(r2.reply.value) : 0;
            const ok = got2 >= minVal;
            sdk.always("rr_incr_durable", ok, `key=${ctr.key}_exp=${minVal}_got=${got2}_barrier=${barrier}`);
            if (!ok) {
              console.error(`DEFECT rr_incr_durable key=${ctr.key} exp=${minVal} got=${got2}`);
              await dumpDiag("incr_lost");
              await sdk.flush();
            }
          }
        }
      } else {
        sdk.always("rr_incr_durable", true);
      }
    }
  }

  if (ackedTxns.length > 0) {
    const tx = ackedTxns[sdk.randomInt(ackedTxns.length)];
    const [lr, cr] = await Promise.all([
      client.command(["LRANGE", tx.listKey, "0", "-1"], 1200),
      client.command(["GET", tx.ctrKey], 1200),
    ]);
    if (
      lr.ok &&
      lr.reply?.kind === "array" &&
      cr.ok &&
      cr.reply &&
      (cr.reply.kind === "bulk" || cr.reply.kind === "null")
    ) {
      const elems = lr.reply.value
        .filter((e): e is { kind: "bulk"; value: string } => e.kind === "bulk")
        .map((e) => e.value);
      const hasTok = elems.includes(tx.token);
      const gotCtr = cr.reply.kind === "bulk" ? Number(cr.reply.value) : 0;
      if (!hasTok || gotCtr < tx.expectedCtr) {
        const barrier = await quorumBarrier();
        if (barrier !== null) {
          const c2 = pickActiveClient();
          const [lr2, cr2] = await Promise.all([
            c2.command(["LRANGE", tx.listKey, "0", "-1"], 1200),
            c2.command(["GET", tx.ctrKey], 1200),
          ]);
          if (
            lr2.ok &&
            lr2.reply?.kind === "array" &&
            cr2.ok &&
            cr2.reply &&
            (cr2.reply.kind === "bulk" || cr2.reply.kind === "null")
          ) {
            const elems2 = lr2.reply.value
              .filter((e): e is { kind: "bulk"; value: string } => e.kind === "bulk")
              .map((e) => e.value);
            const ok =
              elems2.includes(tx.token) &&
              (cr2.reply.kind === "bulk" ? Number(cr2.reply.value) : 0) >= tx.expectedCtr;
            sdk.always(
              "rr_multi_atomic_durable",
              ok,
              `tok=${tx.token}_hasTok=${elems2.includes(tx.token)}_ctr=${summarizeResp(cr2.reply)}_exp=${tx.expectedCtr}`
            );
            if (!ok) {
              console.error(`DEFECT rr_multi_atomic_durable tok=${tx.token} lost/partial after barrier=${barrier}`);
              await dumpDiag("multi_lost");
              await sdk.flush();
            }
          }
        }
      } else {
        sdk.always("rr_multi_atomic_durable", true);
        sdk.reachable("multi_verified");
      }
    }
  }

  // Check that no explicitly rejected or DISCARDed write ever appeared in state
  if (abortedListTokensByKey.size > 0) {
    const keys = Array.from(abortedListTokensByKey.keys());
    const key = keys[sdk.randomInt(keys.length)];
    const aborted = abortedListTokensByKey.get(key)!;
    const r = await client.command(["LRANGE", key, "0", "-1"], 1200);
    if (r.ok && r.reply?.kind === "array") {
      const elems = r.reply.value
        .filter((e): e is { kind: "bulk"; value: string } => e.kind === "bulk")
        .map((e) => e.value);
      let leakedTok: string | null = null;
      let leakedReason = "";
      for (const el of elems) {
        const reason = aborted.get(el);
        if (reason !== undefined) {
          leakedTok = el;
          leakedReason = reason;
          break;
        }
      }
      sdk.always(
        "rr_no_aborted_write",
        leakedTok === null,
        `key=${key}_tok=${leakedTok ?? "none"}_reason=${leakedReason || "ok"}_node=${client.addr}`
      );
      if (leakedTok !== null) {
        console.error(
          `DEFECT rr_no_aborted_write key=${key} tok=${leakedTok} reason=${leakedReason} visible on ${client.addr}`
        );
        await dumpDiag(`aborted_write_${key}`);
        await sdk.flush();
      } else {
        sdk.reachable("aborted_write_checked");
      }
    }
  }

  const upInfos: Array<{ client: SimpleRedisClient; info: RaftInfo }> = [];
  for (const c of clients) {
    const info = await getRaftInfo(c, 500);
    if (!info || info.currentTerm <= 0) continue;
    if (info.state === "up") upInfos.push({ client: c, info });
    if (info.role === "leader") {
      sdk.explore("raft_leader", String(info.nodeId));
      sdk.explore("raft_term", String(Math.min(20, info.currentTerm)));
      let set = leadersByTerm.get(info.currentTerm);
      if (!set) {
        set = new Set<number>();
        leadersByTerm.set(info.currentTerm, set);
      }
      set.add(info.nodeId);
      const singleLeader = set.size <= 1;
      sdk.always(
        "rr_single_leader_per_term",
        singleLeader,
        `term=${info.currentTerm}_leaders=${Array.from(set).join(",")}`
      );
      if (!singleLeader) {
        console.error(
          `DEFECT rr_single_leader_per_term term=${info.currentTerm} leaders=${Array.from(set).join(",")}`
        );
        await dumpDiag(`split_brain_term_${info.currentTerm}`);
        await sdk.flush();
      }
    }
  }

  // Generic liveness check: if >= 3 nodes are up and a majority agree on the same leader & term,
  // a basic read against a member in that majority must not persistently fail with NOLEADER.
  if (upInfos.length >= 3) {
    const quorum = Math.floor(upInfos.length / 2) + 1;
    const byLeaderTerm = new Map<string, Array<{ client: SimpleRedisClient; info: RaftInfo }>>();
    for (const entry of upInfos) {
      if (entry.info.leaderId > 0) {
        const k = `${entry.info.currentTerm}:${entry.info.leaderId}`;
        const list = byLeaderTerm.get(k) ?? [];
        list.push(entry);
        byLeaderTerm.set(k, list);
      }
    }
    for (const [ltKey, agreed] of byLeaderTerm.entries()) {
      if (agreed.length >= quorum) {
        const probeTarget = sdk.randomChoice(agreed);
        let noleaderCount = 0;
        for (let attempt = 0; attempt < 3; attempt++) {
          const pr = await probeTarget.client.command(["GET", "_init_probe"], 800);
          if (pr.ok && pr.reply?.kind === "error" && pr.reply.value.includes("NOLEADER")) {
            noleaderCount += 1;
            if (attempt < 2) await Bun.sleep(150);
          } else {
            break;
          }
        }
        if (noleaderCount === 3) {
          // Re-verify the same node STILL reports up with the same leader/term so we never false-positive on a failover
          const after = await getRaftInfo(probeTarget.client, 500);
          if (
            after &&
            after.state === "up" &&
            `${after.currentTerm}:${after.leaderId}` === ltKey
          ) {
            sdk.always(
              "rr_healthy_cluster_available",
              false,
              `node=${probeTarget.client.addr}_lt=${ltKey}_agreed=${agreed.length}_up=${upInfos.length}`
            );
            console.error(
              `DEFECT rr_healthy_cluster_available node=${probeTarget.client.addr} returned NOLEADER 3x while healthy leader=${ltKey}`
            );
            await dumpDiag("healthy_noleader");
            await sdk.flush();
          }
        } else {
          sdk.always("rr_healthy_cluster_available", true);
          sdk.reachable("healthy_cluster_available");
        }
        break;
      }
    }
  }
}

const WORKLOAD_FEATURES = [
  "kv_write",
  "list_append",
  "counter_incr",
  "multi_txn",
  "proxy_burst",
  "membership_churn",
  "setnx_race",
  "churn_write",
] as const;
type WorkloadFeature = (typeof WORKLOAD_FEATURES)[number];

async function workerLoop(
  workerId: number,
  enabled: Record<WorkloadFeature, boolean>
): Promise<void> {
  while (true) {
    const weighted: Array<readonly [number, () => Promise<void>]> = [];
    if (enabled.kv_write) weighted.push([20, () => opKvWrite(workerId)]);
    if (enabled.list_append) weighted.push([18, () => opListAppend(workerId)]);
    if (enabled.counter_incr) weighted.push([12, () => opCounterIncr(workerId)]);
    if (enabled.multi_txn) weighted.push([14, () => opMultiTxn(workerId)]);
    if (enabled.proxy_burst) weighted.push([12, () => opProxyBurst()]);
    if (enabled.membership_churn) weighted.push([10, () => opMembershipChurn()]);
    if (enabled.setnx_race) weighted.push([6, () => opSetNxRace()]);
    if (enabled.churn_write) weighted.push([6, () => opChurnWrite()]);
    weighted.push([16, () => opVerify()]);
    const action = sdk.drawWeighted(weighted);
    await action();
    await Bun.sleep(sdk.randomInt(8) + 2);
  }
}

if (prepared.engine === "legacy") {
  sdk.explore("workload_engine", "legacy");
  const allOn = Object.fromEntries(
    WORKLOAD_FEATURES.map((f) => [f, true])
  ) as Record<WorkloadFeature, boolean>;
  await Promise.all(
    Array.from({ length: WORKER_COUNT }, (_, i) => workerLoop(i + 1, allOn))
  );
} else if (prepared.engine === "swarm") {
  sdk.explore("workload_engine", "swarm");
  const features = sdk.swarmFeatures(WORKLOAD_FEATURES, {
    minActive: 3,
    allOnProbability: 0.25,
    probabilities: {
      kv_write: 0.7,
      list_append: 0.7,
      membership_churn: 0.75,
      proxy_burst: 0.7,
    },
  });
  await Promise.all(
    Array.from({ length: WORKER_COUNT }, (_, i) => workerLoop(i + 1, features))
  );
} else {
  await sdk.runWorkload({
    prepared,
    stepCount: 1000,
    initialState: () => ({ step: 0 }),
    rules: {
      kv_write: {
        weight: 3,
        apply: async (ctx, s) => {
          await opKvWrite(ctx.drawInt(1, WORKER_COUNT));
          s.step += 1;
        },
      },
      list_append: {
        weight: 3,
        apply: async (ctx, s) => {
          await opListAppend(ctx.drawInt(1, WORKER_COUNT));
          s.step += 1;
        },
      },
      counter_incr: {
        weight: 2,
        apply: async (ctx, s) => {
          await opCounterIncr(ctx.drawInt(1, WORKER_COUNT));
          s.step += 1;
        },
      },
      multi_txn: {
        weight: 2,
        apply: async (ctx, s) => {
          await opMultiTxn(ctx.drawInt(1, WORKER_COUNT));
          s.step += 1;
        },
      },
      proxy_burst: {
        weight: 2,
        apply: async (_ctx, s) => {
          await opProxyBurst();
          s.step += 1;
        },
      },
      membership_churn: {
        weight: 2,
        apply: async (_ctx, s) => {
          await opMembershipChurn();
          s.step += 1;
        },
      },
      setnx_race: {
        weight: 1,
        apply: async (_ctx, s) => {
          await opSetNxRace();
          s.step += 1;
        },
      },
      churn_write: {
        weight: 1,
        apply: async (_ctx, s) => {
          await opChurnWrite();
          s.step += 1;
        },
      },
    },
    invariants: {
      verify: {
        pauseFaults: true,
        check: async () => {
          await opVerify();
        },
      },
    },
  });
}
