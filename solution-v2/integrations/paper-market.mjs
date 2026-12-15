// The writer persists inputs only. Replaying them yields the same forward decisions after restart.
import { randomUUID } from 'node:crypto';
import { existsSync, lstatSync, mkdirSync, readdirSync, readFileSync, renameSync, rmSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { setTimeout as sleep } from 'node:timers/promises';
import { describe, digest, interval, newWindow, policyDigest, reduceScan, sources } from './paper-model.mjs';

const files = new Set(['paper.sqlite', 'paper.sqlite-journal', '.writer', '.writer-journal', 'status.json', '.tmp']);
const check = condition => { if (!condition) throw new Error('Invalid paper journal or policy'); };

async function readBook(url, signal) {
  try {
    const response = await fetch(url, { redirect: 'error', signal });
    if (!response.ok) {
      await response.body?.cancel();
      return { error: 'http-' + response.status };
    }
    let body = '';
    const decoder = new TextDecoder('utf-8', { fatal: true });
    for await (const bytes of response.body) {
      if (body.length + bytes.length > 4096) return { error: 'oversize' };
      body += decoder.decode(bytes, { stream: true });
    }
    body += decoder.decode();
    return { received: Date.now(), body };
  } catch { return { error: signal.aborted ? 'timeout' : 'transport' }; }
}

async function sample(stop) {
  const started = Date.now();
  const signal = AbortSignal.any([stop, AbortSignal.timeout(6000)]);
  let timer;
  const stalled = new Promise((_, reject) => {
    timer = setTimeout(() => reject(new Error('Paper source stalled')), 7500);
  });
  try {
    const reads = Promise.all(sources.map(s => readBook(s.url, signal)));
    const replies = await Promise.race([reads, stalled]);
    return { started, at: Date.now(), replies };
  } finally { clearTimeout(timer); }
}

function consume(state, scan, hash) {
  const { started, at, replies } = scan;
  check(Number.isSafeInteger(started) && Number.isSafeInteger(at) && started >= state.previous && at >= started);
  check(at <= Date.now() && replies.length === sources.length);
  for (const reply of replies) {
    check(reply.error ? typeof reply.error === 'string' : Number.isSafeInteger(reply.received) &&
      started <= reply.received && reply.received <= at && typeof reply.body === 'string' && reply.body.length <= 4096);
  }
  state.previous = at;
  state.hash = hash;
  state.sequence++;
  reduceScan(state.window, scan, state.runId);
  if (state.window.terminal) {
    state.first ??= describe(state.window, state.runId, hash);
    state.window = newWindow();
    reduceScan(state.window, scan, state.runId);
  }
}

function replay(db) {
  const headers = db.prepare('SELECT * FROM run').all();
  check(headers.length === 1 && headers[0].policy === policyDigest);
  const runId = headers[0].id;
  const state = { runId, hash: digest([runId, policyDigest]), previous: 0, sequence: 0, window: newWindow() };
  for (const row of db.prepare('SELECT * FROM samples ORDER BY sequence').iterate()) {
    const scan = JSON.parse(row.payload);
    check(row.sequence === state.sequence + 1 && row.hash === digest([state.hash, row.sequence, scan]));
    consume(state, scan, row.hash);
  }
  return state;
}

export function verifyPaperMarket(out) {
  const db = new DatabaseSync(join(out, 'paper.sqlite'), { readOnly: true });
  try {
    const state = replay(db);
    check(state.sequence > 0);
    return state.first ?? describe(state.window, state.runId, state.hash);
  } finally { db.close(); }
}

export async function monitorPaperMarket(out, { once = false, signal = new AbortController().signal } = {}) {
  mkdirSync(out, { recursive: true, mode: 0o700 });
  if (!lstatSync(out).isDirectory() || readdirSync(out).some(f =>
    !files.has(f) || !lstatSync(join(out, f)).isFile())) throw new Error('Use a dedicated paper directory');
  const lock = new DatabaseSync(join(out, '.writer'));
  let db;
  try {
    lock.exec('BEGIN EXCLUSIVE');
    const path = join(out, 'paper.sqlite');
    if (!existsSync(path) && existsSync(join(out, 'status.json'))) throw new Error('Missing paper journal');
    db = new DatabaseSync(path);
    db.exec('PRAGMA busy_timeout=3000; PRAGMA synchronous=FULL;');
    if (!db.prepare('SELECT name FROM sqlite_master WHERE type=?').get('table')) {
      check(!existsSync(join(out, 'status.json')));
      db.exec('BEGIN; CREATE TABLE run(id TEXT PRIMARY KEY, policy TEXT NOT NULL);' +
        'CREATE TABLE samples(sequence INTEGER PRIMARY KEY, payload TEXT NOT NULL, hash TEXT NOT NULL)');
      db.prepare('INSERT INTO run VALUES (?,?)').run(randomUUID(), policyDigest);
      db.exec('COMMIT');
    }
    const state = replay(db);
    if (existsSync(join(out, 'status.json'))) {
      const anchor = JSON.parse(readFileSync(join(out, 'status.json'), 'utf8'));
      // A commit can precede a crash before status publication. Permit a lagging, valid prefix.
      check(Number.isSafeInteger(anchor.sequence) && anchor.sequence > 0 && anchor.sequence <= state.sequence);
      check(db.prepare('SELECT hash FROM samples WHERE sequence=?').get(anchor.sequence).hash === anchor.hash);
    }
    const append = db.prepare('INSERT INTO samples VALUES (?,?,?)');
    const temp = join(out, '.tmp');
    rmSync(temp, { force: true });
    let next = Math.max(Date.now(), state.previous + interval);
    let status;
    while (!signal.aborted) {
      try { await sleep(Math.max(0, next - Date.now()), undefined, { signal }); }
      catch (err) { if (signal.aborted) break; throw err; }
      if (lstatSync(path).size >= 1024 ** 3 - 65536) throw new Error('Paper storage limit reached');
      const scan = await sample(signal);
      if (signal.aborted) break;
      const sequence = state.sequence + 1;
      const hash = digest([state.hash, sequence, scan]);
      consume(state, scan, hash);
      append.run(sequence, JSON.stringify(scan), hash);
      status = { heartbeatAt: new Date().toISOString(), sequence, hash, pid: process.pid,
        current: describe(state.window, state.runId, hash), firstWindow: state.first ?? null };
      writeFileSync(temp, JSON.stringify(status) + '\n', { flag: 'wx', mode: 0o600, flush: true });
      renameSync(temp, join(out, 'status.json'));
      if (once) break;
      next = next + interval > Date.now() ? next + interval : Date.now() + interval;
    }
    return status;
  } finally { db?.close(); lock.close(); }
}
