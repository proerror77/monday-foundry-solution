// A scan counts route observations, not unique opportunities or realized returns.
import { DatabaseSync } from 'node:sqlite';
import { existsSync, lstatSync, mkdirSync, readdirSync, renameSync, rmSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { setTimeout as sleep } from 'node:timers/promises';
import { observeOpportunities } from './market-opportunities.mjs';

const zero = () => ({ candidate: 0, rejected: 0, unknown: 0 });
const now = () => new Date().toISOString();
const filenames = new Set(['.writer.lock', '.writer.lock-journal', 'scans.sqlite', 'scans.sqlite-journal', 'status.json', '.status.tmp']);

function aggregate(status, scan) {
  status.scans++;
  status.latest = scan;
  for (const { chainId, market, status: result, routes } of scan.networks) {
    const chain = status.chains[chainId] ??= { market, ...zero(), observed: 0, lastObservedAt: null };
    if (result === 'unknown') {
      // Count unavailable chain reads separately. There is no route quote for this network.
      chain.unknown++;
      status.totals.unknown++;
      continue;
    }
    chain.observed++;
    chain.lastObservedAt = scan.observedAt;
    for (const { status: decision } of routes) {
      if (!['candidate', 'rejected'].includes(decision)) throw new Error('Unexpected route decision');
      chain[decision]++;
      status.totals[decision]++;
    }
  }
}

function publish(out, status) {
  status.heartbeatAt = now();
  const temp = join(out, '.status.tmp');
  writeFileSync(temp, JSON.stringify(status) + '\n', { flag: 'wx', mode: 0o600, flush: true });
  renameSync(temp, join(out, 'status.json'));
}

// One exclusive OS-backed writer. Each journal slot contains the complete scan and
// counters at that sequence. Recover the last committed scan even if publishing failed.
export async function monitorOpportunities({
  out, intervalMs = 30000, signal = new AbortController().signal, observe = observeOpportunities, retention = 4096,
}) {
  if (!out || !Number.isSafeInteger(intervalMs) || intervalMs < 1000 || intervalMs > 300000
      || !Number.isSafeInteger(retention) || retention < 1 || retention > 4096) {
    throw new Error('Invalid opportunity monitor configuration');
  }
  mkdirSync(out, { recursive: true, mode: 0o700 });
  if (!lstatSync(out).isDirectory() || readdirSync(out).some(f => !filenames.has(f) || !lstatSync(join(out, f)).isFile())) {
    throw new Error('Use a dedicated opportunity monitor directory');
  }
  const lockPath = join(out, '.writer.lock');
  if (existsSync(lockPath) && lstatSync(lockPath).size) throw new Error('Invalid writer lock');
  const lock = new DatabaseSync(lockPath);
  let db;
  try {
    try { lock.exec('BEGIN EXCLUSIVE'); } catch (e) {
      if (e.errcode === 5) throw new Error('Opportunity monitor already running');
      throw e;
    }
    const path = join(out, 'scans.sqlite');
    if (!existsSync(path) && existsSync(join(out, 'status.json'))) throw new Error('Missing opportunity journal');
    db = new DatabaseSync(path);
    db.exec('CREATE TABLE IF NOT EXISTS scans (slot INTEGER PRIMARY KEY, sequence INTEGER UNIQUE, observation TEXT NOT NULL)');
    const saved = db.prepare('SELECT observation FROM scans ORDER BY sequence DESC LIMIT 1').get();
    const prior = saved ? JSON.parse(saved.observation) : { scans: 0, totals: zero(), chains: {}, latest: null };
    const status = { ...prior, intervalMs, state: 'running', startedAt: now(), pid: process.pid };
    const save = db.prepare('INSERT OR REPLACE INTO scans VALUES (?, ?, ?)');
    rmSync(join(out, '.status.tmp'), { force: true });
    publish(out, status);
    while (!signal.aborted) {
      try {
        const scan = await observe();
        const next = { ...status, chains: structuredClone(status.chains), totals: { ...status.totals } };
        aggregate(next, scan);
        Object.assign(status, next);
      } catch (error) {
        status.state = 'failed';
        publish(out, status);
        throw error;
      }
      save.run((status.scans - 1) % retention, status.scans, JSON.stringify(status));
      publish(out, status);
      try { await sleep(intervalMs, undefined, { signal }); } catch (e) {
        if (!signal.aborted) throw e;
      }
    }
    status.state = 'stopped';
    publish(out, status);
    return status;
  } finally {
    db?.close();
    lock.close();
  }
}
