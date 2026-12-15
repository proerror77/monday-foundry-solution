// Public samples only. Polling cannot establish complete trade or block coverage.
import {
  closeSync, existsSync, fsyncSync, lstatSync, mkdirSync, openSync, readFileSync, readdirSync,
  renameSync, rmdirSync, unlinkSync, writeFileSync,
} from 'node:fs';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { setTimeout as sleep } from 'node:timers/promises';
import { marketNames, receiveMarket, verifyMarketSnapshot, writeMarketSnapshot } from './market-reception.mjs';

const now = () => new Date().toISOString();
const read = path => JSON.parse(readFileSync(path, 'utf8'));

function flush(path) {
  const fd = openSync(path, 'r');
  try { fsyncSync(fd); } finally { closeSync(fd); }
}

function directory(path) {
  mkdirSync(path, { recursive: true, mode: 0o700 });
  if (!lstatSync(path).isDirectory()) throw new Error('Expected a stream directory');
}

// Charge at least one 4 KiB allocation per file. Recount on restart, including orphaned captures.
function charge(path) {
  const stat = lstatSync(path);
  if (stat.isFile()) return Math.max(Math.ceil(stat.size / 4096) * 4096, stat.blocks * 512);
  if (!stat.isDirectory()) throw new Error('Unexpected stream entry');
  return readdirSync(path).reduce((bytes, file) => bytes + charge(join(path, file)), 0);
}

function persist(out, status) {
  status.heartbeatAt = now();
  const temp = join(out, '.status.tmp');
  writeFileSync(temp, JSON.stringify(status) + '\n', { flag: 'wx', mode: 0o600, flush: true });
  renameSync(temp, join(out, 'status.json'));
  flush(out);
}

// Only an explicit rolling stream can discard its public cache. The durable FIFO
// identifies the owner and order of each retirement. Never adopt unlisted files.
const retainedPerMarket = 60;
const isHash = value => typeof value === 'string' && /^[a-f0-9]{64}$/.test(value);
function checkWindow(row) {
  const hashes = row.retained;
  if (!Number.isSafeInteger(row.captures) || !Array.isArray(hashes) || hashes.length !== Math.min(row.captures, retainedPerMarket)
      || hashes.at(-1) !== row.latest?.hash || !hashes.every(isHash) || new Set(hashes).size !== hashes.length
      || (Object.hasOwn(row, 'expiring') && (!isHash(row.expiring) || hashes.includes(row.expiring)
        || hashes.length !== retainedPerMarket || row.captures <= retainedPerMarket))) {
    throw new Error('Bad rolling window');
  }
}

// Rename only a complete verified snapshot. After a crash an interrupted unlink
// can resume only inside that exact retirement directory, with the same file list.
function retire(out, status, name, row) {
  const hash = row.expiring;
  if (hash === undefined) return;
  checkWindow(row);
  const root = join(out, 'captures');
  const parent = join(root, name);
  const src = join(parent, hash);
  const dst = join(parent, '.expiring-' + hash);
  if (!lstatSync(root).isDirectory() || !lstatSync(parent).isDirectory()) throw new Error('Bad rolling directory');
  const source = lstatSync(src, { throwIfNoEntry: false });
  const trash = lstatSync(dst, { throwIfNoEntry: false });
  if (source && trash) throw new Error('Conflicting rolling directories');
  if (source || trash) {
    const path = source ? src : dst;
    if (!(source ?? trash).isDirectory()) throw new Error('Bad rolling directory');
    const expected = ['manifest-index.json', 'data.json', 'trading.json', hash + '.json'];
    const files = readdirSync(path);
    if ((source && files.length !== expected.length)
        || files.some(file => !expected.includes(file) || !lstatSync(join(path, file)).isFile())) {
      throw new Error('Unexpected rolling file');
    }
    if (source) {
      const verified = verifyMarketSnapshot(src);
      const data = read(verified.Data.path);
      if (data.scope !== 'market:' + name || data.records.DatasetVersion[0].hash !== hash) {
        throw new Error('Bad rolling identity');
      }
      renameSync(src, dst);
      flush(parent);
    }
    const bytes = charge(dst);
    for (const file of files) unlinkSync(join(dst, file));
    rmdirSync(dst);
    flush(parent);
    status.bytes -= bytes;
  }
  delete row.expiring;
}

// A crash can leave a partial publication. Refuse foreign files and symlinks.
function discardStaging(staging) {
  const dir = lstatSync(staging, { throwIfNoEntry: false });
  if (!dir) return;
  if (!dir.isDirectory()) throw new Error('Unexpected market staging entry');
  const files = readdirSync(staging);
  if (files.length > 4 || files.some(file => !/^(?:manifest-index|data|trading|[a-f0-9]{64})\.json$/.test(file)
      || !lstatSync(join(staging, file)).isFile())) throw new Error('Unexpected market staging file');
  for (const file of files) unlinkSync(join(staging, file));
  rmdirSync(staging);
}

function publish(out, name, capture, status) {
  const version = capture.data.records.DatasetVersion[0];
  const { eventId, instrumentId } = JSON.parse(version.lineage);
  const { hash, asOf, coverageFrom: eventTime } = version;
  const dir = join('captures', name, hash);
  const destination = join(out, dir);
  const staging = join(out, '.staging');
  if (existsSync(staging)) throw new Error('Unexpected market staging entry');
  try {
    writeMarketSnapshot(staging, capture); // verifies the manifest, event identity and digests
    if (existsSync(destination)) throw new Error('Capture already exists');
    const bytes = charge(staging);
    if (status.bytes + bytes > status.maxBytes) throw new Error('Market storage limit reached');
    for (const file of readdirSync(staging)) flush(join(staging, file));
    flush(staging);
    renameSync(staging, destination);
    flush(join(out, 'captures', name));
    status.bytes += bytes;
    return { dir, hash, asOf, eventId, eventTime, instrumentId };
  } finally {
    discardStaging(staging);
  }
}

function initialize(out, markets, intervalMs, maxBytes, rolling) {
  const format = rolling ? 'monday.market-stream.rolling.v1' : 'monday.market-stream.v1';
  const file = join(out, 'status.json');
  const state = lstatSync(file, { throwIfNoEntry: false });
  if (state && !state.isFile()) throw new Error('Expected regular stream status');
  const prior = state ? read(file) : undefined;
  if (!prior && readdirSync(out).some(entry => !['.writer.lock', '.writer.lock-journal'].includes(entry))) {
    throw new Error('Use an empty dedicated market stream directory');
  }
  if (prior && (prior.format !== format
      || Object.keys(prior.markets).sort().join(',') !== [...markets].sort().join(','))) {
    throw new Error('Use a dedicated directory for each market selection and retention mode');
  }
  const root = join(out, 'captures');
  directory(root);
  const rows = {};
  for (const name of markets) {
    directory(join(root, name));
    const row = prior?.markets[name] ?? { captures: 0, failures: 0, consecutiveFailures: 0, gaps: 0 };
    if (rolling) {
      if (!prior) row.retained = [];
      checkWindow(row);
    }
    if (row.latest) {
      const { hash, dir } = row.latest;
      if (!/^[a-f0-9]{64}$/.test(hash) || dir !== join('captures', name, hash)) throw new Error('Bad capture path');
      const verified = verifyMarketSnapshot(join(out, dir));
      const data = read(verified.Data.path);
      const version = data.records.DatasetVersion[0];
      const { instrumentId, eventId } = JSON.parse(version.lineage);
      if (data.scope !== 'market:' + name || version.hash !== hash || version.asOf !== row.latest.asOf
          || version.coverageFrom !== row.latest.eventTime || instrumentId !== row.latest.instrumentId
          || eventId !== row.latest.eventId) throw new Error('Bad capture identity');
      // A restart leaves an unobserved interval even if the previous shutdown was clean.
      row.gaps++;
    }
    rows[name] = { ...row, state: 'starting' };
  }
  flush(root);
  return {
    format, state: 'running', startedAt: now(), pid: process.pid,
    intervalMs, maxBytes, bytes: charge(root), markets: rows,
  };
}

class StalledPoll extends Error {}

// A transport can ignore abort even while reading the response body. Allow normal
// cancellation to settle, then stop the writer before it can stack another request.
async function receiveBounded(name, signal, fetchImpl) {
  let timer, cancel;
  const stalled = new Promise((_, reject) => {
    cancel = () => {
      timer = setTimeout(() => reject(new StalledPoll('Market poll ignored cancellation')), 500);
    };
    signal.addEventListener('abort', cancel, { once: true });
  });
  try {
    signal.throwIfAborted();
    const request = receiveMarket({
      markets: [name],
      fetchImpl: (url, opts) => {
        signal.throwIfAborted();
        return fetchImpl(url, { ...opts, signal: AbortSignal.any([opts.signal, signal]) });
      },
    });
    const result = await Promise.race([request, stalled]);
    signal.throwIfAborted();
    return result;
  } finally {
    signal.removeEventListener('abort', cancel);
    clearTimeout(timer);
  }
}

async function poll(name, row, options) {
  const { out, signal, once, intervalMs, status, fetchImpl } = options;
  do {
    if (signal.aborted) return;
    row.attemptAt = now();
    let capture;
    const deadline = AbortSignal.timeout(45000);
    try {
      capture = await receiveBounded(name, AbortSignal.any([deadline, signal]), fetchImpl);
    } catch (error) {
      if (signal.aborted && !(error instanceof StalledPoll)) return;
      row.state = 'error';
      row.failures++;
      if (row.consecutiveFailures === 0) row.gaps++;
      row.consecutiveFailures++;
      row.lastFailureAt = now();
      // Only record bounded classifications. Source or transport messages can contain private details.
      row.lastFailure = deadline.aborted || error instanceof StalledPoll || error.name === 'TimeoutError' ? 'timeout'
        : /^Market source HTTP \d{3}/.exec(error.message)?.[0] ?? 'source-or-validation';
      if (error instanceof StalledPoll) throw error;
    }
    if (signal.aborted) return;
    if (capture) {
      row.latest = publish(out, name, capture, status);
      row.state = row.latest.eventTime ? 'ok' : 'quiet';
      row.captures++;
      if (options.rolling) {
        row.retained.push(row.latest.hash);
        if (row.retained.length > retainedPerMarket) row.expiring = row.retained.shift();
      }
      row.consecutiveFailures = 0;
    }
    const wait = Math.min(300000, intervalMs * 2 ** Math.min(row.consecutiveFailures, 8));
    row.nextAt = once ? null : new Date(Date.now() + wait).toISOString();
    persist(out, status);
    // First commit the new latest and the retirement intent. Never prune on a failed write.
    if (options.rolling) retire(out, status, name, row);
    if (once) return;
    try { await sleep(wait, undefined, { signal }); } catch (error) {
      if (!signal.aborted) throw error;
    }
  } while (!signal.aborted);
}

export async function streamMarket({
  out, markets = marketNames, intervalMs = 15000, maxBytes = 8 * 1024 ** 3, once = false, rolling = false, signal, fetchImpl = fetch,
}) {
  if (!out || typeof rolling !== 'boolean' || !Array.isArray(markets) || !markets.length || new Set(markets).size !== markets.length
      || markets.some(name => !marketNames.includes(name)) || !Number.isSafeInteger(intervalMs)
      || intervalMs < 1000 || intervalMs > 300000 || !Number.isSafeInteger(maxBytes) || maxBytes < 1) {
    throw new Error('Invalid market stream configuration');
  }
  directory(out);
  // No tables or persisted data. The OS releases this exclusive lock even on a process crash.
  const path = join(out, '.writer.lock');
  if (existsSync(path) && (!lstatSync(path).isFile() || lstatSync(path).size !== 0)) throw new Error('Invalid writer lock');
  const lock = new DatabaseSync(path);
  const stop = new AbortController();
  const combined = signal ? AbortSignal.any([stop.signal, signal]) : stop.signal;
  let heartbeat;
  try {
    try { lock.exec('BEGIN EXCLUSIVE'); } catch (e) {
      if (e.errcode === 5) throw new Error('Market stream already running');
      throw e;
    }
    const status = initialize(out, markets, intervalMs, maxBytes, rolling);
    if (rolling) for (const name of markets) retire(out, status, name, status.markets[name]);
    // Only the dedicated stream root owns these unpublished temporary paths.
    discardStaging(join(out, '.staging'));
    const temp = join(out, '.status.tmp');
    const pending = lstatSync(temp, { throwIfNoEntry: false });
    if (pending && !pending.isFile()) throw new Error('Unexpected market status entry');
    if (pending) unlinkSync(temp);
    persist(out, status);
    if (status.bytes >= status.maxBytes) stop.abort(new Error('Market storage limit reached'));
    heartbeat = setInterval(() => {
      try { persist(out, status); } catch (error) { stop.abort(error); }
    }, 5000);
    const tasks = markets.map(async name => {
      try {
        await poll(name, status.markets[name], { out, status, signal: combined, intervalMs, once, rolling, fetchImpl });
      } catch (error) { stop.abort(error); }
    });
    await Promise.all(tasks);
    status.state = stop.signal.aborted ? 'blocked' : 'stopped';
    if (stop.signal.aborted) {
      status.reason = stop.signal.reason instanceof StalledPoll ? 'stalled-poll'
        : stop.signal.reason.message === 'Market storage limit reached' ? 'storage-limit' : 'persistence';
    }
    for (const row of Object.values(status.markets)) row.nextAt = null;
    persist(out, status);
    stop.signal.throwIfAborted();
    return status;
  } finally {
    clearInterval(heartbeat);
    lock.close();
  }
}
