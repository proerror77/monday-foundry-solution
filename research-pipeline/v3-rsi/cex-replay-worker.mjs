// One explicitly requested replay. All paths and the trusted engine pin are local operator inputs.
import { spawnSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import {
  chmodSync, closeSync, constants, copyFileSync, createReadStream, existsSync, fstatSync, lstatSync, mkdirSync,
  mkdtempSync, openSync, readSync, rmdirSync, rmSync, writeFileSync,
} from 'node:fs';
import { isAbsolute, join, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { parseArgs } from 'node:util';
import { resolveFoundryClient } from '../../lib/foundry-target.mjs';
import {
  FORWARD_REQUEST_SCHEMA, parseCexReplayRequest, parseCexReplayResult, replayHash,
} from '../../solution-v3/handlers/cex-replay.mjs';

const sha = bytes => createHash('sha256').update(bytes).digest('hex');
const schema = 'monday.cex_replay.result.v1';
const permitFile = 'forward-permit.json';
const writeOnce = (file, bytes) => writeFileSync(file, bytes, { flag: 'wx', mode: 0o400 });

function check(ok, reason) {
  if (!ok) throw new Error(reason);
}

// Pin the opened inode. A retry must never follow a replacement link or drain a pipe.
function readEvidence(path, limit) {
  const fd = openSync(path, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK);
  try {
    const info = fstatSync(fd);
    check(info.isFile() && info.size > 0 && info.size <= limit, 'invalid replay evidence file');
    const bytes = Buffer.alloc(info.size + 1);
    check(readSync(fd, bytes, 0, bytes.length, 0) === info.size, 'replay evidence changed');
    return bytes.subarray(0, info.size);
  } finally {
    closeSync(fd);
  }
}

function matchesReview(view, permit) {
  if (!permit) return view.forwardPermitSha256 === undefined && view.forwardAuditDigest === undefined;
  return view.forwardPermitSha256 === permit.digest && view.replicationDigest === permit.replicationDigest
    && view.forwardAuditDigest === permit.auditDigest;
}

// The worker checks the reviewer’s byte pin. Only the pinned Rust engine verifies the signature.
function readPermit(path, request, view) {
  if (request.schema !== FORWARD_REQUEST_SCHEMA) {
    check(path === undefined && matchesReview(view, null), 'unexpected forward permit');
    return null;
  }
  check(typeof path === 'string' && path.trim(), 'forward permit required');
  const bytes = readEvidence(path, 4096);
  const text = bytes.toString('utf8');
  let doc;
  try { doc = JSON.parse(text); } catch { throw new Error('invalid forward permit'); }
  // None of the six permitted names or string values can contain a colon.
  // Count separators too because JSON.parse silently collapses duplicate fields.
  check(doc?.schema === 'monday.cex_replay.forward_permit.v1' && Object.keys(doc).length === 6
    && text.split(':').length === 7 && doc.requestSha256 === view.requestSha256 && doc.engineSha256 === view.engineSha256
    && replayHash(doc.replicationDigest) && replayHash(doc.auditDigest)
    && typeof doc.signatureHex === 'string' && /^[a-f0-9]{128}$/.test(doc.signatureHex), 'invalid forward permit');
  const permit = { bytes, digest: sha(bytes), replicationDigest: doc.replicationDigest, auditDigest: doc.auditDigest };
  check(matchesReview(view, permit), 'forward permit does not match input review');
  return permit;
}

function writeInputs(dir, requestJson, permit) {
  writeOnce(join(dir, 'request.json'), requestJson);
  if (permit) writeOnce(join(dir, permitFile), permit.bytes);
}

function verifyPermitCopy(dir, binding) {
  if (binding.forwardPermitSha256) {
    check(sha(readEvidence(join(dir, permitFile), 4096)) === binding.forwardPermitSha256, 'conflicting local permit');
  }
}

async function stageFile(source, dest, hash, maxBytes) {
  const info = lstatSync(source);
  check(info.isFile() && info.size > 0 && info.size <= maxBytes, 'invalid local replay input');
  copyFileSync(source, dest, constants.COPYFILE_EXCL | constants.COPYFILE_FICLONE);
  const hasher = createHash('sha256');
  for await (const chunk of createReadStream(dest)) hasher.update(chunk);
  check(hasher.digest('hex') === hash, 'local replay digest mismatch');
}

function validateResult(text, request, binding) {
  const result = parseCexReplayResult(text, request, binding.requestSha256, binding.engineSha256, binding.forwardPermitSha256);
  check(result, 'invalid replay result');
  return result;
}

// Only the fixed projection crosses into the Ontology. Hash original stdout, including its newline.
function project(bytes, request, binding) {
  const host = JSON.parse(bytes);
  const { summary: s, account: a } = host;
  check(host.schema === 'monday.cex_replay.receipt.v1' && host.engine === 'hft-runtime/ReplayDriver'
    && host.studyId === request.studyId && host.splitId === request.splitId
    && host.requestSha256 === binding.requestSha256 && s.fixture_sha256 === request.tapeSha256
    && host.forwardPermitSha256 === binding.forwardPermitSha256,
  'host identity mismatch');
  check(s.crossed_frames === 0 && s.gapped_frames === 0 && s.stale_frames === 0, 'invalid host feed');
  return validateResult(JSON.stringify({
    schema, state: 'completed', ...binding, hostReceiptSha256: sha(bytes),
    frameCount: s.frame_count, eventCount: s.event_count, orderCount: s.order_count,
    fillCount: s.fill_count, cancelCount: s.cancel_count,
    minEventTsUs: s.min_event_ts_us, maxEventTsUs: s.max_event_ts_us,
    bboTraceSha256: s.bbo_trace_sha256, executionEventsSha256: s.execution_events_sha256,
    ledgerCheckpointDigest: s.ledger_checkpoint_digest, cashBalanceUsd: a.cashBalanceUsd,
    realizedPnlUsd: a.realizedPnlUsd, totalFeesUsd: a.totalFeesUsd, positionQty: a.positionQty,
  }), request, binding);
}

function execute(binary, tape, dir, request, binding, timeout) {
  const args = [join(dir, 'request.json'), tape];
  if (binding.forwardPermitSha256) args.push(join(dir, permitFile));
  verifyPermitCopy(dir, binding);
  const run = spawnSync(binary, args, {
    cwd: dir, shell: false, env: {}, timeout, killSignal: 'SIGKILL', maxBuffer: 1024 * 1024,
    stdio: ['ignore', 'pipe', 'ignore'],
  });
  verifyPermitCopy(dir, binding);
  const failed = failureCode => ({ schema, state: 'failed', ...binding, failureCode });
  if (run.error?.code === 'ETIMEDOUT') return failed('timeout');
  if (run.error || run.status !== 0) return failed('host_failed');
  writeOnce(join(dir, 'host-receipt.json'), run.stdout);
  try {
    return project(run.stdout, request, binding);
  } catch {
    return failed('invalid_receipt');
  }
}

function loadResult(dir, requestJson, request, binding) {
  check(lstatSync(dir).isDirectory() && readEvidence(join(dir, 'request.json'), 16_384).toString() === requestJson,
    'conflicting local request');
  verifyPermitCopy(dir, binding);
  const bytes = readEvidence(join(dir, 'result.json'), 4096).toString();
  const result = validateResult(bytes, request, binding);
  if (result.state === 'completed') {
    const original = project(readEvidence(join(dir, 'host-receipt.json'), 1024 * 1024), request, binding);
    check(JSON.stringify(original) === bytes, 'conflicting local evidence');
  }
  return result;
}

function verified(record, dir, requestJson, request, binding, permit) {
  const { requestSha256, engineSha256 } = binding;
  const result = validateResult(record.receiptJson, request, binding);
  const receiptSha256 = sha(record.receiptJson);
  check(record.studyId === request.studyId && record.status === result.state
    && record.requestJson === requestJson && record.requestSha256 === requestSha256
    && record.engineSha256 === engineSha256 && matchesReview(record, permit)
    && record.receiptSha256 === receiptSha256, 'replay readback mismatch');
  check(existsSync(dir), 'missing local replay evidence');
  const local = loadResult(dir, requestJson, request, binding);
  check(JSON.stringify(local) === record.receiptJson, 'replay readback mismatch');
  return { runId: record.runId, studyId: record.studyId, status: record.status, requestSha256, receiptSha256 };
}

export async function runCexReplay({
  client, runId, engine, engineSha256, tape, evidenceDir, forwardPermit, timeoutMs = 120000, dryRun = false,
}) {
  check(typeof dryRun === 'boolean', 'invalid dry-run option');
  check(typeof runId === 'string' && /^gov:run:[a-f0-9]{64}$/.test(runId), 'invalid research run');
  const inspect = async () => {
    const view = await client.call('InspectCexReplay', { runId });
    check(view.runId === runId, 'wrong research run');
    return view;
  };
  const initial = await inspect();
  const { studyId, requestJson, requestSha256, status } = initial;
  if (status !== 'ready' && status !== 'completed' && status !== 'failed') return { runId, studyId, status };
  if (status === 'ready' && initial.state !== 'Executing') return { runId, studyId, status: 'blocked' };
  const request = parseCexReplayRequest(requestJson);
  check(request && runId === 'gov:run:' + requestSha256 && request.studyId === studyId && requestSha256 === sha(requestJson)
    && replayHash(engineSha256) && initial.engineSha256 === engineSha256, 'invalid request or engine identity');
  const permit = readPermit(forwardPermit, request, initial);
  const binding = { requestSha256, engineSha256, ...(permit && { forwardPermitSha256: permit.digest }) };
  const dir = resolve(evidenceDir, requestSha256);
  if (status !== 'ready') {
    // A submit can succeed even when its response never arrives.
    return verified(initial, dir, requestJson, request, binding, permit);
  }
  check(isAbsolute(engine) && Number.isSafeInteger(timeoutMs) && timeoutMs > 0
    && timeoutMs <= 300000, 'invalid replay worker options');
  mkdirSync(evidenceDir, { recursive: true, mode: 0o700 });
  const stage = mkdtempSync(resolve(evidenceDir, '.stage-'));
  let result;
  try {
    const binary = join(stage, 'engine');
    const wire = join(stage, tape.endsWith('.gz') ? 'tape.ndjson.gz' : 'tape.ndjson');
    await stageFile(engine, binary, engineSha256, 1024 ** 3);
    chmodSync(binary, 0o500);
    await stageFile(tape, wire, request.tapeSha256, 64 * 1024 ** 2);
    chmodSync(wire, 0o400);
    const recheck = async () => {
      const current = await inspect();
      check(current.studyId === studyId && current.status === 'ready' && current.state === 'Executing'
        && current.requestJson === requestJson && current.requestSha256 === requestSha256
        && current.engineSha256 === engineSha256 && matchesReview(current, permit), 'replay authorization changed');
      if (permit) check(readEvidence(forwardPermit, 4096).equals(permit.bytes), 'forward permit changed');
    };
    await recheck();
    if (dryRun) {
      // The same atomic reservation excludes real runs, retries and interrupted attempts.
      // Only write inside our disposable stage. Never remove an existing reservation.
      mkdirSync(dir, { mode: 0o700 });
      try {
        writeInputs(stage, requestJson, permit);
        const preview = execute(binary, wire, stage, request, binding, timeoutMs);
        await recheck();
        return { runId, studyId, status: 'preview', requestSha256, preview };
      } finally {
        rmdirSync(dir);
      }
    }
    if (existsSync(dir)) {
      // A partial directory may belong to an active or interrupted worker. Never rerun it blindly.
      result = loadResult(dir, requestJson, request, binding);
    } else {
      mkdirSync(dir, { mode: 0o700 });
      writeInputs(dir, requestJson, permit);
      result = execute(binary, wire, dir, request, binding, timeoutMs);
      writeOnce(join(dir, 'result.json'), JSON.stringify(result));
    }
  } finally {
    rmSync(stage, { force: true, recursive: true });
  }

  await client.apply('RecordCexReplayResult', {
    run: { type: 'ResearchRun', id: runId }, requestSha256, engineSha256, receiptJson: JSON.stringify(result),
  }, 'cex-replay-' + requestSha256);
  return verified(await inspect(), dir, requestJson, request, binding, permit);
}

async function main() {
  const names = ['run-id', 'engine', 'engine-sha256', 'tape', 'evidence-dir', 'foundry-url', 'token-file'];
  const { values } = parseArgs({ options: {
    ...Object.fromEntries(names.map(k => [k, { type: 'string' }])),
    'dry-run': { type: 'boolean', default: false },
    'forward-permit': { type: 'string' },
  } });
  check(names.every(k => values[k]?.trim()), 'missing required arguments');
  const url = new URL(values['foundry-url']);
  check(url.protocol === 'https:' || (url.protocol === 'http:' && ['localhost', '127.0.0.1', '[::1]'].includes(url.hostname)),
    'Foundry requires HTTPS or loopback');
  // Explicitly scope function reads too. unifiedClient sets the organization on actions only.
  const client = await resolveFoundryClient({ foundryUrl: url.href, tokenFile: values['token-file'] }, 'research-agent', {
    fetchImpl: (endpoint, options) => fetch(endpoint, {
      ...options, redirect: 'error', signal: AbortSignal.timeout(30000),
      body: JSON.stringify({ ...JSON.parse(options.body), organization: 'monday', ontology: 'MondayV3' }),
    }),
  });
  const result = await runCexReplay({
    client, runId: values['run-id'], engine: values.engine, engineSha256: values['engine-sha256'],
    tape: values.tape, evidenceDir: values['evidence-dir'], dryRun: values['dry-run'], forwardPermit: values['forward-permit'],
  });
  console.log(JSON.stringify(result));
  if ((result.preview?.state ?? result.status) !== 'completed') process.exitCode = 1;
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main().catch(() => {
    console.error('Replay did not complete. Check authorization, artifact pins and recorded evidence.');
    process.exitCode = 1;
  });
}
