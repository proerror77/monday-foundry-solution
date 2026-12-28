import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import {
  existsSync, mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { runCexReplay } from '../research-pipeline/v3-rsi/cex-replay-worker.mjs';

const sha = bytes => createHash('sha256').update(bytes).digest('hex');
const studyId = 'gov:study:cex-test';
const wire = 'synthetic wire';
const request = {
  schema: 'monday.cex_replay.request.v1', studyId, splitId: 'gov:split:cex-test',
  venue: 'bybit_linear', symbol: 'SOLUSDT', fromUs: 1780272000000000, toUs: 1780272010000000,
  tapeSha256: sha(wire), initialCashUsd: '100', tickSize: '0.01', lotSize: '0.1', minQty: '0.1',
  minNotionalUsd: '5', maxOrderNotionalUsd: '50', intervalMs: 1000, threshold: 0.25, latencyMs: 25,
  formula: { Terminal: { Field: 'book_imbalance' } },
};
const requestJson = JSON.stringify(request);
const requestSha256 = sha(requestJson);
const runId = 'gov:run:' + requestSha256;

function setup(t, hostBehavior = '') {
  const folder = mkdtempSync(join(tmpdir(), 'cex-replay-test-'));
  t.after(() => rmSync(folder, { force: true, recursive: true }));
  const tape = join(folder, 'tape.ndjson');
  const engine = join(folder, 'fake-host');
  const marker = join(folder, 'starts');
  const evidenceDir = join(folder, 'evidence');
  const dir = join(evidenceDir, requestSha256);
  const host = {
    schema: 'monday.cex_replay.receipt.v1', engine: 'hft-runtime/ReplayDriver',
    studyId, splitId: request.splitId, requestSha256,
    summary: {
      crossed_frames: 0, gapped_frames: 0, stale_frames: 0,
      fixture_sha256: sha(wire), frame_count: 2, event_count: 2, order_count: 1,
      fill_count: 1, cancel_count: 0, min_event_ts_us: request.fromUs, max_event_ts_us: request.toUs - 1000,
      bbo_trace_sha256: sha('book'), execution_events_sha256: sha('events'), ledger_checkpoint_digest: sha('checkpoint'),
    },
    account: { cashBalanceUsd: '99.997', realizedPnlUsd: '0', totalFeesUsd: '0.003', positionQty: '-0.1' },
  };
  const code = '#!' + process.execPath + '\n' + [
    'const fs = require("node:fs");',
    'fs.appendFileSync(' + JSON.stringify(marker) + ', "x");',
    'if (process.env.HOME || process.env.FOUNDRY_TOKEN || process.env.PATH) process.exit(7);',
    'if (fs.readFileSync(process.argv[2], "utf8") !== ' + JSON.stringify(requestJson) + ') process.exit(8);',
    'if (fs.readFileSync(process.argv[3], "utf8") !== ' + JSON.stringify(wire) + ') process.exit(9);',
    'const host = ' + JSON.stringify(host) + ';',
    hostBehavior, 'console.log(JSON.stringify(host));',
  ].join('\n');
  writeFileSync(engine, code, { mode: 0o700 });
  writeFileSync(tape, wire);
  const engineSha256 = sha(code);
  const view = { runId, studyId, state: 'Executing', status: 'ready', requestSha256, requestJson, engineSha256 };
  const submissions = [];
  const client = {
    async call(name, args) {
      assert.equal(name, 'InspectCexReplay');
      assert.deepEqual(args, { runId });
      return { ...view };
    },
    async apply(name, input, id) {
      assert.equal(name, 'RecordCexReplayResult');
      assert.deepEqual(input.run, { type: 'ResearchRun', id: runId });
      assert.equal(input.requestSha256, requestSha256);
      assert.equal(input.engineSha256, engineSha256);
      submissions.push({ input, id });
      view.status = JSON.parse(input.receiptJson).state;
      view.receiptJson = input.receiptJson;
      view.receiptSha256 = sha(input.receiptJson);
    },
  };
  const run = options => runCexReplay({ client, runId, engine, engineSha256, tape, evidenceDir, ...options });
  return { view, run, dir, marker, evidenceDir, client, submissions, host, tape, engine };
}

test('retains exact host bytes and publishes only a bounded projection after reauthorization', async t => {
  const { view, run, dir, marker, evidenceDir, host, submissions } = setup(t);
  const result = await run();
  assert.equal(result.status, 'completed');
  const bytes = readFileSync(join(dir, 'host-receipt.json'));
  assert.equal(bytes.toString(), JSON.stringify(host) + '\n');
  const receipt = JSON.parse(view.receiptJson);
  assert.equal(receipt.hostReceiptSha256, sha(bytes));
  assert.equal(receipt.positionQty, '-0.1');
  assert.equal(receipt.ledgerCheckpointDigest, sha('checkpoint'));
  assert.equal(result.receiptSha256, sha(readFileSync(join(dir, 'result.json'))));
  assert.equal(view.receiptJson.includes(evidenceDir), false);
  assert.deepEqual(readdirSync(evidenceDir), [requestSha256]);
  assert.deepEqual(await run(), result);
  assert.equal(submissions.length, 1);
  assert.equal(readFileSync(marker, 'utf8'), 'x');
});

test('a terminal status requires a bound remote receipt and matching local evidence', async t => {
  const { run, view, marker, evidenceDir, submissions } = setup(t);
  const completed = await run();
  const { receiptJson, receiptSha256 } = view;
  const receipt = JSON.parse(receiptJson);
  view.receiptJson = JSON.stringify({ ...receipt, positionQty: '0' });
  view.receiptSha256 = sha(view.receiptJson);
  await assert.rejects(run(), /readback mismatch/);
  Object.assign(view, { receiptJson, receiptSha256 });
  assert.deepEqual(await run(), completed);
  const elsewhere = { evidenceDir: join(evidenceDir, 'other') };
  await assert.rejects(run(elsewhere), /missing local replay evidence/);
  view.receiptSha256 = sha('other');
  await assert.rejects(run(elsewhere), /readback mismatch/);
  view.receiptJson = JSON.stringify({ ...receipt, requestSha256: sha('another request') });
  view.receiptSha256 = sha(view.receiptJson);
  await assert.rejects(run(elsewhere), /invalid replay result/);
  delete view.receiptJson;
  await assert.rejects(run(elsewhere), /invalid replay result/);
  assert(!existsSync(elsewhere.evidenceDir));
  assert.equal(submissions.length, 1);
  assert.equal(readFileSync(marker, 'utf8'), 'x');
});

test('blocked or unapproved work cannot start, including a change after staging', async t => {
  const { run, view, client, marker, evidenceDir, submissions } = setup(t);
  view.status = 'pending';
  assert.equal((await run()).status, 'pending');
  view.status = 'ready';
  view.state = 'Stopped';
  assert.equal((await run()).status, 'blocked');
  assert(!existsSync(evidenceDir));
  view.state = 'Executing';
  const inspect = client.call;
  let reads = 0;
  client.call = async (...args) => {
    if (++reads === 2) view.status = 'blocked';
    return inspect(...args);
  };
  await assert.rejects(run(), /authorization changed/);
  assert(!existsSync(marker));
  assert.equal(submissions.length, 0);
});

test('local engine and wire bytes, authority pin and request bytes must all match', async t => {
  const { run, view, engine, tape, marker, submissions } = setup(t);
  await assert.rejects(run({ engineSha256: sha('other') }), /identity/);
  view.requestJson += ' ';
  await assert.rejects(run(), /identity/);
  view.requestJson = requestJson;
  writeFileSync(tape, 'wrong');
  await assert.rejects(run(), /digest mismatch/);
  writeFileSync(tape, wire);
  writeFileSync(engine, 'wrong');
  await assert.rejects(run(), /digest mismatch/);
  assert(!existsSync(marker));
  assert.equal(submissions.length, 0);
});

test('transport retry reuses exact local evidence and request ID without rerunning the host', async t => {
  const { run, client, submissions, marker } = setup(t);
  const apply = client.apply;
  client.apply = async (_, input, id) => {
    submissions.push({ input, id });
    throw new Error('transport');
  };
  await assert.rejects(run(), /transport/);
  client.apply = apply;
  assert.equal((await run()).status, 'completed');
  assert.deepEqual(submissions[0], submissions[1]);
  assert.equal(readFileSync(marker, 'utf8'), 'x');
});

test('failures record only the code and terminal readback must match', async t => {
  for (const [code, behavior] of [
    ['host_failed', 'console.error("local-only"); process.exit(9);'],
    ['timeout', 'while (true) {}'],
    ['invalid_receipt', 'host.summary.fixture_sha256 = "0".repeat(64);'],
    ['invalid_receipt', 'host.summary.max_event_ts_us++;'],
    ['invalid_receipt', 'host.summary.min_event_ts_us++;'],
    ['invalid_receipt', 'host.summary.event_count = 0;'],
    ['invalid_receipt', 'host.summary.event_count = 1;'],
    ['invalid_receipt', 'host.summary.event_count = 100001;'],
    ['invalid_receipt', 'host.account.totalFeesUsd = "-0.01";'],
  ]) {
    const { run, view } = setup(t, behavior);
    const result = await run(code === 'timeout' ? { timeoutMs: 100 } : {});
    assert.equal(result.status, 'failed');
    assert.deepEqual(JSON.parse(view.receiptJson), {
      schema: 'monday.cex_replay.result.v1', state: 'failed', requestSha256,
      engineSha256: view.engineSha256, failureCode: code,
    });
  }
  const { run, view, client } = setup(t);
  const apply = client.apply;
  client.apply = async (...args) => { await apply(...args); view.receiptSha256 = sha('changed'); };
  await assert.rejects(run(), /readback mismatch/);
  await assert.rejects(run(), /readback mismatch/);
});

test('dry run executes the approved host without publishing or retaining evidence', async t => {
  const { run, view, marker, evidenceDir, submissions } = setup(t);
  const result = await run({ dryRun: true });
  assert.equal(result.runId, runId);
  assert.equal(result.status, 'preview');
  assert.equal(result.preview.state, 'completed');
  assert.equal(result.preview.positionQty, '-0.1');
  assert.equal(view.status, 'ready');
  assert.equal(submissions.length, 0);
  assert.deepEqual(readdirSync(evidenceDir), []);
  assert.equal(readFileSync(marker, 'utf8'), 'x');
  const real = await run();
  assert.equal(real.status, 'completed');
  assert.deepEqual(await run({ dryRun: true }), real);
  assert.equal(submissions.length, 1);
  assert.equal(readFileSync(marker, 'utf8'), 'xx');
});

test('dry run rechecks authority before and after computation and excludes concurrent work', async t => {
  const { run, view, client, marker, evidenceDir, submissions } = setup(t);
  const inspect = client.call;
  for (const revokeAt of [2, 3]) {
    let reads = 0;
    view.status = 'ready';
    client.call = async (...args) => {
      if (++reads === revokeAt) {
        if (reads === 3) {
          client.call = inspect;
          await assert.rejects(run({ dryRun: true }), { code: 'EEXIST' });
          await assert.rejects(run(), { code: 'ENOENT' });
        }
        view.status = 'blocked';
      }
      return inspect(...args);
    };
    await assert.rejects(run({ dryRun: true }), /authorization changed/);
    assert.deepEqual(readdirSync(evidenceDir), []);
  }
  assert.equal(readFileSync(marker, 'utf8'), 'x');
  assert.equal(submissions.length, 0);
});

test('dry run reports invalid receipts and leaves no terminal failure', async t => {
  const { run, view, evidenceDir, submissions } = setup(t, 'host.summary.stale_frames = 1;');
  const result = await run({ dryRun: true });
  assert.equal(result.preview.failureCode, 'invalid_receipt');
  assert.deepEqual(readdirSync(evidenceDir), []);
  assert.equal(view.status, 'ready');
  assert.equal(submissions.length, 0);
});

test('refuses another experiment even under the same study', async t => {
  const { run, view, marker } = setup(t);
  view.runId = 'gov:run:' + sha('another');
  await assert.rejects(run(), /wrong research run/);
  await assert.rejects(run({ runId: view.runId, client: { call: async () => view } }), /invalid request or engine identity/);
  assert.equal(existsSync(marker), false);
});
