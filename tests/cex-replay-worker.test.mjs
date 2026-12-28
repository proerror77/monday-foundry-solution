import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import {
  existsSync, lstatSync, mkdtempSync, readFileSync, readdirSync, rmSync, symlinkSync, writeFileSync,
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

function setup(t, hostBehavior = '', payload = request) {
  const requestJson = JSON.stringify(payload);
  const requestSha256 = sha(requestJson);
  const runId = 'gov:run:' + requestSha256;
  const folder = mkdtempSync(join(tmpdir(), 'cex-replay-test-'));
  t.after(() => rmSync(folder, { force: true, recursive: true }));
  const tape = join(folder, 'tape.ndjson');
  const engine = join(folder, 'fake-host');
  const marker = join(folder, 'starts');
  const evidenceDir = join(folder, 'evidence');
  const dir = join(evidenceDir, requestSha256);
  const host = {
    schema: 'monday.cex_replay.receipt.v1', engine: 'hft-runtime/ReplayDriver',
    studyId, splitId: payload.splitId, requestSha256,
    summary: {
      crossed_frames: 0, gapped_frames: 0, stale_frames: 0,
      fixture_sha256: sha(wire), frame_count: 2, event_count: 2, order_count: 1,
      fill_count: 1, cancel_count: 0, min_event_ts_us: payload.fromUs, max_event_ts_us: payload.toUs - 1000,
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
    payload.schema === 'monday.cex_replay.forward_request.v1' ? [
      'if (process.argv.length !== 5 || fs.realpathSync(process.argv[4]) !== process.cwd() + "/forward-permit.json") process.exit(10);',
      'if ((fs.statSync(process.argv[4]).mode & 0o777) !== 0o400) process.exit(11);',
      'host.forwardPermitSha256 = require("node:crypto").createHash("sha256").update(fs.readFileSync(process.argv[4])).digest("hex");',
    ].join('\n') : 'if (process.argv.length !== 4) process.exit(12);',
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
      assert.deepEqual(Object.keys(input).sort(), ['engineSha256', 'receiptJson', 'requestSha256', 'run']);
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

// The synthetic host checks byte staging only. The Rust suite checks Ed25519.
function forwardSetup(t, behavior) {
  const fromUs = Date.parse('2027-01-03T00:00:00Z') * 1000;
  const x = setup(t, behavior, {
    ...request, schema: 'monday.cex_replay.forward_request.v1', fromUs, toUs: fromUs + 10_000_000,
  });
  const path = x.engine + '.permit';
  const permit = {
    schema: 'monday.cex_replay.forward_permit.v1', requestSha256: x.view.requestSha256,
    engineSha256: x.view.engineSha256, replicationDigest: sha('plan'), auditDigest: sha('review'),
    signatureHex: 'ab'.repeat(64),
  };
  const bytes = JSON.stringify(permit, null, 2) + '\n';
  writeFileSync(path, bytes);
  Object.assign(x.view, {
    forwardPermitSha256: sha(bytes), replicationDigest: permit.replicationDigest, forwardAuditDigest: permit.auditDigest,
  });
  return { ...x, path, permit, bytes, run: options => x.run({ forwardPermit: path, ...options }) };
}

const afterWindows = t => t.mock.timers.enable({ apis: ['Date'], now: Date.parse('2027-01-06T00:00:00Z') });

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

test('forward replay binds the exact reviewed file in preview, projected receipt and durable evidence', async t => {
  afterWindows(t);
  const { run, view, bytes, dir, marker, submissions, evidenceDir, permit } = forwardSetup(t);
  const preview = await run({ dryRun: true });
  assert.equal(preview.preview.state, 'completed');
  assert.equal(preview.preview.forwardPermitSha256, sha(bytes));
  assert.equal(submissions.length, 0);
  assert.deepEqual(readdirSync(evidenceDir), []);

  const completed = await run();
  assert.equal(completed.status, 'completed');
  const saved = join(dir, 'forward-permit.json');
  assert.equal(readFileSync(saved, 'utf8'), bytes);
  assert.equal(lstatSync(saved).mode & 0o777, 0o400);
  const host = readFileSync(join(dir, 'host-receipt.json'));
  assert.equal(JSON.parse(host).forwardPermitSha256, sha(bytes));
  assert.equal(JSON.parse(view.receiptJson).forwardPermitSha256, sha(bytes));
  assert.equal(JSON.parse(view.receiptJson).hostReceiptSha256, sha(host));
  assert.equal(view.receiptJson.includes(permit.signatureHex), false);
  assert.deepEqual(await run(), completed);
  await assert.rejects(run({ forwardPermit: undefined }), /forward permit required/);
  view.forwardAuditDigest = sha('another audit');
  await assert.rejects(run(), /input review/);
  assert.equal(submissions.length, 1);
  assert.equal(readFileSync(marker, 'utf8'), 'xx');
});

test('preflight rejects wrong channel, invalid or extra fields, duplicate keys and unreviewed permits', async t => {
  afterWindows(t);
  const { run, view, bytes, permit, path, marker, submissions, evidenceDir } = forwardSetup(t);
  const historical = setup(t);
  await assert.rejects(historical.run({ forwardPermit: path }), /unexpected forward permit/);
  assert(!existsSync(historical.marker));
  await assert.rejects(run({ forwardPermit: undefined }), /forward permit required/);
  writeFileSync(path, bytes.trim());
  await assert.rejects(run(), /input review/);
  for (const data of [
    '', 'not-json', bytes.padEnd(4097), bytes.replace('{', '{"signatureHex":"wrong",'),
    ...[
      { schema: 'monday.cex_replay.request.v1' }, { signatureHex: undefined }, { signatureHex: 'AB'.repeat(64) },
      { signatureHex: [permit.signatureHex] }, { engineSha256: sha('other') }, { requestSha256: sha('other') },
      { replicationDigest: sha('other') }, { auditDigest: sha('other') }, { extra: 'unexpected' },
    ].map(change => JSON.stringify({ ...permit, ...change })),
  ]) {
    writeFileSync(path, data);
    view.forwardPermitSha256 = sha(data);
    await assert.rejects(run(), /invalid replay evidence file|invalid forward permit|input review/);
  }
  writeFileSync(path, bytes);
  view.forwardPermitSha256 = sha(bytes);
  symlinkSync(path, path + '.link');
  await assert.rejects(run({ forwardPermit: path + '.link' }), { code: 'ELOOP' });
  assert(!existsSync(marker));
  assert(!existsSync(evidenceDir));
  assert.equal(submissions.length, 0);
});

test('a blocked forward pickup stops preview and execution before launch on either authorization read', async t => {
  afterWindows(t);
  for (const dryRun of [true, false]) {
    for (const deniedRead of [1, 2]) {
      const { run, client, view, marker, submissions, evidenceDir } = forwardSetup(t);
      const inspect = client.call;
      let reads = 0;
      client.call = async (...args) => ++reads === deniedRead ? { runId: view.runId, status: 'blocked' } : inspect(...args);
      if (deniedRead === 1) assert.equal((await run({ dryRun })).status, 'blocked');
      else await assert.rejects(run({ dryRun }), /authorization changed/);
      assert.equal(reads, deniedRead);
      assert(!existsSync(marker));
      assert.equal(submissions.length, 0);
      if (existsSync(evidenceDir)) assert.deepEqual(readdirSync(evidenceDir), []);
    }
  }
});

test('the second read rejects any changed input review or a replaced permit before launch', async t => {
  afterWindows(t);
  for (const field of ['replicationDigest', 'forwardAuditDigest', 'forwardPermitSha256', 'file']) {
    const { run, client, view, marker, path, bytes, submissions, evidenceDir } = forwardSetup(t);
    const inspect = client.call;
    let reads = 0;
    client.call = async (...args) => {
      if (++reads === 2) {
        if (field === 'file') writeFileSync(path, bytes.trim());
        else view[field] = sha('changed');
      }
      return inspect(...args);
    };
    await assert.rejects(run(), /authorization changed|forward permit changed/);
    assert.equal(reads, 2);
    assert(!existsSync(marker));
    assert.deepEqual(readdirSync(evidenceDir), []);
    assert.equal(submissions.length, 0);
  }
});

test('failed forward results retain the review pin and cannot be reissued or rebound', async t => {
  afterWindows(t);
  for (const [behavior, code] of [
    ['delete host.forwardPermitSha256;', 'invalid_receipt'],
    ['host.forwardPermitSha256 = "0".repeat(64);', 'invalid_receipt'],
    ['process.exit(3);', 'host_failed'],
  ]) {
    const { run, view, marker, submissions } = forwardSetup(t, behavior);
    const result = await run();
    assert.equal(result.status, 'failed');
    const receipt = JSON.parse(view.receiptJson);
    assert.equal(receipt.forwardPermitSha256, view.forwardPermitSha256);
    assert.equal(receipt.failureCode, code);
    assert.deepEqual(await run(), result);
    view.receiptJson = JSON.stringify({ ...receipt, forwardPermitSha256: sha('wrong permit') });
    view.receiptSha256 = sha(view.receiptJson);
    await assert.rejects(run(), /invalid replay result/);
    assert.equal(readFileSync(marker, 'utf8'), 'x');
    assert.equal(submissions.length, 1);
  }
});

test('a lost submission cannot replay or reuse altered local forward evidence', async t => {
  afterWindows(t);
  const { run, client, marker, dir, bytes, submissions, path } = forwardSetup(t);
  const apply = client.apply;
  client.apply = async () => { throw new Error('transport'); };
  await assert.rejects(run(), /transport/);
  client.apply = apply;
  const saved = join(dir, 'forward-permit.json');
  rmSync(saved);
  writeFileSync(saved, bytes.trim());
  await assert.rejects(run(), /conflicting local permit/);
  assert.equal(submissions.length, 0);
  rmSync(saved);
  writeFileSync(saved, bytes, { mode: 0o400 });
  assert.equal((await run()).status, 'completed');
  rmSync(saved);
  symlinkSync(path, saved);
  await assert.rejects(run(), { code: 'ELOOP' });
  assert.equal(readFileSync(marker, 'utf8'), 'x');
  assert.equal(submissions.length, 1);
});

test('a changed forward review in the terminal readback is rejected', async t => {
  afterWindows(t);
  const { run, client, view, marker, submissions } = forwardSetup(t);
  const apply = client.apply;
  client.apply = async (...args) => {
    await apply(...args);
    view.replicationDigest = sha('other set');
  };
  await assert.rejects(run(), /readback mismatch/);
  assert.equal(submissions.length, 1);
  assert.equal(readFileSync(marker, 'utf8'), 'x');
});
