import assert from 'node:assert/strict';
import { execFile, execFileSync } from 'node:child_process';
import { createServer } from 'node:http';
import { once } from 'node:events';
import { promisify } from 'node:util';
import { randomUUID } from 'node:crypto';
import { mkdir, mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import test from 'node:test';
import { colabProof } from '../research-pipeline/research.mjs';
import { sha, colabOutputs, outputPlan } from '../research-pipeline/research_outputs.mjs';
import { collectResearchDomain, loadDomainManifestFromDir, verifyManifestIndex } from '../solution-v2/integrations/domain-collectors.mjs';
import { validateDomainRows } from '../solution-v2/integrations/domain-store.mjs';

const hash = x => sha(JSON.stringify(x));
const spec = ['ML', 'DL', 'RL'].map(family => ({
  family, path: family + '.bin', modelName: 'example-' + family, modelVersion: '2.1',
}));
async function prepare(t, models = spec) {
  const base = await mkdtemp(join(tmpdir(), 'research-readback-'));
  t.after(() => rm(base, { recursive: true, force: true }));
  const dir = join(base, 'runs', 'example', 'admission.t1');
  const out = join(dir, 'extracted/out');
  await mkdir(out, { recursive: true });
  await mkdir(join(dir, 'inputs/lib'), { recursive: true });
  const worker = 'pipeline_worker_fixture.py';
  const cfg = { study_id: 'example', worker, dataset: { sha256: sha('test dataset') },
    governance: { dataset_version_id: 'test-data', outputs: { report: 'result.json', models } } };
  await writeFile(join(dir, 'inputs/config.json'), JSON.stringify(cfg));
  await writeFile(join(dir, 'inputs', worker), 'worker');
  const codeDigest = hash([['config.json', hash(cfg)], [worker, sha('worker')]]);
  const studyId = 'study:example';
  const planVersionId = 'plan:example:v1';
  const leaseId = 'lease:example:' + randomUUID();
  const sessionName = 'test-session';
  const poolRef = 'test-pool';
  const receipt = { studyId, planVersionId, leaseId, codeDigest, mode: 'lease-authorized' };
  await writeFile(join(dir, 'foundry_gate_receipt.json'), JSON.stringify(receipt));
  await writeFile(join(out, 'result.json'), JSON.stringify({
    study_id: cfg.study_id, dataset_sha256: cfg.dataset.sha256, accepted: false,
  }));
  for (const { path } of models) await writeFile(join(out, path), 'frozen model ' + path);
  const manifest = { complete: true, records: {
    BacktestReport: [{ reportId: 'report', version: '1', title: 'test', markings: ['FOLD_VALIDATION'] }],
    Evidence: [{ evidenceId: 'evidence', title: 'test', reportRef: 'report', source: 'local:test', kind: 'test' }],
    Finding: [{ findingId: 'finding', title: 'test', evidenceRefs: ['evidence'], statement: 'negative',
      verdict: 'refutes', markings: ['FOLD_VALIDATION'] }],
  } };
  await mkdir(join(dir, 'seam-manifest'));
  await writeFile(join(dir, 'seam-manifest/research.json'), JSON.stringify(manifest));
  const data = { complete: true, records: { Dataset: [{ datasetId: 'src:sample-data', title: 'Sample dataset' }] } };
  await writeFile(join(dir, 'seam-manifest/data.json'), JSON.stringify(data));
  await writeFile(join(dir, 'seam-manifest/learning_directive.json'), JSON.stringify({ directiveId: 'test-directive' }));
  await writeFile(join(dir, 'seam-manifest/manifest-index.json'), JSON.stringify({
    schemaVersion: 'monday-foundry-seam/v1',
    domains: { Data: { file: 'data.json', sha256: hash(data) }, Research: { file: 'research.json', sha256: hash(manifest), complete: true, recordCount: 3 } },
  }));
  const outputs = await colabOutputs(dir);
  const start = '2026-02-01T01:00:00.000Z', end = '2026-02-01T01:10:00.000Z';
  const receiptFields = { providerRef: 'colab', externalId: sessionName, verifiedSource: 'colab-cli:adc' };
  const rows = {
    ResearchPlanVersion: { planVersionId, studyRef: studyId, codeDigest, budgetRef: 'budget', approvalState: 'approved',
      datasetVersionRefs: ['test-data'], proposedBy: 'research', approvedBy: 'operator' },
    DatasetVersion: { snapshotId: 'test-data', hash: cfg.dataset.sha256 },
    ComputeLease: { leaseId, state: 'Reconciled', studyRef: studyId, budgetRef: 'budget', poolRef,
      expiresAt: end, externalLeaseId: sessionName, allocationReceiptRef: 'rcpt:alloc:' + leaseId, releaseReceiptRef: 'rcpt:rel:' + leaseId },
    allocation: { ...receiptFields, receiptId: 'rcpt:alloc:' + leaseId, operationId: 'AllocateCompute',
      status: 'allocated', observedAt: start, payloadDigest: hash({ leaseId, planVersionId, codeDigest, sessionName, poolRef, observedAt: start }) },
    release: { ...receiptFields, receiptId: 'rcpt:rel:' + leaseId, operationId: 'ReleaseCompute',
      status: 'released', observedAt: end, payloadDigest: hash({ leaseId, sessionName, exitCode: 0, observedAt: end, outputsDigest: hash(outputs) }) },
  };
  const runs = [], artifacts = [];
  const reader = {
    async query({ type, where }) {
      const properties = type === 'ExecutionReceipt' ? (where.receiptId.startsWith('rcpt:alloc:') ? rows.allocation : rows.release) : rows[type];
      return { items: [{ properties }] };
    },
    async service(service, args) {
      if (service === 'get_training_run') return runs.find(x => x.id === args.trainingRunId);
      if (service === 'get_model_artifact') return artifacts.find(x => args.artifactId ?
        x.id === args.artifactId : x.modelName === args.modelName && x.modelVersion === args.modelVersion);
      assert.fail('Unexpected reader service ' + service);
    },
  };
  const writer = {
    async service(service, args) {
      if (service === 'list_training_runs') return { items: runs.filter(x => x.modelName === args.modelName && x.targetVersion === args.targetVersion) };
      if (service === 'register_training_run') {
        runs.push({ ...args, ontology: 'MondayV2', id: randomUUID() });
        return runs.at(-1);
      }
      if (service === 'complete_training_run') {
        const run = runs.find(x => x.id === args.trainingRunId);
        assert.equal(run.status, 'running');
        run.status = args.status;
        return run;
      }
      if (service === 'register_model_artifact') {
        if (!artifacts.some(x => x.trainingRunId === args.trainingRunId)) artifacts.push({ ...args, ontology: 'MondayV2', id: randomUUID() });
        return artifacts.at(-1);
      }
      return reader.service(service, args);
    },
  };
  return { base, dir, out, reader, writer, runs, artifacts, rows };
}

test('approved multi-model Colab publication resumes, reads native identities back, and feeds the Research source', async t => {
  const { base, dir, reader, writer, runs, artifacts, out } = await prepare(t);
  const proof = await colabProof(reader, dir, writer);
  assert.equal(proof.invocationId, null);
  assert.deepEqual(proof.models.map(x => x.family), ['ML', 'DL', 'RL']);
  assert.deepEqual(await colabProof(reader, dir, writer), proof);
  assert.deepEqual(await colabProof(reader, dir), proof);
  assert.equal(runs.length, 3);
  assert.equal(artifacts.length, 3);
  await writeFile(join(dir, 'registry-readback.json'), JSON.stringify(proof));
  const tokenFile = join(base, 'test-token');
  await writeFile(tokenFile, 'test-reader');
  const server = createServer(async (req, res) => {
    let body = '';
    for await (const chunk of req) body += chunk;
    const data = JSON.parse(body);
    assert.equal(req.headers.authorization, 'Bearer test-reader');
    const result = data.query ? await reader.query(data.query) : await reader.service(req.url.split('/').at(-1), data);
    res.end(JSON.stringify(result));
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => server.close());
  const env = { ...process.env, FOUNDRY_RESEARCH_TOKEN_FILE: tokenFile, FOUNDRY_URL: 'http://127.0.0.1:' + server.address().port };
  const sync = () => promisify(execFile)('python3', ['research-pipeline/consolidate_seam.py', '--base-dir', base], { env });
  await sync();
  const bundle = join(base, 'consolidated-seam');
  const resultData = JSON.parse(await readFile(join(bundle, 'data.json')));
  assert.equal(resultData.complete, false);
  assert.equal(resultData.records.Dataset[0].datasetId, 'src:sample-data');
  assert.equal(JSON.parse(await readFile(join(bundle, 'learning_directives.json')))[0].directiveId, 'test-directive');
  const index = verifyManifestIndex(bundle, { domains: ['Research'], requireIndex: true });
  const result = collectResearchDomain(loadDomainManifestFromDir(bundle, 'Research', { index }));
  validateDomainRows(result.rows, 'Research');
  assert.equal(result.rows.filter(x => x.kind === 'ResearchArtifact').length, 4);
  assert.equal(result.rows.filter(x => x.kind === 'Finding').length, 1);
  await writeFile(join(dir, 'registry-readback.json'), JSON.stringify({ ...proof, outputDigest: sha('different') }));
  await assert.rejects(sync, /Registry readback changed/);
  await writeFile(join(dir, 'registry-readback.json'), JSON.stringify(proof));
  await writeFile(join(out, 'DL.bin'), 'different');
  await assert.rejects(sync, /do not bind/);
  await assert.rejects(colabProof(reader, dir, writer), /do not bind/);
});

test('diagnostic results require no model or registry write', async t => {
  const { dir, reader } = await prepare(t, []);
  const proof = await colabProof(reader, dir);
  assert.equal(proof.operation, 'diagnostic');
  assert.deepEqual(proof.models, []);
});

test('approval, receipt and version conflicts and inconsistent independent readback fail closed', async t => {
  const { dir, reader, writer, rows, runs, artifacts, out } = await prepare(t);
  for (const [row, name, replacement] of [
    [rows.ResearchPlanVersion, 'approvedBy', 'research'], [rows.ComputeLease, 'state', 'Failed'],
    [rows.release, 'payloadDigest', sha('wrong')], [rows.DatasetVersion, 'hash', sha('wrong')],
  ]) {
    const original = row[name];
    row[name] = replacement;
    await assert.rejects(colabProof(reader, dir, writer));
    row[name] = original;
  }
  assert.equal(runs.length, 0);
  await colabProof(reader, dir, writer);
  runs[0].metadata = {};
  await assert.rejects(colabProof(reader, dir, writer), /different training evidence/);
  artifacts[0].artifactDigest = sha('wrong');
  await assert.rejects(colabProof(reader, dir), /Model artifact mismatch/);
  await writeFile(join(out, 'unapproved.pt'), 'additional weights');
  await assert.rejects(colabProof(reader, dir, writer), /Undeclared/);
});

test('CLI validates output paths and unique model versions before compute', async () => {
  const validate = file => execFileSync(process.execPath, ['research-pipeline/research.mjs', 'validate',
    'research-pipeline/configs/' + file], { stdio: 'pipe' }).toString().trim();
  assert.equal(validate('rsi_r10_beta_neutral_ortho.json'), '0');
  const config = JSON.parse(await readFile('research-pipeline/configs/rsi_r8_hardened_wick.json'));
  assert.equal(outputPlan(config).models.length, 1);
  assert.equal(validate('rsi_r8_hardened_wick.json'), '1');
  const reject = models => assert.throws(() => outputPlan({
    worker: 'pipeline_worker_custom.py', governance: { outputs: { report: 'output.json', models } },
  }));
  const study_id = 's'.repeat(100);
  const prefix = 'local:rsi-pipeline/runs/' + study_id + '/admission.XXXXXXXX/extracted/out/';
  const longReport = n => outputPlan({ study_id, worker: 'pipeline_worker_custom.py',
    governance: { outputs: { report: 'x'.repeat(n - prefix.length - 5) + '.json', models: spec } } });
  assert.doesNotThrow(() => longReport(200));
  assert.throws(() => longReport(201), /storage reference/);
  reject([{ ...spec[0], path: '../weights' }]);
  reject([spec[0], { ...spec[0], path: 'other' }]);
});
