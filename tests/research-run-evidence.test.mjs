import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { collectResearchDomain, loadDomainManifestFromDir, verifyManifestIndex } from '../solution-v2/integrations/domain-collectors.mjs';
import { validateDomainRows } from '../solution-v2/integrations/domain-store.mjs';

const digest = bytes => createHash('sha256').update(bytes).digest('hex');
const writeJson = (path, data) => writeFileSync(path, JSON.stringify(data));
const root = t => {
  const path = mkdtempSync(join(tmpdir(), 'r10-evidence-'));
  t.after(() => rmSync(path, { recursive: true, force: true }));
  return path;
};
const slug = 'r10-study';
const planVersionId = `plan:${slug}:v2`;
const dataset = 'dataset-version-r10';
const datasetDigest = 'a'.repeat(64);
const leaseSuffix = n => `00000000-0000-4000-8000-${String(n).padStart(12, '0')}`;
const resultsName = 'extracted/out/rsi_r10_results.json';

function prepareAttempt(base, run, lease = run) {
  const path = join(base, 'runs', slug, `admission.${run}`);
  mkdirSync(join(path, 'inputs/lib'), { recursive: true });
  mkdirSync(join(path, 'extracted/out'), { recursive: true });
  const files = {
    'config.json': JSON.stringify({
      study_id: slug, title: 'R10 fixture',
      worker: 'pipeline_worker_r10.py',
      governance: { plan_version: 2, dataset_version_id: dataset, zero_fit_evidence_id: 'ev-zero-fit' },
      dataset: { sha256: datasetDigest },
      universe: { directive_refs: ['LD-1'] },
      r10: { costs_one_way_bps: { vip0_mixed: 4, vip0_taker: 7, vip0_maker: 2 } },
    }),
    'pipeline_worker_r10.py': '# frozen worker',
    'lib/stats_gates.py': '# frozen shared library',
  };
  for (const [name, bytes] of Object.entries(files)) writeFileSync(join(path, 'inputs', name), bytes);
  const leaseId = `lease:${slug}:${leaseSuffix(lease)}`;
  const receipt = {
    mode: 'lease-authorized', studyId: `study:${slug}`, planVersionId, leaseId,
    codeDigest: digest(JSON.stringify(Object.entries(files).map(([name, bytes]) => [name, digest(bytes)]))),
    zeroFitEvidenceId: 'ev-zero-fit', addressedDirectives: ['LD-1'],
  };
  writeJson(join(path, 'foundry_gate_receipt.json'), receipt);
  const metrics = { total_return_pct: -1, ann_sharpe: -1, max_dd_pct: 1, btc_corr: 0.1, daily_p_le_0: 0.8, net_ex_top2_pct: -1 };
  const split = {
    tiers: { vip0_mixed: metrics, vip0_taker: metrics, vip0_maker: metrics },
    mean_ex_ante_beta: 0.1,
  };
  const results = {
    study_id: slug, title: 'R10 fixture', completed_at_utc: '2026-12-08T00:00:00Z', elapsed_s: 1,
    dataset_sha256: datasetDigest, fresh_forward_holdout_from: '2026-12-09T00:00:00Z',
    ridge_coefs: { baseline: {}, challenger: {} },
    val_selected_neutral_arm: 'A1',
    r10_gates: { some_gate: false }, r10_pass: false,
    arms: { A0: { val: split, test: split }, A1: { val: split, test: split } },
  };
  writeJson(join(path, resultsName), results);
  return { path, receipt, results };
}

const runPython = (script, ...args) => execFileSync('python3', [script, ...args], { stdio: ['ignore', 'pipe', 'pipe'] });
const emit = path => runPython('research-pipeline/lib/seam_emitter_r10.py', path);
const consolidate = base => runPython('research-pipeline/consolidate_seam.py', '--base-dir', base);

test('Research Source accepts two lease-scoped R10 attempts under the same approved plan', t => {
  const base = root(t);
  const attempts = [prepareAttempt(base, 1), prepareAttempt(base, 2)];
  for (const { path } of attempts) emit(path);
  consolidate(base);

  const dir = join(base, 'consolidated-seam');
  const index = verifyManifestIndex(dir, { domains: ['Research'], requireIndex: true });
  const collected = collectResearchDomain(loadDomainManifestFromDir(dir, 'Research', { index }));
  assert.equal(collected.complete, true, JSON.stringify(collected.inputs));
  validateDomainRows(collected.rows, 'Research');
  const props = kind => collected.rows.filter(row => row.kind === kind).map(row => row.properties);
  const [experiment] = props('Experiment');
  assert.equal(props('Experiment').length, 1);
  assert.equal(experiment.planVersionRef, planVersionId);
  assert.deepEqual(experiment.datasetVersionRefs, [dataset]);
  assert.equal(experiment.codeDigest, attempts[0].receipt.codeDigest);

  for (const [i, attempt] of attempts.entries()) {
    const run = props('ExperimentRun').find(row => row.externalRunId === attempt.receipt.leaseId);
    assert.equal(run.runId, `src:run-${leaseSuffix(i + 1)}`);
    assert.equal(run.experimentRef, experiment.experimentId);
    assert.equal(run.receiptRef, `rcpt:rel:${attempt.receipt.leaseId}`);
    const artifact = props('ResearchArtifact').find(row => row.runRef === run.runId);
    assert.equal(artifact.digest, digest(readFileSync(join(attempt.path, resultsName))));
    const report = props('BacktestReport').find(row => row.artifactRefs.includes(artifact.artifactId));
    assert.deepEqual(report.markings, ['FOLD_VALIDATION']);
    assert.match(report.volumeSummary, /2 fitted model variants, 2 strategy arms, 12 scored/);
    assert.equal(props('Evidence').find(row => row.reportRef === report.reportId).studyRef, `study:${slug}`);
  }
});

test('R10 will not emit results from changed approved inputs or a wrong dataset', t => {
  const base = root(t);
  const changed = prepareAttempt(base, 1);
  writeFileSync(join(changed.path, 'inputs/lib/stats_gates.py'), '# changed after approval');
  assert.throws(() => emit(changed.path), /does not match staged research inputs/);

  const other = prepareAttempt(base, 2);
  other.results.dataset_sha256 = 'b'.repeat(64);
  writeJson(join(other.path, resultsName), other.results);
  assert.throws(() => emit(other.path), /does not match the approved study and dataset/);
});

test('R10 refuses to count an arm with missing cost results', t => {
  const attempt = prepareAttempt(root(t), 1);
  delete attempt.results.arms.A0;
  attempt.results.arms.A0 = { val: attempt.results.arms.A1.val };
  writeJson(join(attempt.path, resultsName), attempt.results);
  assert.throws(() => emit(attempt.path), /missing a scored partition or cost tier/);
});

test('Consolidation rejects changed artifact bytes and duplicate lease identities', t => {
  const base = root(t);
  const first = prepareAttempt(base, 1);
  emit(first.path);
  writeFileSync(join(first.path, resultsName), '{}');
  assert.throws(() => consolidate(base), /Research result digest mismatch/);
  writeJson(join(first.path, resultsName), first.results);
  emit(prepareAttempt(base, 2, 1).path);
  assert.throws(() => consolidate(base), /Conflicting immutable research record/);
});

test('explicit historical runs remain in the consolidated inventory and missing entries block publication', t => {
  const base = root(t);
  const dir = join(base, 'runs/rsi-r11-example/seam-manifest');
  mkdirSync(dir, { recursive: true });
  writeJson(join(dir, 'research.json'), { records: { Experiment: [{ experimentId: 'src:legacy-example' }] } });
  writeJson(join(base, 'legacy-runs.json'), { r11: 'rsi-r11-example' });
  consolidate(base);
  const document = JSON.parse(readFileSync(join(base, 'consolidated-seam/research.json')));
  assert.equal(document.records.Experiment[0].experimentId, 'src:legacy-example');
  writeJson(join(base, 'legacy-runs.json'), { r11: 'rsi-r11-missing' });
  assert.throws(() => consolidate(base), /Missing or redirected/);
});
