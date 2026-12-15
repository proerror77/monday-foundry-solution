// An output is a file from the approved worker. Never load executable model bytes here.
import { createHash } from 'node:crypto';
import { createReadStream } from 'node:fs';
import { readFile, readdir, realpath, stat } from 'node:fs/promises';
import { join, resolve } from 'node:path';

export const sha = bytes => createHash('sha256').update(bytes).digest('hex');
export function check(value, reason) {
  if (!value) throw new Error(reason);
}

export function outputPlan(cfg) {
  const reports = {
    'pipeline_worker.py': 'rsi_r4_results.json',
    'pipeline_worker_dual.py': 'rsi_r5_dual_results.json',
    'pipeline_worker_r9.py': 'rsi_r9_results.json',
    'pipeline_worker_r10.py': 'rsi_r10_results.json',
  };
  const worker = cfg.worker ?? 'pipeline_worker.py';
  const plan = cfg.governance?.outputs === undefined ? { report: reports[worker], models: [] } : cfg.governance.outputs;
  const pathOK = path => typeof path === 'string' && path.length <= 160 &&
    path.split('/').every(part => /^[a-zA-Z0-9][a-zA-Z0-9._-]*$/.test(part));
  check(pathOK(plan?.report) && plan.report.endsWith('.json') && Array.isArray(plan.models),
    'Declare a JSON report and model list for the approved output plan');
  const reportRef = 'local:rsi-pipeline/runs/' + cfg.study_id + '/admission.XXXXXXXX/extracted/out/' + plan.report;
  check(reportRef.length <= 200, 'Research report storage reference exceeds 200 characters');
  if (worker in reports) {
    check(plan.report === reports[worker] && !plan.models.length, 'Unexpected outputs for diagnostic worker');
  }
  const paths = new Set([plan.report]);
  check(plan.auxiliary === undefined || Array.isArray(plan.auxiliary), 'Expected an auxiliary file list');
  for (const path of plan.auxiliary ?? []) {
    check(pathOK(path) && !paths.has(path), 'Invalid auxiliary path');
    paths.add(path);
  }
  const versions = new Set();
  for (const model of plan.models) {
    const { path, family, modelName, modelVersion } = model;
    const version = JSON.stringify([modelName, modelVersion]);
    check(pathOK(path) && !paths.has(path) && !versions.has(version) &&
      (model.digestField === undefined || /^[a-zA-Z0-9_]+$/.test(model.digestField)) &&
      ['ML', 'DL', 'RL'].includes(family) &&
      typeof modelName === 'string' && /^[A-Za-z0-9][A-Za-z0-9_.:-]{0,79}$/.test(modelName) &&
      typeof modelVersion === 'string' && /^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$/.test(modelVersion),
    'Invalid or duplicate approved model path, family or version');
    paths.add(path);
    versions.add(version);
  }
  return plan;
}

export async function colabOutputs(attempt) {
  const root = await realpath(attempt);
  const inputs = join(root, 'inputs');
  const config = await readFile(join(inputs, 'config.json'));
  const cfg = JSON.parse(config);
  const plan = outputPlan(cfg);
  const worker = cfg.worker ?? 'pipeline_worker.py';
  check(/^pipeline_worker[A-Za-z0-9_]*\.py$/.test(worker), 'Invalid staged worker');
  const libs = (await readdir(join(inputs, 'lib'))).filter(name => name.endsWith('.py')).sort();
  const hashes = [['config.json', sha(config)]];
  for (const name of [worker, ...libs.map(name => 'lib/' + name)]) {
    hashes.push([name, sha(await readFile(join(inputs, name)))]);
  }
  const codeDigest = sha(JSON.stringify(hashes));
  const receipt = JSON.parse(await readFile(join(root, 'foundry_gate_receipt.json')));
  const { studyId, planVersionId, leaseId } = receipt;
  check(receipt.mode === 'lease-authorized' && studyId === 'study:' + cfg.study_id &&
    planVersionId === 'plan:' + cfg.study_id + ':v' + (cfg.governance.plan_version ?? 1) &&
    leaseId.startsWith('lease:' + cfg.study_id + ':') && codeDigest === receipt.codeDigest,
  'Staged inputs differ from admission');
  const out = join(root, 'extracted/out');
  async function file(path) {
    const target = resolve(out, path);
    const info = await stat(target);
    check(await realpath(target) === target && info.isFile() && info.size > 0, 'Invalid research output');
    return target;
  }
  const bytes = await readFile(await file(plan.report));
  const report = JSON.parse(bytes);
  check(report.study_id === cfg.study_id && (report.dataset_sha256 ?? report.dataset_1m_sha256) === cfg.dataset.sha256,
    'Report study or dataset mismatch');
  const declared = new Set([plan.report, ...plan.models.map(model => model.path), ...plan.auxiliary ?? []]);
  for (const name of await readdir(out, { recursive: true })) {
    const info = await stat(join(out, name));
    check(info.isDirectory() || declared.has(name) || /^pipeline_worker\w*\.log$/.test(name),
      'Undeclared research output');
  }
  async function fileDigest(path) {
    const hash = createHash('sha256');
    for await (const chunk of createReadStream(await file(path))) hash.update(chunk);
    return hash.digest('hex');
  }
  const auxiliary = [];
  for (const path of plan.auxiliary ?? []) auxiliary.push({ path, digest: await fileDigest(path) });
  const models = [];
  for (const { modelName, modelVersion, family, path, digestField } of plan.models) {
    const artifactDigest = await fileDigest(path);
    if (digestField) check(report[digestField] === artifactDigest, 'Report model digest mismatch');
    models.push({ modelName, modelVersion, family, path, artifactDigest });
  }
  const manifest = await readFile(join(root, 'seam-manifest/research.json'));
  const domains = JSON.parse(await readFile(join(root, 'seam-manifest/manifest-index.json'))).domains;
  const domain = domains.Research;
  const sourceFiles = {};
  const files = await readdir(join(root, 'seam-manifest'));
  for (const path of ['data.json', 'learning_directive.json']) {
    if (files.includes(path)) sourceFiles[path] = sha(await readFile(join(root, 'seam-manifest', path)));
  }
  if (domains.Data || sourceFiles['data.json']) {
    check(domains.Data?.file === 'data.json' && domains.Data.sha256 === sourceFiles['data.json'],
      'Data source digest mismatch');
  }
  check(domain.complete === true && domain.file === 'research.json' && sha(manifest) === domain.sha256 &&
    JSON.parse(manifest).complete === true, 'Missing or inconsistent Research manifest');
  const datasetSnapshotDigest = cfg.dataset.sha256;
  const datasetVersionId = cfg.governance.dataset_version_id;
  return { studyId, planVersionId, leaseId, codeDigest, datasetVersionId, datasetSnapshotDigest,
    report: plan.report, reportDigest: sha(bytes), manifestDigest: domain.sha256, sourceFiles, auxiliary, models };
}
