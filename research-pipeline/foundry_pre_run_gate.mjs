#!/usr/bin/env node
// Fail-closed Monday Ontology V2 (http://127.0.0.1:4780) Pre-Run Gate & ComputeLease lifecycle CLI.
// Speed-insensitive research governance ONLY (never touches trading hot path; strictly preserves §7.3 airgap).
//
// Usage:
//   node foundry_pre_run_gate.mjs propose <config.json>
//   node foundry_pre_run_gate.mjs request <config.json> <zero_fit_artifact>
//   node foundry_pre_run_gate.mjs acquire <config.json> <attempt_dir> <zero_fit_artifact> <lease_id>
//   node foundry_pre_run_gate.mjs allocated <lease.json> <session_name>
//   node foundry_pre_run_gate.mjs release <lease.json> <session_name> [exit_code]
import { createHash, randomUUID } from 'node:crypto';
import { mkdirSync, readdirSync, readFileSync, renameSync, writeFileSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { unifiedClient } from '../solution-v2/integrations/foundry-target.mjs';

import { colabOutputs, outputPlan } from './research_outputs.mjs';

const pipelineRoot = fileURLToPath(new URL('.', import.meta.url));

function client(tokenFile) {
  return unifiedClient({
    baseUrl: process.env.FOUNDRY_URL || 'http://127.0.0.1:4780',
    token: readFileSync(tokenFile, 'utf8').trim(),
    organization: process.env.FOUNDRY_ORG || 'monday',
    ontology: process.env.FOUNDRY_ONTOLOGY || 'MondayV2',
  });
}

const BUDGET_ID = process.env.MONDAY_COLAB_BUDGET_ID || 'budget:colab-q1-2026-q4';
const POOL_PREFIX = process.env.MONDAY_COLAB_POOL_PREFIX || 'colab:default:consumer:';

function sha256Hex(data) {
  return createHash('sha256').update(data).digest('hex');
}

function nowIso() {
  return new Date().toISOString();
}

async function findOne(client, type, where) {
  return (await client.query({ type, where })).items[0];
}

async function ensure(client, type, where, action, input) {
  const found = (await client.query({ type, where })).items ?? [];
  if (found.length > 0) return { existed: true, item: found[0] };
  await client.apply(action, input);
  const created = (await client.query({ type, where })).items?.[0];
  return { existed: false, item: created };
}

function loadPlan(configPath) {
  const config = readFileSync(configPath);
  const cfg = JSON.parse(config);
  outputPlan(cfg);
  const studySlug = cfg.study_id;
  const worker = cfg.worker ?? 'pipeline_worker.py';
  const emitter = cfg.emitter ?? 'lib/seam_emitter.py';
  const { plan_version: version = 1, dataset_version_id: datasetVersionId, zero_fit_evidence_id: evidenceId } = cfg.governance ?? {};
  if (!/^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$/.test(studySlug ?? '')) throw new Error('Invalid study_id');
  if (!/^pipeline_worker[A-Za-z0-9_]*\.py$/.test(worker) || !/^lib\/seam_emitter[A-Za-z0-9_]*\.py$/.test(emitter)) {
    throw new Error('Invalid research worker or emitter path');
  }
  if (!Number.isSafeInteger(version) || version < 1 || !datasetVersionId || !evidenceId ||
      !/^[a-f0-9]{64}$/.test(cfg.dataset?.sha256 ?? '')) {
    throw new Error('Pin the dataset version, dataset digest, and zero-fit Evidence in the research config');
  }
  const libs = readdirSync(resolve(pipelineRoot, 'lib')).filter(name => name.endsWith('.py')).sort();
  const files = new Map([['config.json', config]]);
  for (const name of [worker, ...libs.map(name => 'lib/' + name)]) {
    files.set(name, readFileSync(resolve(pipelineRoot, name)));
  }
  if (!files.has(emitter)) throw new Error('Research emitter is missing');
  const digests = [...files].map(([name, bytes]) => [name, sha256Hex(bytes)]);
  const codeDigest = sha256Hex(JSON.stringify(digests));
  const studyId = `study:${studySlug}`;
  const planVersionId = `plan:${studySlug}:v${version}`;
  const addressedDirectiveRefs = cfg.universe?.directive_refs ?? [];
  const rationale = cfg.directive_compliance_rationale;
  if (!Array.isArray(addressedDirectiveRefs) || addressedDirectiveRefs.some(id => typeof id !== 'string' || !id) ||
      (addressedDirectiveRefs.length && (typeof rationale !== 'string' || !rationale.trim()))) {
    throw new Error('List the directives addressed by this plan and explain how the plan addresses them');
  }
  return { cfg, files, digests, codeDigest, studyId, planVersionId, version, datasetVersionId, evidenceId,
    addressedDirectiveRefs, rationale, worker };
}

function assertPlan(props, plan) {
  if (props?.studyRef !== plan.studyId || props.codeDigest !== plan.codeDigest || props.budgetRef !== BUDGET_ID ||
      props.datasetVersionRefs?.length !== 1 || props.datasetVersionRefs[0] !== plan.datasetVersionId) {
    throw new Error(`Plan ${plan.planVersionId} does not bind these inputs`);
  }
}

async function cmdPropose(configPath, resAgent) {
  const plan = loadPlan(configPath);
  const { cfg, studyId, planVersionId, codeDigest, addressedDirectiveRefs } = plan;
  const prior = await findOne(resAgent, 'ResearchPlanVersion', { planVersionId });
  if (prior) {
    assertPlan(prior.properties, plan);
    console.log(JSON.stringify({ studyId, planVersionId, codeDigest, state: prior.properties.approvalState }));
    return;
  }
  const study = { type: 'Study', id: studyId };
  const current = await ensure(resAgent, 'Study', { studyId }, 'CreateStudy', {
    studyId,
    title: cfg.title || cfg.study_id,
    problem: cfg.problem || cfg.hypothesis || cfg.title || cfg.study_id,
    owner: 'research-agent',
    budgetRef: BUDGET_ID,
  });
  const hypothesisId = `hyp:${cfg.study_id}`;
  await ensure(resAgent, 'Hypothesis', { hypothesisId }, 'RegisterHypothesis', {
    hypothesisId,
    title: cfg.title || cfg.study_id,
    study,
    statement: cfg.hypothesis || cfg.problem || cfg.title || cfg.study_id,
    method: plan.worker,
  });
  if (current.item?.properties?.state === 'Proposed') await resAgent.apply('StartStudyPlanning', { study });
  await resAgent.apply('SubmitResearchPlan', {
    study,
    planVersionId,
    title: `Research Plan v${plan.version} — ${cfg.title || cfg.study_id}`,
    version: String(plan.version),
    proposedBy: 'research-agent',
    methods: plan.worker,
    datasetVersionRefs: [plan.datasetVersionId],
    codeDigest,
    budgetRef: BUDGET_ID,
    validationProtocol: 'proto:bybit-vip0-paper-7d-v2',
    addressedDirectiveRefs,
    directiveComplianceRationale: plan.rationale,
  });
  console.log(JSON.stringify({ studyId, planVersionId, codeDigest, state: 'proposed' }));
}

async function assertApprovedInputs(plan, artifactPath, client) {
  const { studyId, planVersionId, datasetVersionId, evidenceId, cfg } = plan;
  const [study, approvedPlan, dataset, evidence] = await Promise.all([
    findOne(client, 'Study', { studyId }), findOne(client, 'ResearchPlanVersion', { planVersionId }),
    findOne(client, 'DatasetVersion', { snapshotId: datasetVersionId }), findOne(client, 'Evidence', { evidenceId }),
  ]);
  const props = approvedPlan?.properties;
  if (study?.properties?.state !== 'Executing' || props?.approvalState !== 'approved' ||
      !props.approvedBy || props.approvedBy === props.proposedBy) {
    throw new Error(`Independent approval required for ${planVersionId}`);
  }
  assertPlan(props, plan);
  const linkedPlans = await client.linked({ type: 'Study', id: studyId }, 'planVersions', 'ResearchPlanVersion');
  if (linkedPlans.some(item => item.ref.id.startsWith(`plan:${cfg.study_id}:v`) &&
      Number(item.properties?.version) > plan.version)) {
    throw new Error('A newer research plan exists for this study');
  }
  // Recheck coverage in case directives changed after approval.
  const approvedDirectives = new Set(props.addressedDirectiveRefs ?? []);
  if (approvedDirectives.size !== new Set(plan.addressedDirectiveRefs).size ||
      plan.addressedDirectiveRefs.some(id => !approvedDirectives.has(id))) {
    throw new Error('Approved plan does not bind the configured learning directives');
  }
  let cursor;
  do {
    const page = await client.query({
      type: 'LearningDirective', where: { status: 'active' }, limit: 100, cursor,
      filter: { op: 'all', predicates: ['SEALED_HOLDOUT', 'FOLD_VALIDATION'].map(value => ({
        op: 'not', predicate: { op: 'contains', property: 'markings', value },
      })) },
    });
    if (page.items.some(directive => !approvedDirectives.has(directive.ref.id))) {
      throw new Error('An active learning directive is missing from the approved plan');
    }
    cursor = page.cursor;
  } while (cursor);
  const digest = sha256Hex(readFileSync(artifactPath));
  const ev = evidence?.properties;
  if (dataset?.properties?.hash !== cfg.dataset.sha256 || ev?.studyRef !== studyId ||
      ev.kind !== 'zero_fit_pre_compute_baseline' || ev.digest !== digest || !ev.reportRef) {
    throw new Error('Zero-fit evidence does not bind this study, dataset and artifact');
  }
  const report = (await findOne(client, 'BacktestReport', { reportId: ev.reportRef }))?.properties;
  if (report?.datasetVersionRef !== datasetVersionId || !/^(zero[-_]fit|pre[-_]compute[-_]baseline)$/i.test(report.method ?? '') ||
      report.markings?.length) {
    throw new Error('Zero-fit report must be an unmarked baseline for the approved dataset');
  }
  return { digest, reportId: ev.reportRef };
}

function saveReceipt(runDir, out) {
  const path = resolve(runDir, 'foundry_gate_receipt.json');
  writeFileSync(path + '.tmp', JSON.stringify(out, null, 2) + '\n');
  renameSync(path + '.tmp', path);
}

function leaseTerms(plan, baseline) {
  const gpu = plan.cfg.colab?.gpu ?? 'T4';
  const timeout = plan.cfg.colab?.timeout_minutes ?? 35;
  if (!['none', 'T4', 'L4', 'A100', 'H100', 'G4', 'V5E1', 'V6E1'].includes(gpu) ||
      !Number.isSafeInteger(timeout) || timeout < 1) throw new Error('Invalid compute configuration');
  const poolRef = POOL_PREFIX + gpu.toUpperCase();
  const requestId = sha256Hex(JSON.stringify([plan.planVersionId, plan.codeDigest, plan.evidenceId, baseline.digest, BUDGET_ID, poolRef]));
  return { gpu, poolRef, requestId, ttlMillis: (timeout + 15) * 60_000,
    estimatedUnits: gpu === 'none' ? 1 : (gpu === 'T4' ? 5 : 15) };
}

async function cmdRequest(configPath, artifactPath, research) {
  const plan = loadPlan(configPath);
  const baseline = await assertApprovedInputs(plan, artifactPath, research);
  const { gpu, poolRef, requestId, ttlMillis } = leaseTerms(plan, baseline);
  const leaseId = `lease:${plan.cfg.study_id}:${randomUUID()}`;
  await research.apply('RequestComputeLease', {
    leaseId, title: `Colab ComputeLease (${gpu})`, requestId, poolRef,
    study: { type: 'Study', id: plan.studyId }, budget: { type: 'Budget', id: BUDGET_ID },
    expiresAt: new Date(Date.now() + ttlMillis).toISOString(),
  });
  console.log(JSON.stringify({ leaseId, planVersionId: plan.planVersionId, codeDigest: plan.codeDigest }));
}

async function cmdAcquire(configPath, runDir, artifactPath, leaseId, research, infrastructure) {
  const plan = loadPlan(configPath);
  const { studyId, planVersionId, codeDigest } = plan;
  const baseline = await assertApprovedInputs(plan, artifactPath, research);
  const { poolRef, requestId, estimatedUnits, ttlMillis } = leaseTerms(plan, baseline);
  const lease = { type: 'ComputeLease', id: leaseId };
  const approved = (await findOne(infrastructure, lease.type, { leaseId }))?.properties;
  const remaining = Date.parse(approved?.expiresAt) - Date.now();
  if (approved?.state !== 'Authorized' || approved.studyRef !== studyId || approved.budgetRef !== BUDGET_ID ||
      approved.poolRef !== poolRef || approved.requestId !== requestId || !Number.isFinite(remaining) ||
      remaining <= ttlMillis - 15 * 60_000) {
    throw new Error('An unexpired authorized lease for this exact plan and baseline is required');
  }

  const inputs = resolve(runDir, 'inputs');
  mkdirSync(resolve(inputs, 'lib'), { recursive: true });
  for (const [name, bytes] of plan.files) writeFileSync(resolve(inputs, name), bytes);
  writeFileSync(resolve(runDir, 'prereg.txt'), plan.digests.map(([name, sha]) => `${sha}  ${name}\n`).join(''));

  const out = { mode: 'lease-reserved', requiresOutputReadback: true, studyId, planVersionId, codeDigest, leaseId, poolRef, estimatedUnits,
    expiresAt: approved.expiresAt, zeroFitEvidenceId: plan.evidenceId, zeroFitArtifactDigest: baseline.digest,
    zeroFitReportId: baseline.reportId, addressedDirectives: plan.addressedDirectiveRefs, budgetId: BUDGET_ID };
  await infrastructure.apply('ReserveComputeBudget', { lease, estimatedAmount: estimatedUnits });
  saveReceipt(runDir, out);
  await infrastructure.apply('StartComputeAllocation', { lease });
  out.mode = 'lease-authorized';
  saveReceipt(runDir, out);
  console.log(JSON.stringify(out, null, 2));
}

async function cmdAllocated(leaseJsonPath, sessionName, infrastructure) {
  const rec = JSON.parse(readFileSync(leaseJsonPath, 'utf8'));
  if (rec.mode !== 'lease-authorized' || !rec.leaseId) throw new Error('No authorized lease');
  const receiptId = `rcpt:alloc:${rec.leaseId}`;
  const payload = { leaseId: rec.leaseId, planVersionId: rec.planVersionId, codeDigest: rec.codeDigest,
    sessionName, poolRef: rec.poolRef, observedAt: nowIso() };
  await infrastructure.apply('RecordExecutionReceipt', {
    receiptId,
    title: `Colab AllocateCompute Receipt (${sessionName})`,
    operationId: 'AllocateCompute',
    externalId: sessionName,
    providerRef: 'colab',
    status: 'allocated',
    sequence: 1,
    observedAt: payload.observedAt,
    payloadDigest: sha256Hex(JSON.stringify(payload)),
    verifiedSource: 'colab-cli:adc',
  });
  await infrastructure.apply('RecordComputeAllocated', {
    lease: { type: 'ComputeLease', id: rec.leaseId },
    receipt: { type: 'ExecutionReceipt', id: receiptId },
    externalLeaseId: sessionName,
    allocationRef: `colab:${sessionName}`,
  });
  console.log(JSON.stringify({ status: 'allocated', leaseId: rec.leaseId, receiptId }));
}

async function cmdRelease(leaseJsonPath, sessionName, exitCode, infrastructure, outputsDigest) {
  const rec = JSON.parse(readFileSync(leaseJsonPath, 'utf8'));
  if (!rec.leaseId) return;
  const cur = await findOne(infrastructure, 'ComputeLease', { leaseId: rec.leaseId });
  const st = cur?.properties?.state;
  if (!st) throw new Error('Cannot read the compute lease for cleanup');
  if (['Released', 'Reconciled', 'Failed'].includes(st)) {
    console.log(JSON.stringify({ status: 'already_terminal', state: st, leaseId: rec.leaseId }));
    return;
  }
  if (['BudgetReserved', 'Allocating'].includes(st)) {
    await infrastructure.apply('FailComputeLease', {
      lease: { type: 'ComputeLease', id: rec.leaseId },
      observedState: `stopped_before_allocation_exit_${exitCode}`,
    });
    console.log(JSON.stringify({ status: 'failed_closed', leaseId: rec.leaseId }));
    return;
  }
  if (st === 'Allocated') {
    await infrastructure.apply('RequestComputeRelease', { lease: { type: 'ComputeLease', id: rec.leaseId } });
  }
  if (!['Allocated', 'Releasing'].includes(st)) throw new Error('This attempt does not own the compute lease');
  const receiptId = `rcpt:rel:${rec.leaseId}`;
  const payload = { leaseId: rec.leaseId, sessionName, exitCode: Number(exitCode), observedAt: nowIso() };
  if (outputsDigest) payload.outputsDigest = outputsDigest;
  await infrastructure.apply('RecordExecutionReceipt', {
    receiptId,
    title: `Colab ReleaseCompute Receipt (${sessionName})`,
    operationId: 'ReleaseCompute',
    externalId: sessionName,
    providerRef: 'colab',
    status: 'released',
    sequence: 2,
    observedAt: payload.observedAt,
    payloadDigest: sha256Hex(JSON.stringify(payload)),
    verifiedSource: 'colab-cli:adc',
  });
  await infrastructure.apply('RecordComputeReleased', {
    lease: { type: 'ComputeLease', id: rec.leaseId },
    receipt: { type: 'ExecutionReceipt', id: receiptId },
  });
  console.log(JSON.stringify({ status: 'released', leaseId: rec.leaseId, receiptId }));
}

const [cmd, ...args] = process.argv.slice(2);
const cfgDir = `${process.env.HOME}/.config/monday`;
const research = () => client(process.env.FOUNDRY_RESEARCH_TOKEN_FILE || `${cfgDir}/foundry-research.token`);
const infrastructure = () => client(process.env.FOUNDRY_INFRA_TOKEN_FILE || `${cfgDir}/foundry-infrastructure.token`);

if (cmd === 'propose' && args.length === 1) {
  await cmdPropose(args[0], research());
} else if (cmd === 'request' && args.length === 2) {
  await cmdRequest(...args, research());
} else if (cmd === 'acquire' && args.length === 4) {
  await cmdAcquire(...args, research(), infrastructure());
} else if (cmd === 'allocated' && args.length === 2) {
  await cmdAllocated(...args, infrastructure());
} else if (cmd === 'release-outputs' && args.length === 2) {
  const outputs = await colabOutputs(dirname(args[0]));
  await cmdRelease(args[0], args[1], '0', infrastructure(), sha256Hex(JSON.stringify(outputs)));
} else if (cmd === 'release' && (args.length === 2 || args.length === 3)) {
  await cmdRelease(args[0], args[1], args[2] || '0', infrastructure());
} else {
  console.error('Usage: foundry_pre_run_gate.mjs <propose|request|acquire|allocated|release> ...');
  process.exit(2);
}
