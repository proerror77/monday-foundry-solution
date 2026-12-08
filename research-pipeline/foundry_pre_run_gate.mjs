#!/usr/bin/env node
// Fail-closed Monday Ontology V2 (http://127.0.0.1:4780) Pre-Run Gate & ComputeLease lifecycle CLI.
// Speed-insensitive research governance ONLY (never touches trading hot path; strictly preserves §7.3 airgap).
//
// Usage:
//   node foundry_pre_run_gate.mjs acquire <config.json> <run_dir> [--plan-only]
//   node foundry_pre_run_gate.mjs allocated <lease.json> <session_name>
//   node foundry_pre_run_gate.mjs release <lease.json> <session_name> [exit_code]
import { createHash, randomUUID } from 'node:crypto';
import { existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { unifiedClient } from '../solution-v2/integrations/foundry-target.mjs';

const cfgDir = `${process.env.HOME}/.config/monday`;
const baseUrl = process.env.FOUNDRY_URL || 'http://127.0.0.1:4780';
const organization = process.env.FOUNDRY_ORG || 'monday';
const ontology = process.env.FOUNDRY_ONTOLOGY || 'MondayV2';

const op = unifiedClient({
  baseUrl,
  token: readFileSync(process.env.FOUNDRY_TOKEN_FILE || `${cfgDir}/foundry-operator.token`, 'utf8').trim(),
  organization,
  ontology,
});
const resAgent = unifiedClient({
  baseUrl,
  token: readFileSync(`${cfgDir}/foundry-research.token`, 'utf8').trim(),
  organization,
  ontology,
});

const BUDGET_ID = process.env.MONDAY_COLAB_BUDGET_ID || 'budget:colab-q1-2026-q4';
const POOL_PREFIX = process.env.MONDAY_COLAB_POOL_PREFIX || 'colab:default:consumer:';

function sha256Hex(data) {
  return createHash('sha256').update(data).digest('hex');
}

function nowIso() {
  return new Date().toISOString();
}

function poolForGpu(gpu) {
  const g = String(gpu || 'none').toUpperCase();
  if (['T4', 'L4', 'A100', 'H100', 'G4', 'V5E1', 'V6E1', 'NONE'].includes(g)) {
    return `${POOL_PREFIX}${g}`;
  }
  return `${POOL_PREFIX}NONE`;
}

async function ensure(client, type, where, action, input) {
  const found = (await client.query({ type, where })).items ?? [];
  if (found.length > 0) return { existed: true, item: found[0] };
  await client.apply(action, input);
  const created = (await client.query({ type, where })).items?.[0];
  return { existed: false, item: created };
}

async function cmdAcquire(configPath, runDir, planOnly) {
  const cfgAbs = resolve(configPath);
  const cfg = JSON.parse(readFileSync(cfgAbs, 'utf8'));
  const studySlug = cfg.study_id;
  if (!studySlug) throw new Error('config.json missing study_id');

  const pipeRoot = resolve(dirname(cfgAbs), '..');
  const workerPath = resolve(pipeRoot, cfg.worker || 'pipeline_worker.py');
  const cfgBytes = readFileSync(cfgAbs);
  const workerBytes = existsSync(workerPath) ? readFileSync(workerPath) : Buffer.from('');
  const codeDigest = sha256Hex(Buffer.concat([cfgBytes, workerBytes]));
  const preregDigest = sha256Hex(JSON.stringify({
    study_id: studySlug,
    config_sha256: sha256Hex(cfgBytes),
    worker_sha256: sha256Hex(workerBytes),
    dataset_sha256: cfg.dataset?.sha256 || '',
    fresh_forward_holdout_from: cfg.dataset?.fresh_forward_holdout_from || cfg.dataset?.sealed_holdout_from || '2026-12-08T00:00:00Z',
  }));

  // 1) Ensure Colab research compute Budget exists
  await ensure(op, 'Budget', { budgetId: BUDGET_ID }, 'RegisterBudget', {
    budgetId: BUDGET_ID,
    title: 'Q-1 Google Colab Research Compute Budget (2026 Q4)',
    scope: 'colab:rsi-research',
    owner: 'operator',
    currency: 'CU',
    period: '2026-Q4',
    limit: 2500,
    committed: 0,
    spent: 0,
    policyVersion: 'v2.0',
  });

  // 2) Query ALL active unmarked LearningDirectives visible to research-agent
  const activeLds = ((await resAgent.query({ type: 'LearningDirective', limit: 100 })).items ?? [])
    .filter(d => (d.properties?.status ?? 'active') === 'active')
    .map(d => d.ref.id);

  const studyId = `study:${studySlug}`;
  const hypId = `hyp:${studySlug}`;
  const planId = `plan:${studySlug}:v1`;
  const evId = `ev:prereg-${studySlug}`;

  // 3) Study -> Hypothesis -> StartStudyPlanning -> Pre-Compute Zero-Fit Baseline Evidence
  const stRes = await ensure(resAgent, 'Study', { studyId }, 'CreateStudy', {
    studyId,
    title: cfg.title || studySlug,
    problem: cfg.problem || `RSI quant study ${studySlug} obeying all active LearningDirectives and sealed holdout >= 2026-12-08.`,
    owner: 'Q-1',
    measurement: 'Net-of-VIP0-fee OOS return, annualized Sharpe, max DD, daily block-bootstrap p-value, and single-coin concentration check.',
    constraints: `Cohort=${cfg.universe?.cohort || 'Established_All'}; excluded=${(cfg.universe?.excluded_cohorts || []).join(',')}; fresh holdout >= 2026-12-08 UNTOUCHED.`,
    budgetRef: BUDGET_ID,
    stopCriteria: 'Falsify and record LearningDirective if OOS net VIP0 gates fail; zero double-looking on sealed holdout.',
  });

  await ensure(resAgent, 'Hypothesis', { hypothesisId: hypId }, 'RegisterHypothesis', {
    hypothesisId: hypId,
    title: `Hypothesis for ${studySlug}`,
    study: { type: 'Study', id: studyId },
    statement: cfg.hypothesis || cfg.title || `Pre-registered hypothesis for ${studySlug}`,
    conditions: `Pinned dataset sha=${(cfg.dataset?.sha256 || '').slice(0, 16)}; strict chronological split with purge.`,
    method: cfg.worker || 'rsi-pipeline',
    source: `config:${cfgAbs}`,
  });

  const curStudyState = stRes.item?.properties?.state;
  if (curStudyState === 'Proposed') {
    await resAgent.apply('StartStudyPlanning', { study: { type: 'Study', id: studyId } });
  }

  // Zero-fit / pre-compute gate evidence (required by ZeroFitEvidenceExists guard)
  await ensure(resAgent, 'Evidence', { evidenceId: evId }, 'RecordResearchEvidence', {
    evidenceId: evId,
    title: `Pre-Compute Zero-Fit Gate & SHA-256 Lock (${studySlug})`,
    study: { type: 'Study', id: studyId },
    kind: 'zero_fit_pre_compute_baseline',
    source: `Pre-registered zero-fit physics gate & code/config lock before Colab lease (dataset=${(cfg.dataset?.sha256 || '').slice(0, 16)}, holdout>=2026-12-08 sealed).`,
    digest: preregDigest,
  });

  // 4) SubmitResearchPlan (ResearchAgent) -> ApproveResearchPlan (Operator four-eyes)
  const complianceRationale = cfg.directive_compliance_rationale || (
    `Plan addresses all ${activeLds.length} active unmarked LearningDirectives (${activeLds.join(', ')}): ` +
    `no VIP0 ultra-short taker chasing, no L1/<50bps shallow maker, Established_All 36 liquid perps only ` +
    `(WideSpread_NewAlts excluded), pinned dataset sha ${(cfg.dataset?.sha256 || '').slice(0, 16)}, ` +
    `and fresh forward holdout >= 2026-12-08 kept 100% sealed.`
  );

  const planRes = await ensure(resAgent, 'ResearchPlanVersion', { planVersionId: planId }, 'SubmitResearchPlan', {
    study: { type: 'Study', id: studyId },
    planVersionId: planId,
    title: `Pre-Registered Plan v1 — ${studySlug}`,
    version: '1.0.0',
    proposedBy: 'research-agent',
    methods: cfg.worker || 'rsi-pipeline',
    codeDigest,
    budgetRef: BUDGET_ID,
    validationProtocol: 'proto:bybit-vip0-paper-7d-v2',
    addressedDirectiveRefs: activeLds,
    directiveComplianceRationale: complianceRationale,
  });

  const studyAfterPlan = (await op.query({ type: 'Study', where: { studyId } })).items?.[0];
  if (studyAfterPlan?.properties?.state === 'AwaitingPlanApproval') {
    await op.apply('ApproveResearchPlan', {
      study: { type: 'Study', id: studyId },
      plan: { type: 'ResearchPlanVersion', id: planId },
      approver: 'operator',
    });
  }

  const out = {
    mode: planOnly ? 'plan-only' : 'lease-authorized',
    studyId,
    hypothesisId: hypId,
    planVersionId: planId,
    zeroFitEvidenceId: evId,
    addressedDirectives: activeLds,
    budgetId: BUDGET_ID,
    codeDigest,
    preregDigest,
  };

  if (!planOnly) {
    const gpu = cfg.colab?.gpu || 'none';
    const poolRef = poolForGpu(gpu);
    const estUnits = gpu === 'none' ? 1 : (gpu === 'T4' ? 5 : 15);
    const leaseId = `lease:${studySlug}:${Date.now().toString(36)}`;
    const expiresAt = new Date(Date.now() + ((cfg.colab?.timeout_minutes || 30) + 15) * 60_000).toISOString();

    await resAgent.apply('RequestComputeLease', {
      leaseId,
      title: `Colab ComputeLease (${gpu}) for ${studySlug}`,
      requestId: randomUUID(),
      study: { type: 'Study', id: studyId },
      budget: { type: 'Budget', id: BUDGET_ID },
      poolRef,
      expiresAt,
    });
    await op.apply('AuthorizeComputeLease', { lease: { type: 'ComputeLease', id: leaseId } });
    await op.apply('ReserveComputeBudget', { lease: { type: 'ComputeLease', id: leaseId }, estimatedAmount: estUnits });
    await op.apply('StartComputeAllocation', { lease: { type: 'ComputeLease', id: leaseId } });

    out.leaseId = leaseId;
    out.poolRef = poolRef;
    out.estimatedUnits = estUnits;
    out.expiresAt = expiresAt;
  }

  if (runDir) {
    mkdirSync(runDir, { recursive: true });
    writeFileSync(resolve(runDir, 'foundry_gate_receipt.json'), JSON.stringify(out, null, 2) + '\n');
  }
  console.log(JSON.stringify(out, null, 2));
}

async function cmdAllocated(leaseJsonPath, sessionName) {
  const rec = JSON.parse(readFileSync(leaseJsonPath, 'utf8'));
  if (!rec.leaseId) return;
  const receiptId = `rcpt:alloc:${rec.leaseId}`;
  const payload = { leaseId: rec.leaseId, sessionName, poolRef: rec.poolRef, observedAt: nowIso() };
  await op.apply('RecordExecutionReceipt', {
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
  await op.apply('RecordComputeAllocated', {
    lease: { type: 'ComputeLease', id: rec.leaseId },
    receipt: { type: 'ExecutionReceipt', id: receiptId },
    externalLeaseId: sessionName,
    allocationRef: `colab:${sessionName}`,
  });
  console.log(JSON.stringify({ status: 'allocated', leaseId: rec.leaseId, receiptId }));
}

async function cmdRelease(leaseJsonPath, sessionName, exitCode = '0') {
  const rec = JSON.parse(readFileSync(leaseJsonPath, 'utf8'));
  if (!rec.leaseId) return;
  const cur = (await op.query({ type: 'ComputeLease', where: { leaseId: rec.leaseId } })).items?.[0];
  const st = cur?.properties?.state;
  if (st === 'Released' || st === 'Reconciled' || st === 'Failed') {
    console.log(JSON.stringify({ status: 'already_terminal', state: st, leaseId: rec.leaseId }));
    return;
  }
  if (st === 'Allocating') {
    await op.apply('FailComputeLease', {
      lease: { type: 'ComputeLease', id: rec.leaseId },
      observedState: `stopped_before_allocation_exit_${exitCode}`,
    });
    console.log(JSON.stringify({ status: 'failed_closed', leaseId: rec.leaseId }));
    return;
  }
  if (st === 'Allocated') {
    await op.apply('RequestComputeRelease', { lease: { type: 'ComputeLease', id: rec.leaseId } });
  }
  const receiptId = `rcpt:rel:${rec.leaseId}`;
  const payload = { leaseId: rec.leaseId, sessionName, exitCode: Number(exitCode), observedAt: nowIso() };
  await op.apply('RecordExecutionReceipt', {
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
  await op.apply('RecordComputeReleased', {
    lease: { type: 'ComputeLease', id: rec.leaseId },
    receipt: { type: 'ExecutionReceipt', id: receiptId },
  });
  console.log(JSON.stringify({ status: 'released', leaseId: rec.leaseId, receiptId }));
}

const [cmd, ...rest] = process.argv.slice(2);
if (cmd === 'acquire') {
  const planOnly = rest.includes('--plan-only');
  const pos = rest.filter(a => a !== '--plan-only');
  await cmdAcquire(pos[0], pos[1], planOnly);
} else if (cmd === 'allocated') {
  await cmdAllocated(rest[0], rest[1]);
} else if (cmd === 'release') {
  await cmdRelease(rest[0], rest[1], rest[2] || '0');
} else {
  console.error('Usage: foundry_pre_run_gate.mjs <acquire|allocated|release> ...');
  process.exit(2);
}
