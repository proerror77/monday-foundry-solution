// V2 P6 Operational Readiness end-to-end against real @mdn-foundry/engine@0.20.2:
// 1. Live holdout overlap refusal (ClaimHoldout, WithdrawHoldoutClaim, RecordDataExposure, InspectDataWindow) + ontology:v2 CLI
// 2. Live RegisterHypothesis & RecordPromotionDecision (including RBAC & EligibleForPortfolioReview guard)
// 3. Live ResourceHealthObservation 37th *Source ingestion via monday-foundry-seam/v1 manifest-index.json (--require-index)
//    plus live Single-Writer protection refusing overwrite of Action-authored Strategy
// 4. Live colab:compute CLI wrapper (--fixture --post-receipt) recording a verified ExecutionReceipt in Foundry
//
// Runs on its own throwaway Compose project (`monday-foundry-v2-p6-e2e`) and port (`3392`), never touching
// monday-foundry-local (3310), monday-foundry-v2 (3312), or any other e2e test.
import assert from 'node:assert/strict';
import { holdTestSlot } from '../../scripts/test-slot.mjs';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { after, before, test } from 'node:test';
import { environment } from '../../scripts/environment.mjs';
import { parseColabComputeArgs, runColabComputeCli } from '../../scripts/colab-compute.mjs';
import { buildManifestIndex } from '../integrations/domain-collectors.mjs';
import { collectAndSyncDomains } from '../integrations/domain-sync.mjs';
import { makeCompleteDomainsFixture } from './fixtures/domains-fixture.mjs';

holdTestSlot();
const backups = mkdtempSync(join(tmpdir(), 'monday-v2-p6-backups-'));
const env = environment('monday-foundry-v2-p6-e2e', 3392, { backups });

const SHA_1 = '1'.repeat(64);
const SHA_2 = '2'.repeat(64);
const SHA_CODE = 'a'.repeat(64);
const AT = '2026-12-07T06:00:00.000Z';
const FUTURE = '2099-01-01T00:00:00.000Z';

let operator, research, evaluator, dataAgent, infra, stratOps, riskReviewer;

before(async () => {
  env.reset({ quiet: true });
  await env.up({ quiet: true, solution: 'solution-v2/package' });
  [operator, research, evaluator, dataAgent, infra, stratOps, riskReviewer] = await Promise.all([
    'operator', 'research-agent', 'independent-evaluator', 'data-agent',
    'infrastructure-agent', 'strategy-operations-agent', 'risk-reviewer',
  ].map(name => env.client(name)));
}, { timeout: 420_000 });

after(() => {
  env.reset({ quiet: true });
  rmSync(backups, { recursive: true, force: true });
});

test('live Foundry enforces V2 holdout overlap refusal, WithdrawHoldoutClaim, double-look refusal, and ontology:v2 CLI', { timeout: 180_000 }, async () => {
  await dataAgent.apply('RegisterDataset', { datasetId: 'dataset:p6-usdm', title: 'P6 Binance USDM', assetClass: 'crypto', venue: 'binance' });
  await dataAgent.apply('RegisterDatasetVersion', {
    snapshotId: SHA_1, title: 'P6 USDM v1', datasetRef: 'dataset:p6-usdm',
    coverageFrom: '2026-10-01T00:00:00.000Z', coverageTo: '2026-11-30T23:59:59.999Z', asOf: AT, version: '2026.11.v1', hash: SHA_1,
  });
  await dataAgent.apply('RegisterDatasetVersion', {
    snapshotId: SHA_2, title: 'P6 USDM v2', datasetRef: 'dataset:p6-usdm',
    coverageFrom: '2026-10-01T00:00:00.000Z', coverageTo: '2026-11-30T23:59:59.999Z', asOf: AT, version: '2026.11.v2', hash: SHA_2,
  });

  await research.apply('CreateStudy', { studyId: 'study-p6-a', title: 'Study A', problem: 'Test momentum', owner: 'research-agent' });
  await research.apply('CreateStudy', { studyId: 'study-p6-b', title: 'Study B', problem: 'Test funding', owner: 'research-agent' });

  // 1. InspectDataWindow shows Nov 1..10 completely untouched.
  const cleanWin = await research.call('InspectDataWindow', {
    dataset: { type: 'Dataset', id: 'dataset:p6-usdm' }, rangeFrom: '2026-11-01', rangeTo: '2026-11-10',
  });
  assert.equal(cleanWin.untouched, true);
  assert.equal(cleanWin.days.untouched, 10);

  // 2. Study A claims Nov 1..10 via ClaimHoldout.
  await research.apply('ClaimHoldout', {
    splitId: 'claim:p6-a-nov', title: 'Study A Nov Holdout',
    study: { type: 'Study', id: 'study-p6-a' }, dataset: { type: 'Dataset', id: 'dataset:p6-usdm' },
    datasetVersionRef: SHA_1, rangeFrom: '2026-11-01', rangeTo: '2026-11-10', statement: 'Untouched Nov 1..10',
  });

  // 3. Study B CANNOT claim an overlapping range on the same Dataset (409 guard refusal!).
  await assert.rejects(
    research.apply('ClaimHoldout', {
      splitId: 'claim:p6-b-overlap', title: 'Study B Overlap',
      study: { type: 'Study', id: 'study-p6-b' }, dataset: { type: 'Dataset', id: 'dataset:p6-usdm' },
      datasetVersionRef: SHA_2, rangeFrom: '2026-11-05', rangeTo: '2026-11-15',
    }),
    err => err.status === 409,
    'Overlapping ClaimHoldout must be refused with 409',
  );

  // 4. Study B CANNOT expose Study A's active claimed holdout (even via DatasetVersion v2 -> 409 guard refusal!).
  await assert.rejects(
    research.apply('RecordDataExposure', {
      exposureId: 'gov:exp-b-illegal', title: 'Illegal overlap look', principalRef: 'research-agent',
      studyRef: 'study-p6-b', datasetVersion: { type: 'DatasetVersion', id: SHA_2 },
      rangeFrom: '2026-11-03T00:00:00.000Z', rangeTo: '2026-11-04T23:59:59.999Z', purpose: 'development', exposedAt: AT,
    }),
    err => err.status === 409,
    'Overlapping exposure against another study holdout must be refused with 409',
  );

  // 5. Data-agent CANNOT claim holdouts (403 least-privilege boundary).
  await assert.rejects(
    dataAgent.apply('ClaimHoldout', {
      splitId: 'claim:data-agent-nope', title: 'Forbidden',
      study: { type: 'Study', id: 'study-p6-a' }, dataset: { type: 'Dataset', id: 'dataset:p6-usdm' },
      rangeFrom: '2026-11-20', rangeTo: '2026-11-25',
    }),
    err => err.status === 403,
  );

  // 6. WithdrawHoldoutClaim releases Study A's unexposed claim -> Study B can now claim and score it ONCE via evaluator!
  await research.apply('WithdrawHoldoutClaim', { split: { type: 'ValidationSplit', id: 'claim:p6-a-nov' }, reason: 'Yielded to Study B' });
  await evaluator.apply('ClaimHoldout', {
    splitId: 'claim:p6-b-nov', title: 'Study B Nov Holdout',
    study: { type: 'Study', id: 'study-p6-b' }, dataset: { type: 'Dataset', id: 'dataset:p6-usdm' },
    datasetVersionRef: SHA_2, rangeFrom: '2026-11-01', rangeTo: '2026-11-10',
  });
  await evaluator.apply('RecordDataExposure', {
    exposureId: 'gov:exp-b-score', title: 'Study B Holdout Score', principalRef: 'independent-evaluator',
    studyRef: 'study-p6-b', datasetVersion: { type: 'DatasetVersion', id: SHA_2 }, splitRef: 'claim:p6-b-nov',
    rangeFrom: '2026-11-01T00:00:00.000Z', rangeTo: '2026-11-10T23:59:59.999Z', purpose: 'holdout_scored', exposedAt: AT,
  });

  // 7. Double-looking the sealed holdout window is REFUSED (409) and withdrawing after scoring is REFUSED (409)!
  await assert.rejects(
    evaluator.apply('RecordDataExposure', {
      exposureId: 'gov:exp-b-double', title: 'Double look', principalRef: 'independent-evaluator',
      studyRef: 'study-p6-b', datasetVersion: { type: 'DatasetVersion', id: SHA_2 }, splitRef: 'claim:p6-b-nov',
      rangeFrom: '2026-11-01T00:00:00.000Z', rangeTo: '2026-11-10T23:59:59.999Z', purpose: 'holdout_scored', exposedAt: AT,
    }),
    err => err.status === 409,
    'Double-looking a sealed holdout must be refused with 409',
  );
  await assert.rejects(
    evaluator.apply('WithdrawHoldoutClaim', { split: { type: 'ValidationSplit', id: 'claim:p6-b-nov' } }),
    err => err.status === 409,
    'Withdrawing a scored holdout claim must be refused with 409',
  );

  // 8. Real V2 CLI (`scripts/ontology-v2.mjs`) works end-to-end against this isolated V2 stack!
  const cliOut = execFileSync('node', [
    'scripts/ontology-v2.mjs', '--env-project', env.project, '--port', String(env.port),
    'study', 'study-p6-cli', 'Does', 'CLI', 'work', 'end-to-end?',
  ], { encoding: 'utf8' });
  assert.match(cliOut, /registered study-p6-cli/);

  const winOut = execFileSync('node', [
    'scripts/ontology-v2.mjs', '--env-project', env.project, '--port', String(env.port),
    'window', 'dataset:p6-usdm', '2026-11-15', '2026-11-18',
  ], { encoding: 'utf8' });
  assert.equal(JSON.parse(winOut).untouched, true);
});

test('live Foundry wires RegisterHypothesis, RecordPromotionDecision (with EligibleForPortfolioReview gate & RBAC), and colab:compute --post-receipt', { timeout: 180_000 }, async () => {
  // RegisterHypothesis linked to Study
  await research.apply('RegisterHypothesis', {
    hypothesisId: 'hyp:p6-1', title: 'P6 Funding Hypothesis', study: { type: 'Study', id: 'study-p6-a' },
    statement: 'High funding predicts mean reversion net of fees', method: 'walk-forward',
  });
  const linkedStudy = await operator.linked({ type: 'Hypothesis', id: 'hyp:p6-1' }, 'study', 'Study');
  assert.deepEqual(linkedStudy.map(s => s.ref.id), ['study-p6-a']);

  // Seed Strategy -> StrategyVersion -> ValidationProtocol -> StrategyValidation (Submitted)
  await stratOps.apply('RegisterStrategy', { strategyId: 'strat:p6-gov', title: 'P6 Action Strategy', owner: 'strategy-operations-agent' });
  await stratOps.apply('RegisterStrategyVersion', {
    versionId: 'sv:p6-1', title: 'P6 Strategy v1', strategy: { type: 'Strategy', id: 'strat:p6-gov' }, codeDigest: SHA_CODE,
  });
  await evaluator.apply('RegisterValidationProtocol', { protocolId: 'proto:p6-1', title: 'P6 Protocol', version: '1.0.0', frozenAt: AT });
  await stratOps.apply('SubmitStrategyValidation', {
    validationId: 'val:p6-1', title: 'P6 Validation', version: { type: 'StrategyVersion', id: 'sv:p6-1' }, protocol: { type: 'ValidationProtocol', id: 'proto:p6-1' },
  });

  // Guard rejects eligible PromotionDecision while StrategyValidation is Submitted!
  await assert.rejects(
    riskReviewer.apply('RecordPromotionDecision', {
      promotionId: 'promo:p6-early', title: 'Too early',
      version: { type: 'StrategyVersion', id: 'sv:p6-1' }, validation: { type: 'StrategyValidation', id: 'val:p6-1' },
      environment: 'paper', approver: 'risk-reviewer', conclusion: 'eligible', validUntil: FUTURE,
    }),
    err => err.status === 409,
    'PromotionDecision(eligible) must be refused before EligibleForPortfolioReview',
  );

  // Advance validation to EligibleForPortfolioReview
  for (const [targetState, conclusion] of [
    ['ReviewingEvidence'], ['Validating'], ['PaperRequested'], ['PaperRunning'], ['PaperEvaluated'], ['EligibleForPortfolioReview', 'Passed P6 checks'],
  ]) {
    await evaluator.apply('AdvanceStrategyValidation', {
      validation: { type: 'StrategyValidation', id: 'val:p6-1' }, targetState, ...(conclusion ? { conclusion } : {}),
    });
  }

  // RBAC: independent-evaluator and strategy-operations-agent CANNOT record promotion decisions (403)!
  await assert.rejects(
    evaluator.apply('RecordPromotionDecision', {
      promotionId: 'promo:p6-eval', title: 'Evaluator forbidden',
      version: { type: 'StrategyVersion', id: 'sv:p6-1' }, validation: { type: 'StrategyValidation', id: 'val:p6-1' },
      environment: 'paper', approver: 'independent-evaluator', conclusion: 'eligible', validUntil: FUTURE,
    }),
    err => err.status === 403,
  );
  await assert.rejects(
    stratOps.apply('RecordPromotionDecision', {
      promotionId: 'promo:p6-strat', title: 'StratOps forbidden',
      version: { type: 'StrategyVersion', id: 'sv:p6-1' }, validation: { type: 'StrategyValidation', id: 'val:p6-1' },
      environment: 'paper', approver: 'strategy-operations-agent', conclusion: 'eligible', validUntil: FUTURE,
    }),
    err => err.status === 403,
  );

  // risk-reviewer CAN record PromotionDecision once EligibleForPortfolioReview!
  await riskReviewer.apply('RecordPromotionDecision', {
    promotionId: 'promo:p6-ok', title: 'Approved for Paper',
    version: { type: 'StrategyVersion', id: 'sv:p6-1' }, validation: { type: 'StrategyValidation', id: 'val:p6-1' },
    environment: 'paper', approver: 'risk-reviewer', conclusion: 'eligible', validUntil: FUTURE,
  });
  const linkedVal = await operator.linked({ type: 'PromotionDecision', id: 'promo:p6-ok' }, 'validation', 'StrategyValidation');
  assert.deepEqual(linkedVal.map(v => v.ref.id), ['val:p6-1']);

  // colab:compute CLI posts verified ExecutionReceipt into Foundry!
  const fixDir = mkdtempSync(join(tmpdir(), 'monday-p6-colab-fix-'));
  try {
    const fixPath = join(fixDir, 'alloc.json');
    writeFileSync(fixPath, JSON.stringify({
      now: AT,
      input: { session: 'lease-p6-cli', accelerator: 'T4', highMemory: false },
      responses: {
        version: { stdout: 'Version: 0.8.1\n' },
        '--config={config} --auth=adc sessions': { stdout: '[lease-p6-cli] gpu-t4-s-p601 | Hardware: T4 | Shape: STANDARD | Variant: GPU\n' },
      },
    }));
    // #16: Without --allow-fixture-post, fixture receipt posting is refused fail-closed!
    await assert.rejects(
      runColabComputeCli(parseColabComputeArgs([
        'AllocateCompute', '--fixture', fixPath, '--post-receipt',
        '--env-project', env.project, '--port', String(env.port), '--sequence', '1',
      ])),
      /Refusing to post fixture-simulated or unprovenanced receipt/i,
    );
    // With explicit --allow-fixture-post against isolated throwaway test target, fixture posting succeeds.
    const cliRes = await runColabComputeCli(parseColabComputeArgs([
      'AllocateCompute', '--fixture', fixPath, '--post-receipt', '--allow-fixture-post',
      '--env-project', env.project, '--port', String(env.port), '--sequence', '1',
    ]));
    assert.equal(cliRes.postedReceipt, true);
    const saved = (await operator.query({ type: 'ExecutionReceipt', where: { receiptId: cliRes.result.receipt.receiptId } })).items[0];
    assert.ok(saved, 'ExecutionReceipt persisted by colab:compute --post-receipt');
    assert.equal(saved.properties.verifiedSource, 'colab:colab-cli/0.8.1');
  } finally {
    rmSync(fixDir, { recursive: true, force: true });
  }
});

test('live ResourceHealthObservation 37th *Source syncs via verified monday-foundry-seam/v1 manifest-index.json and live Single-Writer blocks governance overwrite', { timeout: 240_000 }, async () => {
  const dir = mkdtempSync(join(tmpdir(), 'monday-p6-seam-e2e-'));
  try {
    const fixture = makeCompleteDomainsFixture(AT);
    writeFileSync(join(dir, 'infrastructure.json'), JSON.stringify(fixture.domains.Infrastructure, null, 2));
    const idx = buildManifestIndex(dir, ['Infrastructure'], { generatedAt: AT });
    writeFileSync(join(dir, 'manifest-index.json'), JSON.stringify(idx, null, 2));

    // 1. Sync Infrastructure (ResourceHealthObservation 37th *Source) with --require-index as infrastructure-agent!
    const res = await collectAndSyncDomains({
      env,
      domains: ['Infrastructure'],
      manifestDir: dir,
      requireIndex: true,
      at: AT,
      operatorClient: operator,
      runnerForDomain: () => infra,
    });
    assert.equal(res.manifestIndex.verified, true);
    assert.equal(res.recorded[0].domain, 'Infrastructure');
    assert.equal(res.sync.pipelines.length, 1);
    assert.equal(res.sync.pipelines[0].type, 'ResourceHealthObservation');

    const rho = (await operator.query({ type: 'ResourceHealthObservation', where: { observationId: 'rho:collector-host:1' } })).items[0];
    assert.ok(rho, 'ResourceHealthObservation synced into Foundry');
    assert.equal(rho.properties.status, 'healthy');
    const lineage = await operator.service('trace_object_lineage', { object: { type: 'ResourceHealthObservation', id: 'rho:collector-host:1' } });
    assert.ok(lineage.records.length >= 1, 'ResourceHealthObservation has Foundry pipeline lineage');

    // 2. Live Single-Writer protection: syncing a Strategy row with the same ID as Action-authored `strat:p6-gov` MUST FAIL CLOSED!
    await assert.rejects(
      collectAndSyncDomains({
        env,
        domains: ['Strategy'],
        fixture: {
          at: AT,
          domains: {
            Strategy: {
              scope: 'strategy-registry:clash',
              records: {
                Strategy: [{ strategyId: 'strat:p6-gov', title: 'Clobbered by pipeline', owner: 'external' }],
              },
            },
          },
        },
        at: AT,
        operatorClient: operator,
      }),
      /Single-writer violation/,
      'sync:domains must refuse to overwrite Action-authored Strategy',
    );
    // Confirm Action-authored Strategy was NOT clobbered!
    const intact = (await operator.query({ type: 'Strategy', where: { strategyId: 'strat:p6-gov' } })).items[0];
    assert.equal(intact.properties.title, 'P6 Action Strategy');
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});
