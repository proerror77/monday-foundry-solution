// This upgrade has its own disposable cluster and a full pre/post RBAC test.
// Keep it independent of the runtime suite's cumulative file timeout.
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { before, test } from 'node:test';
import { unifiedClient } from '../../lib/foundry-target.mjs';
import { environment } from '../../scripts/environment.mjs';
import { holdTestSlot } from '../../scripts/test-slot.mjs';

holdTestSlot();
const p4Backups = mkdtempSync(join(tmpdir(), 'monday-v3-p4-e2e-backups-'));
const p4Env = environment('monday-foundry-v3-p4-e2e', 3494, { backups: p4Backups });
before(() => p4Env.reset({ quiet: true }));

test('MondayV3 P4 Gate-1 Researcher Self-Improvement: Engine bi-temporal >32 transitions, single-active concurrency, anti-overlap/anti-future/missing-evidence 409 rejections, live next-round query-driven reject->adopt->rollback lifecycle, RBAC/MAC zero-taint, and official c0fc9db5 (3.19.0)->P4 upgrade', { timeout: 900_000 }, async () => {
  const {
    runIsolatedP4Gate1ContractProof,
    runOfficialMainlineToP4UpgradeProof,
  } = await import('../../research-pipeline/v3-rsi/p4-researcher-v3-client.mjs');

  try {
    // 1. Genuine unmodified 6-file c0fc9db5 (3.19.0) runtime -> same-Postgres in-place switch to P4 HEAD (zero hybrid package!)
    const upgradeProof = await runOfficialMainlineToP4UpgradeProof({
      env: p4Env,
      unifiedClient,
    });
    assert.equal(upgradeProof.schema, 'monday.v3.p4_upgrade_from_c0fc9db5_319_proof.v2');
    assert.equal(upgradeProof.baselineCommit, 'c0fc9db536f20935457c889d46a9d0da6fc794ee');
    assert.equal(upgradeProof.baselineVersion, '3.19.0');
    assert.equal(upgradeProof.baselineDefinitionDigest, 'be088f6855b368f76abf9c5a0d4ee7b1e17ebb938d6becd610cedd42324c3180');
    assert.equal(upgradeProof.baselineImplSha256, '201c18e9f9f0307aed32aeef081a1a0a89271a10d77bfaaf23d8aa9256e5bf18');
    assert.equal(upgradeProof.baselinePackageUnmodifiedVerified, true);
    assert.equal(upgradeProof.preUpgradeLiveImplSha256, '201c18e9f9f0307aed32aeef081a1a0a89271a10d77bfaaf23d8aa9256e5bf18');
    assert.notEqual(upgradeProof.postUpgradeLiveImplSha256, upgradeProof.preUpgradeLiveImplSha256);
    assert.notEqual(upgradeProof.postUpgradeRuntimeId, upgradeProof.preUpgradeRuntimeId);
    assert.equal(upgradeProof.samePostgresContainerVerified, true);
    assert.ok(upgradeProof.immutableReleaseLedgerCount >= 2);
    assert.equal(upgradeProof.upgradedVersion, '3.20.3');
    assert.equal(upgradeProof.upgradeAction, 'in-place-runtime-switch-same-postgres');
    assert.equal(upgradeProof.baselineRbacProbes403, '14/14');
    assert.equal(upgradeProof.upgradedRbacProbes403, '42/42');
    assert.equal(upgradeProof.prePostParityVerified.inspectCexReplayPositiveAndNegative, true);
    assert.equal(upgradeProof.prePostParityVerified.forwardReplicationRbac403, true);
    assert.equal(upgradeProof.prePostParityVerified.compareResearchRuns, true);
    assert.equal(upgradeProof.prePostParityVerified.inspectResearchReplication, true);
    assert.equal(upgradeProof.prePostParityVerified.inspectResearchDecision, true);
    assert.equal(upgradeProof.prePostParityVerified.inspectEvaluationReport, true);
    assert.equal(upgradeProof.prePostParityVerified.queryResearchLabIndexNoAsOf, true);
    assert.equal(upgradeProof.prePostParityVerified.queryResearchLabIndexWithAsOfBaselineStatus, 409);
    assert.equal(upgradeProof.prePostParityVerified.queryResearchLabIndexWithAsOfPostUpgradeStatus, 200);
    assert.equal(upgradeProof.p4BitemporalAsOfIndependentVerified, true);
    assert.equal(upgradeProof.researchLab313PreservedVerified, true);
    assert.equal(upgradeProof.cexReplayAndResearchRun317PreservedVerified, true);
    assert.equal(upgradeProof.researchReplication318PreservedVerified, true);
    assert.equal(upgradeProof.forwardReplication319PreservedVerified, true);
    assert.equal(upgradeProof.r28EvidencePreservedVerified, true);
    assert.equal(upgradeProof.polymarket312PreservedVerified, true);
    assert.equal(upgradeProof.zeroRegressionsVerified, true);

    // 2. Full synthetic P4 Gate-1 contract proof on isolated live Docker MondayV3
    const [opTok, resTok, evalTok, opsTok, mktTok, riskTok, depTok] = await Promise.all([
      p4Env.token('operator'),
      p4Env.token('research-agent'),
      p4Env.token('independent-evaluator'),
      p4Env.token('trading-operations-agent'),
      p4Env.token('market-intelligence-agent'),
      p4Env.token('portfolio-risk-agent'),
      p4Env.token('strategy-deployment-agent'),
    ]);
    const mk = (token) => unifiedClient({
      baseUrl: p4Env.base,
      token,
      organization: 'monday',
      ontology: 'MondayV3',
    });
    const proof = await runIsolatedP4Gate1ContractProof({
      foundryUrl: p4Env.base,
      researchToken: resTok,
      organization: 'monday',
      ontology: 'MondayV3',
      operator: mk(opTok),
      research: mk(resTok),
      evaluator: mk(evalTok),
      tradingOps: mk(opsTok),
      marketIntel: mk(mktTok),
      portfolioRisk: mk(riskTok),
      strategyDeploy: mk(depTok),
    });
    assert.equal(proof.schema, 'monday.v3.p4_gate1_synthetic_contract_proof.v1');
    assert.equal(proof.isSyntheticContractFixture, true);
    assert.equal(proof.bitemporalTransitionsVerified, 36);
    assert.equal(proof.singleActiveConcurrencyVerified, true);
    assert.equal(proof.antiOverlapAndCausalityRejectionsVerified, 10);
    assert.equal(proof.lifecycleRejectAdoptRollbackVerified, true);
    assert.equal(proof.rbacAndMacZeroTaintVerified, true);
    assert.equal(proof.rawJsonParityVerified, true);
  } finally {
    p4Env.reset({ quiet: true });
    rmSync(p4Backups, { recursive: true, force: true });
  }
});
