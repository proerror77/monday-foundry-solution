// V2 P6 Operational Readiness unit tests:
// 1. Holdout overlap protection (HoldoutWindowIsUntouched, HoldoutClaimMayBeWithdrawn, ExposureRespectsHoldout, InspectDataWindow) + ontology:v2 CLI
// 2. Missing type wiring (RegisterHypothesis, RecordPromotionDecision, ResourceHealthObservation 37th *Source) & single-writer hygiene
// 3. monday-foundry-seam/v1 manifest-index.json verification + tamper/symlink rejection & discovery semver tolerance
// 4. Colab CLI real flag verification, local script SHA-256 verification, and colab:compute CLI wrapper
import assert from 'node:assert/strict';
import { mkdtempSync, readFileSync, realpathSync, rmSync, symlinkSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { parseColabComputeArgs, runColabComputeCli } from '../../scripts/colab-compute.mjs';
import { parseOntologyV2Args, runOntologyV2Command } from '../../scripts/ontology-v2.mjs';
import { parseDomainArgs } from '../../scripts/sync-domains.mjs';
import { guards, queries, register } from '../implementation.mjs';
import {
  COLAB_CLI_FLAG_CONTRACT, createColabComputeAdapter, sha256Hex, verifyColabCliCapabilities,
} from '../integrations/colab-compute.mjs';
import { colabRows, discoverColab } from '../integrations/colab.mjs';
import { runner } from '../integrations/cli.mjs';
import { fixtureExec } from '../integrations/discover.mjs';
import {
  buildManifestIndex, collectDomain, collectInfrastructureDomain, loadDomainManifestFromDir,
  MANIFEST_INDEX_SCHEMA_VERSION, verifyManifestIndex,
} from '../integrations/domain-collectors.mjs';
import { validateDomainRows } from '../integrations/domain-store.mjs';
import { collectAndSyncDomains, verifyNoGovernanceOverwrite } from '../integrations/domain-sync.mjs';
import { GCLOUD, discoverGcp, gcpRows } from '../integrations/gcp.mjs';
import { COLAB } from '../integrations/colab.mjs';
import { document } from '../ontology/index.mjs';
import { checkAdapterVersion, parseSemver } from '../resources/catalogue.mjs';
import {
  assertGovernanceWritableKey, assertPipelineWritableKey, DOMAIN_SOURCES, DUAL_PATH_TYPES, SINGLE_WRITER_CONTRACT,
} from '../resources/domains.mjs';
import { DEFAULT_AT as AT, makeCompleteDomainsFixture } from './fixtures/domains-fixture.mjs';

const SHA_1 = '1'.repeat(64);
const SHA_2 = '2'.repeat(64);
const FUTURE = '2099-01-01T00:00:00.000Z';
const PAST = '2020-01-01T00:00:00.000Z';

function makeMockGraph(initial = {}) {
  const byType = new Map();
  const links = [];
  for (const [type, list] of Object.entries(initial)) {
    byType.set(type, list.map(item => ({
      ref: { type, id: item.id },
      revision: item.revision ?? 1,
      properties: { ...item.properties },
    })));
  }
  const find = ref => (byType.get(ref.type) ?? []).find(o => o.ref.id === ref.id);
  const objects = {
    async read(ref) {
      const hit = find(ref);
      if (!hit) throw Object.assign(new Error(`Not found: ${ref.type}/${ref.id}`), { status: 404, name: 'NotFound' });
      return hit;
    },
    async query({ type }) {
      return { items: [...(byType.get(type) ?? [])] };
    },
    async follow(ref, nav) {
      return links.filter(l => l.from.type === ref.type && l.from.id === ref.id && l.nav === nav)
        .map(l => find(l.to)).filter(Boolean);
    },
    async create(ref, props) {
      if (find(ref)) throw Object.assign(new Error(`Already exists: ${ref.type}/${ref.id}`), { status: 409 });
      const list = byType.get(ref.type) ?? [];
      list.push({ ref, revision: 1, properties: { ...props } });
      byType.set(ref.type, list);
    },
    async edit(ref, revision, patch) {
      const hit = find(ref);
      if (!hit) throw new Error(`Not found: ${ref.type}/${ref.id}`);
      assert.equal(hit.revision, revision);
      hit.revision += 1;
      Object.assign(hit.properties, patch);
    },
    async link(edge) {
      links.push(edge);
    },
    async linkBatch(batch) {
      for (const edge of batch) links.push(edge);
    },
  };
  return { objects, byType, links, find };
}

test('P6.1: HoldoutWindowIsUntouched, WithdrawHoldoutClaim, ExposureRespectsHoldout and InspectDataWindow enforce active holdout protection', async () => {
  const { handlers } = register();
  const { objects, find } = makeMockGraph({
    Dataset: [{ id: 'dataset:usdm', properties: { datasetId: 'dataset:usdm', title: 'Binance USDM' } }],
    DatasetVersion: [
      { id: SHA_1, properties: { snapshotId: SHA_1, title: 'v1', datasetRef: 'dataset:usdm', asOf: AT, version: '1', hash: SHA_1 } },
      { id: SHA_2, properties: { snapshotId: SHA_2, title: 'v2', datasetRef: 'dataset:usdm', asOf: AT, version: '2', hash: SHA_2 } },
    ],
    Study: [
      { id: 'study-a', properties: { studyId: 'study-a', title: 'Study A', problem: 'A', owner: 'research-agent', state: 'Executing' } },
      { id: 'study-b', properties: { studyId: 'study-b', title: 'Study B', problem: 'B', owner: 'research-agent', state: 'Executing' } },
    ],
    ValidationSplit: [],
    DataExposureRecord: [],
  });
  const applyEdit = async (name, input) => {
    let write;
    const res = await handlers.get(name)(input, { edit(r, cb) { write = cb; return r; } });
    await write(objects);
    return res;
  };

  const dsRef = { type: 'Dataset', id: 'dataset:usdm' };
  const studyA = { type: 'Study', id: 'study-a' };
  const studyB = { type: 'Study', id: 'study-b' };
  const ver1 = { type: 'DatasetVersion', id: SHA_1 };
  const ver2 = { type: 'DatasetVersion', id: SHA_2 };

  // 1. Fresh November window is untouched.
  const initialReport = await queries.InspectDataWindow({ dataset: dsRef, rangeFrom: '2026-11-01', rangeTo: '2026-11-05' }, { objects });
  assert.equal(initialReport.untouched, true);
  assert.deepEqual(initialReport.days, { total: 5, untouched: 5, claimed: 0, exposed: 0 });
  assert.deepEqual(initialReport.untouchedDates, ['2026-11-01', '2026-11-02', '2026-11-03', '2026-11-04', '2026-11-05']);
  assert.equal(initialReport.untouchedIntervals.length, 1);

  // 2. Invalid/reversed dates are refused by HoldoutWindowIsUntouched.
  assert.equal(await guards.HoldoutWindowIsUntouched({ study: studyA, dataset: dsRef, rangeFrom: '2026-02-30', rangeTo: '2026-03-01' }, { objects }), false);
  assert.equal(await guards.HoldoutWindowIsUntouched({ study: studyA, dataset: dsRef, rangeFrom: '2026-11-10', rangeTo: '2026-11-05' }, { objects }), false);

  // 3. Study A claims Nov 2..Nov 4 -> succeeds.
  assert.equal(await guards.HoldoutWindowIsUntouched({ study: studyA, dataset: dsRef, datasetVersionRef: SHA_1, rangeFrom: '2026-11-02', rangeTo: '2026-11-04' }, { objects }), true);
  await applyEdit('ClaimHoldout', {
    splitId: 'claim:study-a-nov', title: 'Study A Nov Holdout', study: studyA, dataset: dsRef,
    datasetVersionRef: SHA_1, rangeFrom: '2026-11-02', rangeTo: '2026-11-04', statement: 'Nov 2-4 untouched',
  });

  // 4. InspectDataWindow now reports 3 claimed days, 2 untouched dates (Nov 1, Nov 5), 2 untouched intervals, overlapping study-a & split.
  const afterClaim = await queries.InspectDataWindow({ dataset: dsRef, rangeFrom: '2026-11-01', rangeTo: '2026-11-05' }, { objects });
  assert.equal(afterClaim.untouched, false);
  assert.deepEqual(afterClaim.days, { total: 5, untouched: 2, claimed: 3, exposed: 0 });
  assert.deepEqual(afterClaim.untouchedDates, ['2026-11-01', '2026-11-05']);
  assert.equal(afterClaim.untouchedIntervals.length, 2);
  assert.deepEqual(afterClaim.overlappingStudies, ['study-a']);
  assert.deepEqual(afterClaim.overlappingSplits, ['claim:study-a-nov']);

  // 5. Study B CANNOT claim an overlapping range (even via a second DatasetVersion of the same Dataset!).
  assert.equal(await guards.HoldoutWindowIsUntouched({ study: studyB, dataset: dsRef, datasetVersionRef: SHA_2, rangeFrom: '2026-11-04', rangeTo: '2026-11-06' }, { objects }), false);

  // 6. ExposureRespectsHoldout REFUSES Study B looking at Study A's active holdout (even across DatasetVersion v2!).
  assert.equal(await guards.ExposureRespectsHoldout({
    studyRef: 'study-b', datasetVersion: ver2, rangeFrom: '2026-11-03T00:00:00.000Z', rangeTo: '2026-11-03T23:59:59.999Z', purpose: 'development',
  }, { objects }), false);
  // Also refuses Study A accidentally recording a development look without declaring its holdout claim!
  assert.equal(await guards.ExposureRespectsHoldout({
    studyRef: 'study-a', datasetVersion: ver1, rangeFrom: '2026-11-02T00:00:00.000Z', rangeTo: '2026-11-04T23:59:59.999Z', purpose: 'development',
  }, { objects }), false);
  // Also refuses holdout_scored on unclaimed dates!
  assert.equal(await guards.ExposureRespectsHoldout({
    studyRef: 'study-b', datasetVersion: ver1, rangeFrom: '2026-11-05T00:00:00.000Z', rangeTo: '2026-11-05T23:59:59.999Z', purpose: 'holdout_scored',
  }, { objects }), false);
  // Disjoint development look on Nov 1 IS allowed!
  assert.equal(await guards.ExposureRespectsHoldout({
    studyRef: 'study-b', datasetVersion: ver1, rangeFrom: '2026-11-01T00:00:00.000Z', rangeTo: '2026-11-01T23:59:59.999Z', purpose: 'development',
  }, { objects }), true);

  // 7. WithdrawHoldoutClaim releases Study A's unexposed claim -> Nov 2..Nov 4 becomes untouched again!
  assert.equal(await guards.HoldoutClaimMayBeWithdrawn({ split: { type: 'ValidationSplit', id: 'claim:study-a-nov' } }, { objects }), true);
  await applyEdit('WithdrawHoldoutClaim', { split: { type: 'ValidationSplit', id: 'claim:study-a-nov' }, reason: 'Reprioritized' });
  assert.equal(find({ type: 'ValidationSplit', id: 'claim:study-a-nov' }).properties.frozen, false);
  assert.equal(await guards.HoldoutClaimMayBeWithdrawn({ split: { type: 'ValidationSplit', id: 'claim:study-a-nov' } }, { objects }), false);

  // 8. Study B can now claim Nov 2..Nov 4, score it ONCE as holdout_scored, and then double-look & withdrawal are BOTH refused!
  assert.equal(await guards.HoldoutWindowIsUntouched({ study: studyB, dataset: dsRef, rangeFrom: '2026-11-02', rangeTo: '2026-11-04' }, { objects }), true);
  await applyEdit('ClaimHoldout', {
    splitId: 'claim:study-b-nov', title: 'Study B Nov Holdout', study: studyB, dataset: dsRef,
    datasetVersionRef: SHA_2, rangeFrom: '2026-11-02', rangeTo: '2026-11-04',
  });
  assert.equal(await guards.ExposureRespectsHoldout({
    studyRef: 'study-b', datasetVersion: ver2, splitRef: 'claim:study-b-nov',
    rangeFrom: '2026-11-02T00:00:00.000Z', rangeTo: '2026-11-04T23:59:59.999Z', purpose: 'holdout_scored',
  }, { objects }), true);
  await applyEdit('RecordDataExposure', {
    exposureId: 'gov:exp-b-holdout', title: 'Study B Sealed Holdout Score', principalRef: 'independent-evaluator',
    studyRef: 'study-b', datasetVersion: ver2, splitRef: 'claim:study-b-nov',
    rangeFrom: '2026-11-02T00:00:00.000Z', rangeTo: '2026-11-04T23:59:59.999Z', purpose: 'holdout_scored', exposedAt: AT,
  });

  // Double-look on sealed holdout is REFUSED (same study OR another study, holdout_scored OR development)!
  assert.equal(await guards.ExposureRespectsHoldout({
    studyRef: 'study-b', datasetVersion: ver2, splitRef: 'claim:study-b-nov',
    rangeFrom: '2026-11-02T00:00:00.000Z', rangeTo: '2026-11-04T23:59:59.999Z', purpose: 'holdout_scored',
  }, { objects }), false);
  assert.equal(await guards.ExposureRespectsHoldout({
    studyRef: 'study-a', datasetVersion: ver1,
    rangeFrom: '2026-11-03T00:00:00.000Z', rangeTo: '2026-11-03T23:59:59.999Z', purpose: 'development',
  }, { objects }), false);
  // Cannot withdraw an already-scored claim, and cannot claim already-exposed dates!
  assert.equal(await guards.HoldoutClaimMayBeWithdrawn({ split: { type: 'ValidationSplit', id: 'claim:study-b-nov' } }, { objects }), false);
  assert.equal(await guards.HoldoutWindowIsUntouched({ study: studyA, dataset: dsRef, rangeFrom: '2026-11-03', rangeTo: '2026-11-05' }, { objects }), false);
});

test('P6.1: ontology:v2 CLI parses all commands/flags and dispatches cleanly against V2 client', async () => {
  const opts = parseOntologyV2Args(['--env-project', 'monday-foundry-v2', '--port', '3397', 'claim', 'study-1', 'claim:s1', 'dataset:usdm', '2026-11-01', '2026-11-30', '--dataset-version', SHA_1]);
  assert.equal(opts.project, 'monday-foundry-v2');
  assert.equal(opts.port, 3397);
  assert.equal(opts.command, 'claim');
  assert.equal(opts.datasetVersion, SHA_1);

  const calls = [];
  const getClient = async principal => ({
    async call(fn, input) {
      calls.push({ principal, kind: 'call', fn, input });
      return { untouched: false, days: { total: 5, untouched: 2, claimed: 3, exposed: 0 } };
    },
    async apply(action, input) {
      calls.push({ principal, kind: 'apply', action, input });
      return { ok: true };
    },
    async linked(ref, link, as) {
      calls.push({ principal, kind: 'linked', ref, link, as });
      return [{ ref: { id: 'f-1' }, properties: { verdict: 'supports', markings: ['FOLD_VALIDATION'], studyRef: 'study-1', statement: 'Positive net EV' } }];
    },
  });

  const winRes = await runOntologyV2Command(parseOntologyV2Args(['window', 'dataset:usdm', '2026-11-01', '2026-11-05']), { getClient });
  assert.equal(winRes.exitCode, 1, 'touched window exits 1');
  await runOntologyV2Command(parseOntologyV2Args(['study', 'study-1', 'Does', 'OI', 'predict', 'returns?']), { getClient });
  await runOntologyV2Command(opts, { getClient });
  await runOntologyV2Command(parseOntologyV2Args(['withdraw', 'claim:s1', '--reason', 'canceled']), { getClient });
  await runOntologyV2Command(parseOntologyV2Args(['look', 'study-1', 'exp-1', SHA_1, '2026-11-01', '2026-11-30', 'holdout_scored', '--split', 'claim:s1']), { getClient, now: () => AT });
  const triedRes = await runOntologyV2Command(parseOntologyV2Args(['tried', 'hyp-1']), { getClient });
  assert.match(triedRes.output, /supports.*FOLD_VALIDATION.*study-1/);
  // Verify least-privilege principal routing: holdout_scored defaults to independent-evaluator, tried defaults to operator.
  assert.equal(calls.find(c => c.action === 'RecordDataExposure').principal, 'independent-evaluator');
  assert.equal(calls.find(c => c.kind === 'linked').principal, 'operator');
});

test('P6.2: RegisterHypothesis, RecordPromotionDecision, ResourceHealthObservation 37th *Source, and Single-Writer Hygiene', async () => {
  const { handlers, sources } = register();
  assert.equal(Object.keys(DOMAIN_SOURCES).length, 56, '56 *Source DataSources including public market facts');
  assert.ok(sources.has('ResourceHealthObservationSource'), 'ResourceHealthObservationSource registered');
  assert.ok(document.dataSources.some(s => s.apiName === 'ResourceHealthObservationSource' && s.objectType === 'ResourceHealthObservation'));

  // Infrastructure domain collector normalizes ResourceHealthObservation cleanly.
  const fixture = makeCompleteDomainsFixture();
  const infraRun = collectInfrastructureDomain(fixture.domains.Infrastructure, { at: AT });
  assert.equal(infraRun.complete, true);
  assert.equal(infraRun.rows.length, 1);
  assert.equal(infraRun.rows[0].kind, 'ResourceHealthObservation');
  validateDomainRows(infraRun.rows, 'Infrastructure');

  // RelateDomainRecords({ domain: 'Infrastructure' }) succeeds as no-op when readable and enforces 403 when unreadable.
  const relate = handlers.get('RelateDomainRecords');
  let writeFn;
  const anchor = await relate({ domain: 'Infrastructure' }, { edit(res, fn) { writeFn = fn; return res; } });
  assert.deepEqual(anchor, { type: 'DomainSync', id: 'Infrastructure' });
  await writeFn({ async read() { throw Object.assign(new Error('Not found'), { status: 404 }); } });
  await assert.rejects(
    () => writeFn({ async read() { throw Object.assign(new Error('Permission denied'), { status: 403 }); } }),
    /Permission denied/,
  );

  // RegisterHypothesis creates Hypothesis + HypothesisStudy link.
  const { objects, links } = makeMockGraph({
    Study: [{ id: 'study-h1', properties: { studyId: 'study-h1', title: 'S1', problem: 'P', owner: 'research-agent', state: 'Planning' } }],
    Strategy: [{ id: 'strat-1', properties: { strategyId: 'strat-1', title: 'Strat 1', owner: 'strategy-operations-agent' } }],
    StrategyVersion: [{ id: 'sv-1', properties: { versionId: 'sv-1', title: 'SV1', strategyRef: 'strat-1', codeDigest: SHA_1 } }],
    StrategyValidation: [
      { id: 'val-sub', properties: { validationId: 'val-sub', title: 'V Sub', versionRef: 'sv-1', state: 'Submitted' } },
      { id: 'val-elig', properties: { validationId: 'val-elig', title: 'V Elig', versionRef: 'sv-1', state: 'EligibleForPortfolioReview' } },
    ],
    AllocationProposal: [
      { id: 'alloc-ok', properties: { proposalId: 'alloc-ok', versionRef: 'sv-1', validationRef: 'val-elig', state: 'Approved' } },
      { id: 'alloc-rej', properties: { proposalId: 'alloc-rej', versionRef: 'sv-1', validationRef: 'val-elig', state: 'Rejected' } },
    ],
  });
  let hypWrite;
  await handlers.get('RegisterHypothesis')({
    hypothesisId: 'hyp-1', title: 'Funding Reversal', study: { type: 'Study', id: 'study-h1' },
    statement: 'Extreme positive funding predicts 24h mean reversion', method: 'walk-forward',
  }, { edit(r, fn) { hypWrite = fn; return r; } });
  await hypWrite(objects);
  assert.ok(links.some(l => l.type === 'HypothesisStudy' && l.from.id === 'hyp-1' && l.to.id === 'study-h1'));

  // PromotionDecisionIsAuthorized: refuses eligible on Submitted validation, expired validUntil, or Rejected AllocationProposal; accepts EligibleForPortfolioReview!
  const verRef = { type: 'StrategyVersion', id: 'sv-1' };
  const valSub = { type: 'StrategyValidation', id: 'val-sub' };
  const valElig = { type: 'StrategyValidation', id: 'val-elig' };
  assert.equal(await guards.PromotionDecisionIsAuthorized({ version: verRef, validation: valSub, conclusion: 'eligible', approver: 'risk-reviewer', validUntil: FUTURE }, { objects }), false);
  assert.equal(await guards.PromotionDecisionIsAuthorized({ version: verRef, validation: valElig, conclusion: 'eligible', approver: 'risk-reviewer', validUntil: PAST }, { objects }), false);
  assert.equal(await guards.PromotionDecisionIsAuthorized({ version: verRef, validation: valElig, allocationProposalRef: 'alloc-rej', conclusion: 'eligible', approver: 'risk-reviewer', validUntil: FUTURE }, { objects }), false);
  assert.equal(await guards.PromotionDecisionIsAuthorized({ version: verRef, validation: valElig, allocationProposalRef: 'alloc-ok', conclusion: 'eligible', approver: 'risk-reviewer', validUntil: FUTURE }, { objects }), true);
  assert.equal(await guards.PromotionDecisionIsAuthorized({ version: verRef, validation: valSub, conclusion: 'not_eligible', approver: 'risk-reviewer' }, { objects }), true);

  let promoWrite;
  await handlers.get('RecordPromotionDecision')({
    promotionId: 'promo-1', title: 'Promote to Paper', version: verRef, validation: valElig,
    environment: 'paper', approver: 'risk-reviewer', conclusion: 'eligible', validUntil: FUTURE,
  }, { edit(r, fn) { promoWrite = fn; return r; } });
  await promoWrite(objects);
  assert.ok(links.some(l => l.type === 'PromotionDecisionVersion' && l.from.id === 'promo-1'));
  assert.ok(links.some(l => l.type === 'PromotionDecisionValidation' && l.from.id === 'promo-1'));

  // Single-writer hygiene: all 16 dual-path types covered, namespaces strictly partitioned, and forged holdout_claim blocked in pipelines.
  assert.equal(DUAL_PATH_TYPES.length, 16);
  for (const type of ['BacktestReport', 'Evidence', 'ResearchEvaluation', 'Strategy', 'StrategyVersion', 'Portfolio', 'TradingAccount', 'PortfolioSnapshot', 'RiskPolicy', 'TradingRuntime', 'ExecutionVenue', 'Dataset', 'DatasetVersion', 'DataQualityReport', 'DataExposureRecord', 'ValidationSplit']) {
    assert.ok(SINGLE_WRITER_CONTRACT[type], `single-writer contract covers ${type}`);
  }
  assert.throws(() => assertPipelineWritableKey('Strategy', 'gov:strat-1', {}), /Single-writer violation/);
  assert.throws(() => assertPipelineWritableKey('Dataset', 'v1:market:btc', {}), /Single-writer violation/);
  assert.throws(() => assertPipelineWritableKey('ValidationSplit', 'claim:nov', {}), /Single-writer violation/);
  assert.throws(
    () => assertPipelineWritableKey('ValidationSplit', 'split:forged', { rule: JSON.stringify({ kind: 'holdout_claim', state: 'active' }) }),
    /Single-writer violation/,
  );
  assert.throws(() => assertGovernanceWritableKey('Strategy', 'src:strat-1'), /Single-writer violation/);
  assert.throws(() => assertGovernanceWritableKey('Portfolio', 'duckdb:pf-1'), /Single-writer violation/);

  // collectDomain fails closed on governance-reserved keys; Governance Actions fail closed on source-mirror keys.
  assert.throws(
    () => collectDomain('Strategy', { records: { Strategy: [{ strategyId: 'gov:bad', title: 'Bad', owner: 'op' }] } }, { at: AT }),
    /Single-writer violation/,
  );
  await assert.rejects(
    () => handlers.get('RegisterStrategy')({ strategyId: 'src:mirror-strat', title: 'Bad', owner: 'op' }, {}),
    /Single-writer violation/,
  );
  await assert.rejects(
    () => handlers.get('ClaimHoldout')({ splitId: 'sync:forged', title: 'Bad', study: { type: 'Study', id: 's' }, dataset: { type: 'Dataset', id: 'd' }, rangeFrom: '2026-11-01', rangeTo: '2026-11-02' }, {}),
    /Single-writer violation/,
  );

  // Live single-writer check: rejects Action-authored object (0 pipeline records), allows pipeline-authored object (>=1 pipeline record).
  const mockOp = (existingIds, pipelineIds) => ({
    async query({ type, where }) {
      const id = Object.values(where)[0];
      return { items: existingIds.has(`${type}:${id}`) ? [{ ref: { type, id } }] : [] };
    },
    async service(name, { object }) {
      assert.equal(name, 'trace_object_lineage');
      return { ref: object, records: pipelineIds.has(`${object.type}:${object.id}`) ? [{ buildId: 'b1' }] : [] };
    },
  });
  const sampleRun = [{ domain: 'Strategy', rows: [{ kind: 'Strategy', key: 'strat-1', properties: { strategyId: 'strat-1' } }] }];
  await assert.rejects(() => verifyNoGovernanceOverwrite(mockOp(new Set(['Strategy:strat-1']), new Set()), sampleRun), /Single-writer violation/);
  await verifyNoGovernanceOverwrite(mockOp(new Set(['Strategy:strat-1']), new Set(['Strategy:strat-1'])), sampleRun);
});

test('P6.3: monday-foundry-seam/v1 manifest-index.json verifies SHA-256/counts/complete/symlinks and fails closed on tampering', async () => {
  const parsedArgs = parseDomainArgs(['--manifest-dir', '/tmp/m', '--require-index', '--domain', 'Infrastructure']);
  assert.equal(parsedArgs.requireIndex, true);
  assert.deepEqual(parsedArgs.domains, ['Infrastructure']);

  const dir = mkdtempSync(join(tmpdir(), 'monday-seam-index-'));
  const outsideDir = mkdtempSync(join(tmpdir(), 'monday-seam-outside-'));
  try {
    const fixture = makeCompleteDomainsFixture();
    writeFileSync(join(dir, 'risk.json'), JSON.stringify(fixture.domains.Risk, null, 2));
    writeFileSync(join(dir, 'infrastructure.json'), JSON.stringify(fixture.domains.Infrastructure, null, 2));

    // 1. Backwards-compatible when manifest-index.json is absent and requireIndex is false.
    const noIdx = verifyManifestIndex(dir, { domains: ['Risk'], requireIndex: false });
    assert.deepEqual(noIdx, { present: false, verified: false, schemaVersion: undefined, entries: {} });
    // 2. --require-index fails closed when manifest-index.json is absent.
    assert.throws(() => verifyManifestIndex(dir, { domains: ['Risk'], requireIndex: true }), /required/);

    // 3. Valid monday-foundry-seam/v1 manifest-index.json passes and works in collectAndSyncDomains dry-run!
    const index = buildManifestIndex(dir, ['Risk', 'Infrastructure'], { generatedAt: AT });
    assert.equal(index.schemaVersion, MANIFEST_INDEX_SCHEMA_VERSION);
    writeFileSync(join(dir, 'manifest-index.json'), JSON.stringify(index, null, 2));
    const verified = verifyManifestIndex(dir, { domains: ['Risk', 'Infrastructure'], requireIndex: true });
    assert.equal(verified.verified, true);
    assert.equal(verified.entries.Infrastructure.recordCount, 1);

    const dry = await collectAndSyncDomains({ domains: ['Risk', 'Infrastructure'], manifestDir: dir, requireIndex: true, dryRun: true, at: AT });
    assert.equal(dry.manifestIndex.verified, true);
    assert.equal(dry.runs.length, 2);

    // 4. --require-index fails closed when a requested domain is omitted from manifest-index.json.
    assert.throws(() => verifyManifestIndex(dir, { domains: ['Risk', 'Trading'], requireIndex: true }), /missing required Domain "Trading"/);

    // 5. Unknown schemaVersion fails closed.
    writeFileSync(join(dir, 'manifest-index.json'), JSON.stringify({ ...index, schemaVersion: 'monday-foundry-seam/v99' }));
    assert.throws(() => verifyManifestIndex(dir), /Unsupported manifest-index\.json schemaVersion/);

    // 6. Tampered domain file fails SHA-256 check!
    writeFileSync(join(dir, 'manifest-index.json'), JSON.stringify(index, null, 2));
    writeFileSync(join(dir, 'risk.json'), JSON.stringify(fixture.domains.Risk, null, 2) + '\n');
    assert.throws(() => verifyManifestIndex(dir), /SHA-256 digest mismatch/);

    // 7. Mismatched recordCount fails closed.
    writeFileSync(join(dir, 'risk.json'), JSON.stringify(fixture.domains.Risk, null, 2));
    const badCountIndex = structuredClone(index);
    badCountIndex.domains.Risk.recordCount = 999;
    writeFileSync(join(dir, 'manifest-index.json'), JSON.stringify(badCountIndex));
    assert.throws(() => verifyManifestIndex(dir), /recordCount mismatch/);

    // 8. Mismatched complete flag fails closed.
    const badCompleteIndex = structuredClone(index);
    badCompleteIndex.domains.Risk.complete = false;
    writeFileSync(join(dir, 'manifest-index.json'), JSON.stringify(badCompleteIndex));
    assert.throws(() => verifyManifestIndex(dir), /complete flag mismatch/);

    // 9. Missing declared file fails closed.
    const missingFileIndex = structuredClone(index);
    missingFileIndex.domains.Trading = { file: 'trading.json', sha256: SHA_1, recordCount: 0, complete: true };
    writeFileSync(join(dir, 'manifest-index.json'), JSON.stringify(missingFileIndex));
    assert.throws(() => verifyManifestIndex(dir), /does not exist/);

    // 10. Symlinked domain file or manifest-index.json fails closed!
    const outsideData = join(outsideDir, 'data.json');
    writeFileSync(outsideData, JSON.stringify(fixture.domains.Data));
    symlinkSync(outsideData, join(dir, 'data.json'));
    const symIndex = structuredClone(index);
    symIndex.domains.Data = { file: 'data.json', sha256: sha256Hex(JSON.stringify(fixture.domains.Data)), recordCount: 7, complete: true };
    writeFileSync(join(dir, 'manifest-index.json'), JSON.stringify(symIndex));
    assert.throws(() => verifyManifestIndex(dir), /symbolic link/);
    assert.ok(loadDomainManifestFromDir(dir, 'Risk').records);
  } finally {
    rmSync(dir, { recursive: true, force: true });
    rmSync(outsideDir, { recursive: true, force: true });
  }
});

test('P6.3: discovery & adapter semver tolerance accepts routine patch bumps with metadata/warnings and rejects incompatible versions', async () => {
  assert.deepEqual(parseSemver('550.0.1'), { major: 550, minor: 0, patch: 1, raw: '550.0.1' });
  assert.equal(parseSemver('not-a-version'), undefined);

  // GCP patch/minor bump within major 550 stays compatible with warning; major 551/549 or unparseable fails.
  const gcpPatch = checkAdapterVersion('gcp', '550.0.1');
  assert.equal(gcpPatch.compatible, true);
  assert.equal(gcpPatch.exactMatch, false);
  assert.equal(gcpPatch.detectedVersion, '550.0.1');
  assert.equal(gcpPatch.verifiedWith, '550.0.0');
  assert.match(gcpPatch.warning, /550\.0\.1.*550\.0\.0/);
  assert.equal(checkAdapterVersion('gcp', '550.2.0').compatible, true);
  assert.equal(checkAdapterVersion('gcp', '551.0.0').compatible, false);
  assert.equal(checkAdapterVersion('gcp', '549.9.9').compatible, false);
  assert.equal(checkAdapterVersion('gcp', 'bad').compatible, false);

  // Colab pre-1.0 patch bump (0.8.1) stays compatible with warning; minor bump (0.9.0) or major bump (1.0.0) fails.
  const colabPatch = checkAdapterVersion('colab', '0.8.1');
  assert.equal(colabPatch.compatible, true);
  assert.equal(colabPatch.exactMatch, false);
  assert.match(colabPatch.warning, /0\.8\.1.*0\.8\.0/);
  assert.equal(checkAdapterVersion('colab', '0.9.0').compatible, false);
  assert.equal(checkAdapterVersion('colab', '1.0.0').compatible, false);
  assert.equal(checkAdapterVersion('colab', undefined).compatible, false);

  // Verify gcpRows / colabRows keep ResourceCapability available on patch bump and flip to unknown on incompatible major!
  const baseGcp = {
    at: AT,
    active: [{ account: 'ops@example.com', status: 'ACTIVE' }],
    project: { projectId: 'lab-proj', name: 'Lab', lifecycleState: 'ACTIVE' },
    billing: { billingAccountName: 'billingAccounts/000000-AAAAAA-111111', billingEnabled: true },
    billingAccount: { displayName: 'Billing', open: true },
    iam: { bindings: [{ role: 'roles/viewer', members: ['user:ops@example.com'] }] },
  };
  const gcpPatchRows = gcpRows({ ...baseGcp, version: { 'Google Cloud SDK': '550.0.1' } });
  assert.equal(gcpPatchRows.find(r => r.key === 'gcp:DiscoverCloudResources').properties.availabilityState, 'available');
  assert.match(gcpPatchRows.find(r => r.kind === 'ProviderAdapterBinding').properties.title, /550\.0\.1.*verifiedWith 550\.0\.0/);

  const gcpMajorRows = gcpRows({ ...baseGcp, version: { 'Google Cloud SDK': '551.0.0' } });
  assert.equal(gcpMajorRows.find(r => r.key === 'gcp:DiscoverCloudResources').properties.availabilityState, 'unknown');

  const whoami = 'Auth provider: adc\nEmail: x@example.com\nScopes:\n  - openid\n  - https://www.googleapis.com/auth/userinfo.email\n  - https://www.googleapis.com/auth/colaboratory\n';
  const help = 'Usage: colab new\n--tpu Supported: V5E1, V6E1.\n--gpu Supported: T4, L4, G4, H100, A100.\n';
  const usage = 'Current balance: 100 compute units\nUsage rate: 0/hr\nActive assignments: 0\n';
  const sessions = '[colab] No active sessions found on server.\n';
  const colabPatchRows = colabRows({ at: AT, version: 'Version: 0.8.1\n', whoami, usage, sessions, help });
  assert.equal(colabPatchRows.find(r => r.key === 'colab:DiscoverComputeCapabilities').properties.availabilityState, 'available');
  assert.equal(colabPatchRows.find(r => r.key === 'colab:AllocateCompute').properties.availabilityState, 'available');
  assert.match(colabPatchRows.find(r => r.kind === 'ProviderAdapterBinding').properties.title, /0\.8\.1.*verifiedWith 0\.8\.0/);

  const colabMajorRows = colabRows({ at: AT, version: 'Version: 1.0.0\n', whoami, usage, sessions, help });
  assert.equal(colabMajorRows.find(r => r.key === 'colab:DiscoverComputeCapabilities').properties.availabilityState, 'unknown');

  // discoverColab and discoverGcp include versionCheck & warnings on patch bump.
  const colabRun = await discoverColab({
    run: runner('colab', COLAB.read, {
      exec: fixtureExec({
        version: { stdout: 'Version: 0.8.1\n' },
        'help new': { stdout: help },
        '--config={config} --auth=adc whoami': { stdout: whoami },
        '--config={config} --auth=adc sessions': { stdout: sessions },
        '--config={config} --auth=adc usage': { stdout: usage },
      }),
    }),
    config: '/tmp/c.json',
    at: AT,
  });
  assert.equal(colabRun.versionCheck.detectedVersion, '0.8.1');
  assert.equal(colabRun.versionCheck.verifiedWith, '0.8.0');
  assert.equal(colabRun.warnings.length, 1);

  const gcpRun = await discoverGcp({
    run: runner('gcloud', GCLOUD.read, {
      exec: fixtureExec({
        'version --format=json': { json: { 'Google Cloud SDK': '550.0.1' } },
        'auth list --filter=status:ACTIVE --format=json': { json: baseGcp.active },
        'projects describe lab-proj --format=json': { json: baseGcp.project },
        'billing projects describe lab-proj --format=json': { json: baseGcp.billing },
        'billing accounts describe 000000-AAAAAA-111111 --format=json': { json: baseGcp.billingAccount },
        'projects get-iam-policy lab-proj --format=json': { json: baseGcp.iam },
        'compute instances list --project=lab-proj --format=json': { json: [] },
        'storage buckets list --project=lab-proj --format=json': { json: [] },
        'compute project-info describe --project=lab-proj --format=json': { json: {} },
      }),
    }),
    project: 'lab-proj',
    at: AT,
  });
  assert.equal(gcpRun.versionCheck.detectedVersion, '550.0.1');
  assert.equal(gcpRun.warnings.length, 1);
});

test('P6.4: colab-compute verifies real CLI flags, enforces local script SHA-256, tolerates patch bumps, and wraps CLI cleanly', async () => {
  // 1. verifyColabCliCapabilities detects missing fake/removed flags fail-closed and passes when real flags exist.
  const okHelpExec = fixtureExec({
    version: { stdout: 'Version: 0.8.1\n' },
    'help new': { stdout: 'Usage: colab new --session -s --gpu --tpu --high-mem' },
    'help exec': { stdout: 'Usage: colab exec --session -s --file -f --env' },
    'help download': { stdout: 'Usage: colab download --session -s remote_path local_path' },
    'help status': { stdout: 'Usage: colab status --session -s' },
    'help log': { stdout: 'Usage: colab log --session -s' },
    'help restart-kernel': { stdout: 'Usage: colab restart-kernel --session -s' },
    'help stop': { stdout: 'Usage: colab stop --session -s' },
  });
  const okCheck = await verifyColabCliCapabilities({ exec: okHelpExec });
  assert.equal(okCheck.ok, true);
  assert.equal(okCheck.versionCheck.detectedVersion, '0.8.1');
  assert.deepEqual(Object.keys(okCheck.subcommands).sort(), Object.keys(COLAB_CLI_FLAG_CONTRACT).sort());

  const missingFlagCheck = await verifyColabCliCapabilities({
    exec: fixtureExec({
      version: { stdout: 'Version: 0.8.0\n' },
      'help new': { stdout: 'Usage: colab new --session -s --gpu --tpu' }, // missing --high-mem
      'help exec': { stdout: 'Usage: colab exec --session -s --file -f --env' },
      'help download': { stdout: 'Usage: colab download --session -s remote_path local_path' },
      'help status': { stdout: 'Usage: colab status --session -s' },
      'help log': { stdout: 'Usage: colab log --session -s' },
      'help restart-kernel': { stdout: 'Usage: colab restart-kernel --session -s' },
      'help stop': { stdout: 'Usage: colab stop --session -s' },
    }),
  });
  assert.equal(missingFlagCheck.ok, false);
  assert.deepEqual(missingFlagCheck.subcommands.new.missing, ['--high-mem']);

  // 2. Patch-bump tolerance (0.8.1) in Colab compute adapter + local script SHA-256 verification!
  const scriptDir = mkdtempSync(join(tmpdir(), 'monday-colab-script-'));
  try {
    const scriptPath = join(scriptDir, 'job.py');
    const scriptBody = 'print("hello monday")\n';
    const scriptDigest = sha256Hex(scriptBody);
    writeFileSync(scriptPath, scriptBody);

    const adapter = createColabComputeAdapter({
      exec: async (_p, args) => {
        const cmd = args.filter(a => !a.startsWith('--config=') && a !== '--auth=adc').join(' ');
        if (cmd === 'version') return { exitCode: 0, stdout: 'Version: 0.8.1\n', stderr: '' };
        if (cmd === 'status -s lease-9') return { exitCode: 0, stdout: '[lease-9] gpu-t4-s-09 | Hardware: T4 | Shape: Standard | Variant: GPU | Status: IDLE\n', stderr: '' };
        if (cmd.startsWith('exec -s lease-9 -f ') && cmd.includes('--env MONDAY_JOB_ID=job-9')) {
          const stagedFile = args[args.indexOf('-f') + 1];
          assert.notEqual(stagedFile, scriptPath, 'exec must receive private staged copy, not raw scriptPath');
          const stagedSrc = readFileSync(stagedFile, 'utf8');
          const nonce = /_NONCE = "([a-f0-9]+)"/.exec(stagedSrc)?.[1];
          assert.ok(nonce, 'staged launcher embeds per-call nonce');
          return {
            exitCode: 0,
            stdout: `MONDAY_JOB_LAUNCHER:${nonce}:${JSON.stringify({ jobId: 'job-9', externalId: 'ext-job-9', status: 'accepted' })}\n`,
            stderr: '',
          };
        }
        return { exitCode: 1, stdout: '', stderr: `Unexpected: ${cmd}` };
      },
      now: () => AT,
    });
    // Tampered/mismatched scriptDigest is refused BEFORE running colab exec!
    await assert.rejects(
      () => adapter.SubmitComputeJob({ session: 'lease-9', jobId: 'job-9', scriptPath, scriptDigest: SHA_2, inputDigest: SHA_1 }),
      /Local script SHA-256 mismatch/,
    );
    const runRes = await adapter.SubmitComputeJob({ session: 'lease-9', jobId: 'job-9', scriptPath, scriptDigest, inputDigest: SHA_1 });
    assert.equal(runRes.status, 'accepted');
    assert.equal(runRes.receipt.cliVersion.detectedVersion, '0.8.1');
    assert.equal(runRes.receipt.cliVersion.verifiedWith, '0.8.0');
    assert.equal(runRes.receipt.verifiedSource, 'colab:colab-cli/0.8.1');

    // 3. colab:compute CLI parser + fixture dry-run + --post-receipt!
    const parsed = parseColabComputeArgs(['AllocateCompute', '--dry-run', '--post-receipt', '--sequence', '3', '--port', '3397']);
    assert.equal(parsed.command, 'AllocateCompute');
    assert.equal(parsed.dryRun, true);
    assert.equal(parsed.postReceipt, true);
    assert.equal(parsed.sequence, 3);

    const fixturePath = join(scriptDir, 'colab-fixture.json');
    let allocated = false;
    writeFileSync(fixturePath, JSON.stringify({
      now: AT,
      input: { session: 'lease-cli-1', accelerator: 'T4', highMemory: true },
      responses: {
        version: { stdout: 'Version: 0.8.0\n' },
        '--config={config} --auth=adc sessions': { stdout: '[lease-cli-1] gpu-t4-hi-01 | Hardware: T4 | Shape: HIGHMEM | Variant: GPU\n' },
      },
    }));
    const posted = [];
    const cliDry = await runColabComputeCli(parseColabComputeArgs(['AllocateCompute', '--fixture', fixturePath, '--dry-run']));
    assert.equal(cliDry.mode, 'dry-run');
    assert.equal(cliDry.postedReceipt, false);
    assert.equal(cliDry.result.endpoint, 'gpu-t4-hi-01');

    const cliPost = await runColabComputeCli(parseColabComputeArgs(['AllocateCompute', '--fixture', fixturePath, '--post-receipt', '--artifact-dir', realpathSync(scriptDir)]), {
      getClient: async principal => ({
        async apply(action, input, reqId) {
          posted.push({ principal, action, input, reqId });
          return { ok: true };
        },
      }),
    });
    assert.equal(cliPost.postedReceipt, true);
    assert.equal(posted.length, 1);
    assert.equal(posted[0].principal, 'infrastructure-agent');
    assert.equal(posted[0].action, 'RecordExecutionReceipt');
    assert.equal(posted[0].input.externalId, 'gpu-t4-hi-01');
    assert.equal(allocated, false);
  } finally {
    rmSync(scriptDir, { recursive: true, force: true });
  }
});
