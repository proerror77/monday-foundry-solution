// V2 P4 unit tests: V1 -> V2 lossless ledger migration transform, SHA-256 tamper detection, dry-run diff,
// idempotent MigrateV1LedgerObject handler, conflict rejection, and CLI arg parsing.
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { evidence } from '../../scripts/import-studies.mjs';
import { parseMigrateArgs } from '../../scripts/migrate-v1.mjs';
import { daysBetween } from '../../src/implementation.mjs';
import {
  applyV1Migration, diffMigrationPlan, planV1ToV2Migration, sha256Canonical,
  TYPES, V1_EXPORT_FORMAT, V1_LINK_SPECS, V1_OBJECT_TYPES, verifyV1ExportIntegrity, verifyV1ToV2Migration,
} from '../migrations/v1.mjs';
import { register } from '../package/implementation.mjs';

/** Builds a complete, canonical V1 export snapshot from committed `evidence/2026-12-studies.json` plus extra V1 states. */
export function buildV1SnapshotFromEvidence() {
  const objects = Object.fromEntries(V1_OBJECT_TYPES.map(t => [t, []]));
  const links = Object.fromEntries(V1_LINK_SPECS.map(l => [l.apiName, []]));
  const seenDataset = new Set();
  const seenEvidence = new Set();
  const monthMap = new Map();

  const ensureMonth = (marketId, month) => {
    const id = `${marketId}:${month}`;
    if (!monthMap.has(id)) {
      monthMap.set(id, { id, title: `${marketId} ${month}`, marketId, month, exposedDays: new Set(), reservedDays: [] });
    }
    return monthMap.get(id);
  };

  const markets = new Map();
  for (const m of [evidence.market, ...(evidence.markets ?? [])]) if (m && !markets.has(m.id)) markets.set(m.id, m);
  for (const m of markets.values()) objects.Market.push({ id: m.id, revision: 1, properties: m });
  for (const cm of evidence.costModels) objects.CostModel.push({ id: cm.id, revision: 1, properties: cm });
  // Add an unreferenced CostModel to prove even unreferenced V1 CostModels are never silently dropped.
  objects.CostModel.push({
    id: 'vip-5bps', revision: 1,
    properties: { id: 'vip-5bps', title: '5 bps VIP maker', roundTripBps: 5, includesFunding: true },
  });
  for (const h of evidence.hypotheses) objects.Hypothesis.push({ id: h.id, revision: 1, properties: h });

  for (const s of evidence.studies) {
    const marketId = s.market ?? evidence.market.id;
    const isSuperseded = evidence.studies.some(other => (other.supersedes ?? []).includes(s.id));
    objects.Study.push({
      id: s.id, revision: isSuperseded ? 2 : 1,
      properties: {
        id: s.id, title: s.title, question: s.question, boundary: s.boundary,
        state: isSuperseded ? 'superseded' : 'reported',
        pullRequest: s.pullRequest, commitSha: s.commitSha,
      },
    });
    for (const hId of s.tests) links.StudyHypotheses.push({ from: s.id, to: hId });
    for (const bId of s.buildsOn) links.StudyBuildsOn.push({ from: s.id, to: bId });
    for (const supId of s.supersedes ?? []) links.StudySupersedes.push({ from: s.id, to: supId });
    for (const d of s.datasets) {
      if (!seenDataset.has(d.id)) {
        seenDataset.add(d.id);
        objects.Dataset.push({ id: d.id, revision: 1, properties: d });
        links.DatasetMarket.push({ from: d.id, to: marketId });
      }
      links.StudyDatasets.push({ from: s.id, to: d.id });
    }
    for (const e of s.evidence) {
      if (!seenEvidence.has(e.id)) {
        seenEvidence.add(e.id);
        objects.Evidence.push({ id: e.id, revision: 1, properties: e });
      }
      links.StudyEvidence.push({ from: s.id, to: e.id });
    }
    for (const exp of s.exposures) {
      objects.Exposure.push({
        id: exp.id, revision: 1,
        properties: {
          id: exp.id, title: exp.title, marketId, role: exp.role,
          firstDay: exp.firstDay, lastDay: exp.lastDay,
          exposedSince: exp.exposedSince ?? s.exposedSince, basis: s.basis,
        },
      });
      links.ExposureStudy.push({ from: exp.id, to: s.id });
      const touchedMonths = new Set();
      for (const day of daysBetween(exp.firstDay, exp.lastDay)) {
        const month = day.slice(0, 7);
        const dom = Number(day.slice(8, 10));
        ensureMonth(marketId, month).exposedDays.add(dom);
        touchedMonths.add(`${marketId}:${month}`);
      }
      for (const mmId of touchedMonths) links.ExposureMonths.push({ from: exp.id, to: mmId });
    }
    for (const c of s.disputedClaims ?? []) {
      objects.HoldoutClaim.push({
        id: c.id, revision: 1,
        properties: {
          id: c.id, title: c.title, marketId, statement: c.statement,
          firstDay: c.firstDay, lastDay: c.lastDay, state: 'disputed', claimedAt: c.claimedAt,
        },
      });
      links.ClaimStudy.push({ from: c.id, to: s.id });
      links.ClaimContradictions.push({ from: c.id, to: c.contradictedBy });
      links.ClaimMonths.push({ from: c.id, to: `${marketId}:${c.firstDay.slice(0, 7)}` });
    }
    for (const f of s.findings) {
      objects.Finding.push({
        id: f.id, revision: 1,
        properties: {
          id: f.id, title: f.title, statement: f.statement, verdict: f.verdict,
          ...(f.netBps !== undefined ? { netBps: f.netBps } : {}),
          ...(f.sampleCount !== undefined ? { sampleCount: f.sampleCount } : {}),
          markings: f.markings,
        },
      });
      links.FindingExposure.push({ from: f.id, to: f.exposure });
      links.FindingHypothesis.push({ from: f.id, to: f.hypothesis });
      links.FindingCostModel.push({ from: f.id, to: f.costModel });
    }
  }

  // Add a planned Study + accepted HoldoutClaim (with reservedDays) and a running Study to cover all 4 V1 Study states.
  objects.Study.push(
    {
      id: 'dec-holdout-study', revision: 1,
      properties: { id: 'dec-holdout-study', title: 'December Planned Holdout', question: 'Does B19 hold in December?', boundary: 'canonical_campaign', state: 'planned' },
    },
    {
      id: 'jan-running-study', revision: 2,
      properties: { id: 'jan-running-study', title: 'January Running Study', question: 'Does volatility regime filter help?', boundary: 'canonical_campaign', state: 'running' },
    },
  );
  objects.HoldoutClaim.push({
    id: 'dec-holdout-claim', revision: 1,
    properties: {
      id: 'dec-holdout-claim', title: 'December Sealed Holdout', marketId: evidence.market.id,
      statement: 'December untouched holdout', firstDay: '2026-12-01', lastDay: '2026-12-05',
      state: 'accepted', claimedAt: '2026-12-06T00:00:00.000Z',
    },
  });
  links.ClaimStudy.push({ from: 'dec-holdout-claim', to: 'dec-holdout-study' });
  const decMonth = ensureMonth(evidence.market.id, '2026-12');
  for (let d = 1; d <= 5; d += 1) decMonth.reservedDays.push({ day: d, study: 'dec-holdout-study', claim: 'dec-holdout-claim' });
  links.ClaimMonths.push({ from: 'dec-holdout-claim', to: decMonth.id });

  // F-04: Add a withdrawn HoldoutClaim leaving an empty MarketMonth (exposedDays: [], reservedDays: []).
  objects.HoldoutClaim.push({
    id: 'jan-withdrawn-claim', revision: 2,
    properties: {
      id: 'jan-withdrawn-claim', title: 'January Withdrawn Holdout', marketId: evidence.market.id,
      statement: 'Withdrawn before scoring', firstDay: '2027-01-01', lastDay: '2027-01-03',
      state: 'withdrawn', claimedAt: '2026-12-06T01:00:00.000Z',
    },
  });
  links.ClaimStudy.push({ from: 'jan-withdrawn-claim', to: 'dec-holdout-study' });
  const janMonth = ensureMonth(evidence.market.id, '2027-01');
  links.ClaimMonths.push({ from: 'jan-withdrawn-claim', to: janMonth.id });

  for (const mm of monthMap.values()) {
    objects.MarketMonth.push({
      id: mm.id, revision: 1,
      properties: {
        id: mm.id, title: mm.title, marketId: mm.marketId, month: mm.month,
        exposedDays: [...mm.exposedDays].sort((a, b) => a - b),
        reservedDays: mm.reservedDays,
      },
    });
    links.MonthMarket.push({ from: mm.id, to: mm.marketId });
  }

  for (const type of V1_OBJECT_TYPES) objects[type].sort((a, b) => a.id.localeCompare(b.id));
  for (const key of Object.keys(links)) links[key].sort((a, b) => a.from.localeCompare(b.from) || a.to.localeCompare(b.to));

  const counts = Object.fromEntries(V1_OBJECT_TYPES.map(t => [t, objects[t].length]));
  const evidenceDigests = Object.fromEntries(objects.Evidence.map(e => [e.id, e.id]));
  const datasetDigests = Object.fromEntries(objects.Dataset.map(d => [d.id, d.id]));
  const core = { format: V1_EXPORT_FORMAT, ontology: 'Monday', objects, links, processLogs: {}, counts, evidenceDigests, datasetDigests };
  return { ...core, exportedAt: '2026-12-07T02:00:00.000Z', manifestDigest: sha256Canonical(core) };
}

test('V1 -> V2 lossless migration maps every V1 type, state, SHA-256 digest, marking, and link without drop', () => {
  const snapshot = buildV1SnapshotFromEvidence();
  assert.equal(verifyV1ExportIntegrity(snapshot).ok, true);

  const plan = planV1ToV2Migration(snapshot);
  assert.match(plan.planDigest, /^[a-f0-9]{64}$/);
  assert.equal(plan.manifestDigest, snapshot.manifestDigest);

  // Every single V1 object across all 10 types is accounted for.
  for (const type of V1_OBJECT_TYPES) {
    assert.equal(plan.accounting[type].length, snapshot.counts[type], `zero dropped ${type}`);
  }

  // Exact Study state mapping for all 4 V1 states and multi-market V2 preservation.
  const studyState = id => plan.ops.find(op => op.objectType === 'Study' && op.objectId === id).properties.state;
  assert.equal(studyState('dec-holdout-study'), 'Planning');
  assert.equal(studyState('jan-running-study'), 'Executing');
  assert.equal(studyState('oi-vol-sequence'), 'Concluded');
  assert.equal(studyState('r28-item212-nonsealed-factor-factory'), 'Concluded');
  assert.equal(studyState('oi-fast-trend'), 'Stopped');

  // Multi-market V1 -> V2 mapping preserves bybit-linear Dataset, DatasetVersion link, warmup/context/inner_dev exposures, and market isolation.
  const bybitDataset = plan.ops.find(op => op.objectType === 'Dataset' && op.objectId === 'v1:market:bybit-linear');
  assert.ok(bybitDataset, 'bybit-linear market mapped to V2 Dataset');
  const bybitDsVersion = plan.ops.find(op => op.objectType === 'DatasetVersion' && op.objectId === 'ab8290ad87b251ad3ad3adec840b4511794772938a7376db4c6be8fa9efb3ba1');
  assert.ok(bybitDsVersion, 'bybit-linear DatasetVersion preserved');
  assert.equal(bybitDsVersion.properties.datasetRef, 'v1:market:bybit-linear');

  const bybitWarmupExp = plan.ops.find(op => op.objectType === 'DataExposureRecord' && op.objectId === 'r28-item212-warmup');
  assert.ok(bybitWarmupExp, 'r28-item212-warmup migrated as DataExposureRecord');
  assert.equal(bybitWarmupExp.properties.rangeFrom, '2026-06-01T00:00:00.000Z');
  assert.equal(bybitWarmupExp.properties.rangeTo, '2026-06-07T23:59:59.999Z');

  const bybitJul31Context = plan.ops.find(op => op.objectType === 'DataExposureRecord' && op.objectId === 'r28-item212-inner-dev-context');
  assert.ok(bybitJul31Context, 'r28-item212-inner-dev-context migrated as DataExposureRecord');
  assert.equal(bybitJul31Context.properties.rangeFrom, '2026-07-31T00:00:00.000Z');
  assert.equal(bybitJul31Context.properties.rangeTo, '2026-07-31T23:59:59.999Z');

  const bybitJunExposure = plan.ops.find(op => op.objectType === 'DataExposureRecord' && op.objectId === 'v1:month-exposure:bybit-linear:2026-06');
  assert.ok(bybitJunExposure, 'bybit-linear June MarketMonth migrated as DataExposureRecord');
  assert.equal(bybitJunExposure.properties.rangeFrom, '2026-06-01T00:00:00.000Z');
  assert.deepEqual(JSON.parse(bybitJunExposure.properties.purpose).exposedDays.slice(0, 7), [1, 2, 3, 4, 5, 6, 7]);

  const bybitJulExposure = plan.ops.find(op => op.objectType === 'DataExposureRecord' && op.objectId === 'v1:month-exposure:bybit-linear:2026-07');
  assert.ok(bybitJulExposure, 'bybit-linear July MarketMonth migrated as DataExposureRecord');
  assert.equal(JSON.parse(bybitJulExposure.properties.purpose).exposedDays.length, 31);
  assert.ok(JSON.parse(bybitJulExposure.properties.purpose).exposedDays.includes(31));

  const bybitAugExposure = plan.ops.find(op => op.objectType === 'DataExposureRecord' && op.objectId === 'v1:month-exposure:bybit-linear:2026-08');
  assert.ok(bybitAugExposure, 'bybit-linear August MarketMonth migrated as DataExposureRecord');
  assert.equal(bybitAugExposure.properties.datasetVersionRef, 'ab8290ad87b251ad3ad3adec840b4511794772938a7376db4c6be8fa9efb3ba1');
  assert.equal(JSON.parse(bybitAugExposure.properties.purpose).exposedDays.includes(31), false);

  assert.equal(plan.ops.some(op => op.objectType === 'DataExposureRecord' && op.objectId === 'v1:month-exposure:binance-usdm:2026-06'), false);
  assert.equal(plan.ops.some(op => op.objectType === 'DataExposureRecord' && op.objectId === 'v1:month-exposure:bybit-linear:2026-11'), false);

  // Exact SHA-256 Evidence and DatasetVersion fidelity.
  for (const ev of snapshot.objects.Evidence) {
    const v2Ev = plan.ops.find(op => op.objectType === 'Evidence' && op.objectId === ev.id);
    assert.ok(v2Ev, `Evidence ${ev.id} preserved`);
    assert.equal(v2Ev.properties.digest, ev.id);
  }
  for (const ds of snapshot.objects.Dataset) {
    const v2Ds = plan.ops.find(op => op.objectType === 'DatasetVersion' && op.objectId === ds.id);
    assert.ok(v2Ds, `DatasetVersion ${ds.id} preserved`);
    assert.equal(v2Ds.properties.hash, ds.id);
  }

  // Exact Finding verdict mapping (contradicts -> refutes) and marking preservation.
  const novMaker = plan.ops.find(op => op.objectType === 'Finding' && op.objectId === 'oi-fast-trend-maker-nov');
  assert.equal(novMaker.properties.verdict, 'refutes');
  assert.deepEqual(novMaker.properties.markings, ['FOLD_VALIDATION']);
  const novTransformer = plan.ops.find(op => op.objectType === 'Finding' && op.objectId === 'oi-vol-sequence-nov-transformer');
  assert.equal(novTransformer.properties.verdict, 'refutes');
  assert.deepEqual(novTransformer.properties.markings, ['SEALED_HOLDOUT']);
  const octB19 = plan.ops.find(op => op.objectType === 'Finding' && op.objectId === 'oi-fast-trend-b19-oct');
  assert.equal(octB19.properties.verdict, 'supports');
  assert.deepEqual(octB19.properties.markings, []);

  // BacktestReport carries union of its Study's markings so zero sealed outcome leaks.
  const volReport = plan.ops.find(op => op.objectType === 'BacktestReport' && op.objectId === 'v1:report:oi-vol-sequence');
  assert.deepEqual(volReport.properties.markings, ['FOLD_VALIDATION', 'SEALED_HOLDOUT']);
  assert.ok(volReport.properties.costSummary.includes('taker-20bps'));

  // Unreferenced CostModel is still preserved losslessly.
  const unassignedReport = plan.ops.find(op => op.objectType === 'BacktestReport' && op.objectId === 'v1:report:unassigned-cost-models');
  assert.ok(unassignedReport.properties.costSummary.includes('vip-5bps'));

  // HoldoutClaims and MarketMonth reservedDays become frozen holdout ValidationSplits.
  const disputedSplit = plan.ops.find(op => op.objectType === 'ValidationSplit' && op.objectId === 'oi-vol-sequence-nov-untouched');
  assert.equal(disputedSplit.properties.role, 'holdout');
  assert.equal(disputedSplit.properties.frozen, true);
  assert.ok(disputedSplit.properties.rule.includes('"v1State":"disputed"'));
  assert.ok(plan.ops.some(op => op.objectType === 'ValidationSplit' && op.objectId === 'v1:month-holdout:binance-usdm:2026-12'));

  // F-04: Empty MarketMonth (after ClaimUntouchedHoldout -> WithdrawHoldoutClaim) migrates losslessly as a ValidationSplit.
  const emptyMonthSplit = plan.ops.find(op => op.objectType === 'ValidationSplit' && op.objectId === 'v1:month-holdout:binance-usdm:2027-01');
  assert.ok(emptyMonthSplit, 'empty MarketMonth migrated losslessly');
  assert.equal(emptyMonthSplit.properties.role, 'holdout');
  assert.equal(emptyMonthSplit.properties.frozen, true);
  assert.equal(emptyMonthSplit.properties.rangeFrom, '2027-01-01T00:00:00.000Z');
  assert.equal(emptyMonthSplit.properties.rangeTo, '2027-01-31T23:59:59.999Z');
  const emptyRule = JSON.parse(emptyMonthSplit.properties.rule);
  assert.deepEqual(emptyRule.exposedDays, []);
  assert.deepEqual(emptyRule.reservedDays, []);
  assert.deepEqual(emptyRule.linkedClaims, ['jan-withdrawn-claim']);

  // Determinism: planning the same snapshot twice yields the exact same planDigest.
  assert.equal(planV1ToV2Migration(snapshot).planDigest, plan.planDigest);
});

test('verifyV1ExportIntegrity rejects tampered snapshots, bad counts, wrong format, and invalid inputs', () => {
  const snapshot = buildV1SnapshotFromEvidence();
  assert.throws(() => verifyV1ExportIntegrity(null), /non-null object/);
  assert.throws(() => verifyV1ExportIntegrity({ ...snapshot, format: 'bad' }), /Unsupported V1 export format/);
  assert.throws(() => verifyV1ExportIntegrity({ ...snapshot, ontology: 'MondayV2' }), /Expected V1 ontology/);

  const tampered = structuredClone(snapshot);
  tampered.objects.Study[0].properties.title = 'Tampered title';
  assert.throws(() => verifyV1ExportIntegrity(tampered), /manifestDigest mismatch/);

  const badCount = structuredClone(snapshot);
  badCount.counts.Study = 999;
  assert.throws(() => verifyV1ExportIntegrity(badCount), /count mismatch/);
});

test('MigrateV1LedgerObject, dry-run diff and applyV1Migration are idempotent and abort on property conflicts', async () => {
  const snapshot = buildV1SnapshotFromEvidence();
  const plan = planV1ToV2Migration(snapshot);
  const { handlers } = register();
  const migrateHandler = handlers.get('MigrateV1LedgerObject');

  // Reject unsupported target types (e.g. Order, RiskLimit, StrategyDeployment).
  await assert.rejects(() => migrateHandler({ objectType: 'Order', objectId: 'ord-1', properties: {} }, {}), /Unsupported V1 migration target type/);
  await assert.rejects(() => migrateHandler({ objectType: 'RiskLimit', objectId: 'rl-1', properties: {} }, {}), /Unsupported V1 migration target type/);

  // In-memory mock Foundry graph to exercise full apply, dry-run diff, idempotent rerun, and conflict detection.
  const store = new Map();
  const edges = [];
  const createCount = { n: 0 };
  const linkCount = { n: 0 };
  const graph = {
    async read(ref) {
      const hit = store.get(`${ref.type}\0${ref.id}`);
      if (!hit) throw new Error('Not found');
      return hit;
    },
    async create(ref, properties) {
      createCount.n += 1;
      store.set(`${ref.type}\0${ref.id}`, { ref, revision: 1, properties: structuredClone(properties) });
    },
    async follow(ref, nav) {
      return edges.filter(e => e.from.type === ref.type && e.from.id === ref.id && e.nav === nav).map(e => ({ ref: e.to }));
    },
    async link(edge) {
      linkCount.n += 1;
      const navMap = {
        StudyUsesDataset: 'datasetVersions', HypothesisStudy: 'study', EvidenceStudy: 'study',
        ValidationSplitReferences: 'datasetVersion', DataExposureRecordStudy: 'study',
        DataExposureRecordDatasetVersion: 'datasetVersion', DataExposureRecordSplit: 'split',
        BacktestReportDatasetVersion: 'datasetVersion', FindingStudy: 'study',
        FindingHypothesis: 'hypothesis', FindingEvidences: 'evidences',
      };
      edges.push({ ...edge, nav: navMap[edge.type] });
    },
  };
  const v2Client = {
    async query({ type }) {
      const items = [...store.values()].filter(v => v.ref.type === type);
      return { items };
    },
    async linked(ref, nav, targetType) {
      return edges.filter(e => e.from.type === ref.type && e.from.id === ref.id && e.nav === nav && e.to.type === targetType).map(e => ({ ref: e.to }));
    },
    async apply(action, input) {
      assert.equal(action, 'MigrateV1LedgerObject');
      let write;
      await migrateHandler(input, { edit(res, fn) { write = fn; return res; } });
      await write(graph);
    },
  };

  // 1. Dry-run reports all objects and links to create and writes nothing.
  const dry = await applyV1Migration(v2Client, plan, { dryRun: true });
  assert.equal(dry.mode, 'dry-run');
  assert.equal(dry.toCreateCount, plan.totalObjects);
  assert.equal(dry.linksToCreateCount, plan.totalLinks);
  assert.equal(store.size, 0);

  // 2. First apply creates every object and link once.
  const first = await applyV1Migration(v2Client, plan);
  assert.equal(first.created, plan.totalObjects);
  assert.equal(first.linksAdded, plan.totalLinks);
  assert.equal(createCount.n, plan.totalObjects);
  assert.equal(linkCount.n, plan.totalLinks);

  // 3. Second apply is 100% idempotent: zero new creates, zero new links!
  const secondDiff = await diffMigrationPlan(v2Client, plan);
  assert.equal(secondDiff.toCreateCount, 0);
  assert.equal(secondDiff.alreadyPresentCount, plan.totalObjects);
  assert.equal(secondDiff.linksToCreateCount, 0);
  assert.equal(secondDiff.linksAlreadyPresentCount, plan.totalLinks);
  const second = await applyV1Migration(v2Client, plan);
  assert.equal(second.created, 0);
  assert.equal(second.linksAdded, 0);
  assert.equal(createCount.n, plan.totalObjects, 'handler performs zero duplicate creates');
  assert.equal(linkCount.n, plan.totalLinks, 'handler performs zero duplicate links');

  // 4. F-06b: verifyV1ToV2Migration scopes to migrated plan IDs (coexisting domain objects pass) and checks BacktestReport markings!
  store.set('Dataset\0synced:extra-ds', { ref: { type: 'Dataset', id: 'synced:extra-ds' }, revision: 1, properties: { datasetId: 'synced:extra-ds', title: 'Synced Domain Dataset' } });
  store.set('Finding\0synced:extra-finding', { ref: { type: 'Finding', id: 'synced:extra-finding' }, revision: 1, properties: { findingId: 'synced:extra-finding', title: 'Synced Finding', markings: [] } });
  store.set('BacktestReport\0synced:extra-report', { ref: { type: 'BacktestReport', id: 'synced:extra-report' }, revision: 1, properties: { reportId: 'synced:extra-report', title: 'Synced Report', markings: [] } });
  const studyLogs = plan.ops.filter(op => op.objectType === 'Study').map((op, i) => ({
    ref: { type: 'StudyStateLog', id: String(i + 1) },
    properties: { processId: op.objectId, sequence: String(i + 1), newState: op.properties.state },
  }));
  const makeRoleClient = (hasMarkings) => ({
    async query({ type }) {
      if (type === 'StudyStateLog') return { items: studyLogs };
      const items = [...store.values()].filter(v => v.ref.type === type && (hasMarkings || (v.properties.markings ?? []).length === 0));
      return { items };
    },
    async linked(ref, nav, targetType) {
      return edges.filter(e => e.from.type === ref.type && e.from.id === ref.id && e.nav === nav && e.to.type === targetType).map(e => ({ ref: e.to }));
    },
  });
  const okVerify = await verifyV1ToV2Migration(makeRoleClient(true), snapshot, plan, {
    researchClient: makeRoleClient(false),
    evaluatorClient: makeRoleClient(true),
  });
  assert.equal(okVerify.ok, true, `Expected clean verify with coexisting synced objects, got: ${okVerify.issues.join('; ')}`);
  assert.equal(okVerify.markingIsolationVerified, true);

  // If research-agent leaks a marked BacktestReport, verifyV1ToV2Migration MUST catch it!
  const leakyResearchClient = {
    async query({ type }) {
      const items = [...store.values()].filter(v => v.ref.type === type && (type === 'BacktestReport' || (v.properties.markings ?? []).length === 0));
      return { items };
    },
  };
  const leakedVerify = await verifyV1ToV2Migration(makeRoleClient(true), snapshot, plan, {
    researchClient: leakyResearchClient,
    evaluatorClient: makeRoleClient(true),
  });
  assert.equal(leakedVerify.ok, false);
  assert.equal(leakedVerify.markingIsolationVerified, false);
  assert.ok(leakedVerify.issues.some(i => /BacktestReport marking leak/.test(i)));

  // 5. Property conflict on an existing object aborts cleanly before writing.
  store.get('Study\0oi-fast-trend').properties.title = 'Mutated in V2';
  await assert.rejects(() => applyV1Migration(v2Client, plan), /Migration aborted: 1 conflicting object/);
});

test('migrate-v1 CLI argument parser handles commands and flags cleanly', () => {
  const exp = parseMigrateArgs(['export', '--v1-project', 'monday-foundry-v1-test', '--v1-port', '3394', '--backup', '--out', '/tmp/v1.json']);
  assert.equal(exp.command, 'export');
  assert.equal(exp.v1Project, 'monday-foundry-v1-test');
  assert.equal(exp.v1Port, 3394);
  assert.equal(exp.backup, true);
  assert.equal(exp.outPath, '/tmp/v1.json');

  const ver = parseMigrateArgs(['verify', '--in', '/tmp/v1.json', '--v2-project', 'monday-foundry-v2-test', '--v2-port', '3393', '--check-isolation']);
  assert.equal(ver.command, 'verify');
  assert.equal(ver.checkIsolation, true);

  const rb = parseMigrateArgs(['rollback', '--v1-project', 'rehearsal', '--backup-file', '/tmp/a.dump', '--expected-export', '/tmp/exp.json']);
  assert.equal(rb.command, 'rollback');
  assert.equal(rb.backupFile, '/tmp/a.dump');
  assert.equal(rb.expectedExport, '/tmp/exp.json');
});
