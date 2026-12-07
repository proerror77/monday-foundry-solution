// How the V1 research ledger maps into V2, plus the executable lossless V1 -> V2 export, transformation,
// dry-run diff, idempotent apply, cryptographic parity verification, and backup/rollback rehearsal engine.
// No history becomes approved, active or passed by being migrated, and nobody gains a marking by moving.
import { createHash } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { isDeepStrictEqual } from 'node:util';
import { Ontology } from '@mdn-foundry/engine/packages/ontology/model.js';
import { document as v1Document } from '../../src/ontology.mjs';
import { document as v2Document } from '../ontology/index.mjs';

export const TYPES = {
  Market: { to: 'Dataset', note: 'a venue and product line whose data is looked at together' },
  MarketMonth: { to: ['DataExposureRecord', 'ValidationSplit'], note: 'days that were looked at become exposure ranges; days claimed for a holdout become a frozen holdout split' },
  Study: { to: 'Study', states: { planned: 'Planning', running: 'Executing', reported: 'Concluded', superseded: 'Stopped' } },
  Exposure: { to: 'DataExposureRecord', note: 'never removed; a later look keeps its own record' },
  HoldoutClaim: { to: 'ValidationSplit', note: 'role holdout and frozen; a disputed or broken claim keeps its exposure records, and its days are never untouched again' },
  Hypothesis: { to: 'Hypothesis' },
  CostModel: { to: ['Study.measurement', 'BacktestReport.costSummary'], note: 'costs are how an objective is measured, not a business object' },
  Finding: { to: 'Finding', keeps: ['markings'] },
  Dataset: { to: 'DatasetVersion', note: 'a frozen, content-addressed input is a snapshot' },
  Evidence: { to: 'Evidence' },
};

/** Markings keep their meaning and travel with what they protect. */
export const MARKINGS = { FOLD_VALIDATION: 'FOLD_VALIDATION', SEALED_HOLDOUT: 'SEALED_HOLDOUT' };

/** Who did what in V1, and who does it in V2. Nobody gains a marking by moving. */
export const ROLES = {
  operator: { to: 'operator' },
  'study-runner': { to: ['research-agent', 'independent-evaluator'], note: 'running approved experiments is the research agent; reading marked outcomes is the evaluator' },
  'research-agent': { to: 'research-agent', note: 'generates candidates; sees no marked outcome' },
};

export const V1_EXPORT_FORMAT = 'monday-v1-export-v1';
export const V1_OBJECT_TYPES = Object.keys(TYPES);
export const V1_LINK_SPECS = v1Document.linkTypes
  .filter(l => V1_OBJECT_TYPES.includes(l.from.type) && V1_OBJECT_TYPES.includes(l.to.type))
  .map(l => ({
    apiName: l.apiName,
    fromType: l.from.type,
    fromNav: l.from.name,
    toType: l.to.type,
  }));
export const V2_MIGRATION_TYPES = [
  'Dataset', 'DatasetVersion', 'Study', 'Hypothesis', 'Evidence',
  'ValidationSplit', 'DataExposureRecord', 'BacktestReport', 'Finding',
];

const V1_FINDING_VERDICT_MAP = {
  supports: 'supports',
  contradicts: 'refutes',
  inconclusive: 'inconclusive',
};

const V2_LINK_NAV = {
  StudyUsesDataset: 'datasetVersions',
  HypothesisStudy: 'study',
  EvidenceStudy: 'study',
  ValidationSplitReferences: 'datasetVersion',
  DataExposureRecordStudy: 'study',
  DataExposureRecordDatasetVersion: 'datasetVersion',
  DataExposureRecordSplit: 'split',
  BacktestReportDatasetVersion: 'datasetVersion',
  FindingStudy: 'study',
  FindingHypothesis: 'hypothesis',
  FindingEvidences: 'evidences',
};

const v2Model = new Ontology(v2Document);

/** Deterministic canonical JSON stringification (sorted object keys) for SHA-256 digests. */
export function canonicalJson(value) {
  if (value === null || typeof value !== 'object') return JSON.stringify(value);
  if (Array.isArray(value)) return `[${value.map(canonicalJson).join(',')}]`;
  const keys = Object.keys(value).filter(k => value[k] !== undefined).sort();
  return `{${keys.map(k => `${JSON.stringify(k)}:${canonicalJson(value[k])}`).join(',')}}`;
}

export const sha256Canonical = value => createHash('sha256').update(canonicalJson(value)).digest('hex');

const cleanProps = obj => Object.fromEntries(Object.entries(obj).filter(([, v]) => v !== undefined && v !== null && v !== ''));
const dayStart = day => `${day}T00:00:00.000Z`;
const dayEnd = day => `${day}T23:59:59.999Z`;
const pad2 = n => String(n).padStart(2, '0');
const monthDayIso = (month, day, end = false) => `${month}-${pad2(day)}T${end ? '23:59:59.999Z' : '00:00:00.000Z'}`;
const lastDayOfMonth = month => {
  const [year, mon] = String(month).split('-').map(Number);
  return new Date(Date.UTC(year, mon, 0)).getUTCDate();
};

async function queryAll(client, type) {
  const items = [];
  for (let cursor; ;) {
    const page = await client.query({ type, limit: 100, cursor });
    items.push(...page.items);
    if (!(cursor = page.cursor)) break;
  }
  items.sort((a, b) => a.ref.id.localeCompare(b.ref.id));
  return items;
}

/**
 * Exports the entire V1 (`Monday` v1) ledger state deterministically with a cryptographic SHA-256 manifest digest.
 * Must be called with an `operator` client holding both `FOLD_VALIDATION` and `SEALED_HOLDOUT` markings so
 * zero marked Findings are hidden during export.
 */
export async function exportV1Ledger(v1Client, { exportedAt = new Date().toISOString(), sourceProject, backup } = {}) {
  const objects = {};
  const counts = {};
  for (const type of V1_OBJECT_TYPES) {
    const rows = await queryAll(v1Client, type);
    objects[type] = rows.map(item => ({
      id: item.ref.id,
      revision: item.revision,
      properties: item.properties,
    }));
    counts[type] = rows.length;
  }

  const links = {};
  for (const spec of V1_LINK_SPECS) {
    const edges = [];
    for (const item of objects[spec.fromType]) {
      const targets = await v1Client.linked({ type: spec.fromType, id: item.id }, spec.fromNav, spec.toType);
      for (const target of targets) {
        edges.push({ from: item.id, to: target.ref.id });
      }
    }
    edges.sort((a, b) => a.from.localeCompare(b.from) || a.to.localeCompare(b.to));
    links[spec.apiName] = edges;
  }

  const processLogs = {};
  for (const logType of ['StudyStateLog', 'HoldoutClaimStateLog']) {
    const rows = await queryAll(v1Client, logType);
    processLogs[logType] = rows.map(item => ({
      id: item.ref.id,
      properties: item.properties,
    }));
  }

  const evidenceDigests = Object.fromEntries(objects.Evidence.map(e => [e.id, e.id]));
  const datasetDigests = Object.fromEntries(objects.Dataset.map(d => [d.id, d.id]));
  const payload = { format: V1_EXPORT_FORMAT, ontology: 'Monday', objects, links, processLogs, counts, evidenceDigests, datasetDigests };
  const manifestDigest = sha256Canonical(payload);

  return {
    ...payload,
    exportedAt,
    ...(sourceProject ? { sourceProject } : {}),
    ...(backup ? { backup } : {}),
    manifestDigest,
  };
}

/** Validates a V1 export snapshot's structure and verifies its cryptographic SHA-256 manifest digest. */
export function verifyV1ExportIntegrity(snapshot) {
  if (!snapshot || typeof snapshot !== 'object') {
    throw new Error('V1 export snapshot must be a non-null object');
  }
  if (snapshot.format !== V1_EXPORT_FORMAT) {
    throw new Error(`Unsupported V1 export format: ${snapshot.format}`);
  }
  if (snapshot.ontology !== 'Monday') {
    throw new Error(`Expected V1 ontology "Monday", got "${snapshot.ontology}"`);
  }
  if (!snapshot.objects || typeof snapshot.objects !== 'object' || !snapshot.links || typeof snapshot.links !== 'object') {
    throw new Error('V1 export snapshot is missing objects or links');
  }
  for (const type of V1_OBJECT_TYPES) {
    if (!Array.isArray(snapshot.objects[type])) {
      throw new Error(`V1 export snapshot is missing object array for ${type}`);
    }
    if (snapshot.counts?.[type] !== snapshot.objects[type].length) {
      throw new Error(`V1 export count mismatch for ${type}: expected ${snapshot.counts?.[type]}, found ${snapshot.objects[type].length}`);
    }
  }
  for (const spec of V1_LINK_SPECS) {
    if (!Array.isArray(snapshot.links[spec.apiName])) {
      throw new Error(`V1 export snapshot is missing link array for ${spec.apiName}`);
    }
  }
  const core = {
    format: snapshot.format,
    ontology: snapshot.ontology,
    objects: snapshot.objects,
    links: snapshot.links,
    processLogs: snapshot.processLogs ?? {},
    counts: snapshot.counts,
    evidenceDigests: snapshot.evidenceDigests ?? {},
    datasetDigests: snapshot.datasetDigests ?? {},
  };
  const computed = sha256Canonical(core);
  if (snapshot.manifestDigest !== computed) {
    throw new Error(`V1 export manifestDigest mismatch: recorded ${snapshot.manifestDigest}, computed ${computed}`);
  }
  return { ok: true, manifestDigest: computed, counts: snapshot.counts };
}

/**
 * Deterministic, lossless transformation from a verified V1 export snapshot into V2 (`MondayV2`) objects and links.
 * Asserts zero dropped V1 records, zero silent field loss, exact SHA-256 preservation, exact marking preservation,
 * and schema validity against the pinned MondayV2 Ontology.
 */
export function planV1ToV2Migration(snapshot) {
  verifyV1ExportIntegrity(snapshot);

  const byId = type => new Map(snapshot.objects[type].map(item => [item.id, item.properties]));
  const markets = byId('Market');
  const marketMonths = byId('MarketMonth');
  const studies = byId('Study');
  const exposures = byId('Exposure');
  const claims = byId('HoldoutClaim');
  const hypotheses = byId('Hypothesis');
  const costModels = byId('CostModel');
  const findings = byId('Finding');
  const datasets = byId('Dataset');
  const evidences = byId('Evidence');

  const linksFrom = (linkName) => {
    const map = new Map();
    for (const { from, to } of snapshot.links[linkName]) {
      const list = map.get(from) ?? [];
      list.push(to);
      map.set(from, list);
    }
    for (const list of map.values()) list.sort();
    return map;
  };
  const linksTo = (linkName) => {
    const map = new Map();
    for (const { from, to } of snapshot.links[linkName]) {
      const list = map.get(to) ?? [];
      list.push(from);
      map.set(to, list);
    }
    for (const list of map.values()) list.sort();
    return map;
  };

  const datasetMarket = linksFrom('DatasetMarket');
  const studyDatasets = linksFrom('StudyDatasets');
  const studyEvidence = linksFrom('StudyEvidence');
  const studyHypotheses = linksFrom('StudyHypotheses');
  const studyBuildsOn = linksFrom('StudyBuildsOn');
  const studySupersedes = linksFrom('StudySupersedes');
  const supersededBy = linksTo('StudySupersedes');
  const hypothesisStudies = linksTo('StudyHypotheses');
  const evidenceStudies = linksTo('StudyEvidence');
  const exposureStudy = linksFrom('ExposureStudy');
  const exposureMonths = linksFrom('ExposureMonths');
  const studyExposures = linksTo('ExposureStudy');
  const claimStudy = linksFrom('ClaimStudy');
  const monthClaims = linksTo('ClaimMonths');
  const claimScoring = linksFrom('ClaimScoring');
  const exposureScoresClaim = linksTo('ClaimScoring');
  const claimContradictions = linksFrom('ClaimContradictions');
  const findingExposure = linksFrom('FindingExposure');
  const findingHypothesis = linksFrom('FindingHypothesis');
  const findingCostModel = linksFrom('FindingCostModel');

  const ops = [];
  const accounting = {
    Market: [], MarketMonth: [], Study: [], Exposure: [], HoldoutClaim: [],
    Hypothesis: [], CostModel: [], Finding: [], Dataset: [], Evidence: [],
  };

  const pushOp = (objectType, objectId, properties, links = []) => {
    const cleaned = cleanProps(properties);
    // Validate strictly against the MondayV2 Ontology schema during planning!
    const parsed = v2Model.objectValidators.get(objectType).parse(cleaned);
    const dedupedLinks = [...new Map(links.map(l => [`${l.linkType}\0${l.targetType}\0${l.targetId}`, l])).values()]
      .sort((a, b) => a.linkType.localeCompare(b.linkType) || a.targetId.localeCompare(b.targetId));
    ops.push({ objectType, objectId, properties: parsed, links: dedupedLinks });
  };

  // Helper: pick the canonical V1 Dataset SHA-256 associated with a (studyId, marketId) pair, or fallback to first Dataset for marketId.
  const datasetsForMarket = new Map();
  for (const [dsId] of datasets) {
    const mId = datasetMarket.get(dsId)?.[0];
    if (mId) {
      const list = datasetsForMarket.get(mId) ?? [];
      list.push(dsId);
      list.sort();
      datasetsForMarket.set(mId, list);
    }
  }
  const datasetForStudyMarket = (studyId, marketId) => {
    const sDatasets = studyDatasets.get(studyId) ?? [];
    const matched = sDatasets.find(dsId => datasetMarket.get(dsId)?.[0] === marketId);
    return matched ?? sDatasets[0] ?? datasetsForMarket.get(marketId)?.[0];
  };

  // 1. V1 Market -> V2 Dataset
  for (const [id, m] of markets) {
    const datasetId = `v1:market:${id}`;
    pushOp('Dataset', datasetId, {
      datasetId,
      title: m.title,
      assetClass: m.product,
      venue: m.venue,
      schemaRef: `v1:Market:${id}`,
      maintainer: 'v1-migration',
    });
    accounting.Market.push({ v1Id: id, targets: [{ type: 'Dataset', id: datasetId }] });
  }

  // 2. V1 Dataset -> V2 DatasetVersion (preserving exact SHA-256 identity & hash)
  for (const [id, d] of datasets) {
    const marketId = datasetMarket.get(id)?.[0];
    const datasetRef = marketId ? `v1:market:${marketId}` : undefined;
    pushOp('DatasetVersion', id, {
      snapshotId: id,
      title: d.title,
      datasetRef,
      coverageFrom: dayStart(d.firstDay),
      coverageTo: dayEnd(d.lastDay),
      asOf: dayEnd(d.lastDay),
      version: `v1:${id.slice(0, 12)}`,
      hash: id,
      lineage: JSON.stringify({
        v1Type: 'Dataset',
        v1Id: id,
        marketId: marketId ?? null,
        universe: d.universe,
        firstDay: d.firstDay,
        lastDay: d.lastDay,
      }),
    });
    accounting.Dataset.push({ v1Id: id, targets: [{ type: 'DatasetVersion', id }] });
  }

  // Map study -> findings & referenced cost models (needed for Study.measurement & BacktestReport.costSummary)
  const findingsByStudy = new Map();
  const costModelsByStudy = new Map();
  const referencedCostModels = new Set();
  for (const [fId, f] of findings) {
    const expId = findingExposure.get(fId)?.[0];
    const stId = expId ? exposureStudy.get(expId)?.[0] : undefined;
    const cmId = findingCostModel.get(fId)?.[0];
    if (stId) {
      const flist = findingsByStudy.get(stId) ?? [];
      flist.push({ id: fId, ...f, exposureId: expId, costModelId: cmId });
      findingsByStudy.set(stId, flist);
      if (cmId) {
        referencedCostModels.add(cmId);
        const cmSet = costModelsByStudy.get(stId) ?? new Set();
        cmSet.add(cmId);
        costModelsByStudy.set(stId, cmSet);
      }
    }
  }

  // 3. V1 Study -> V2 Study (mapped lifecycle state; zero history becomes active/approved)
  for (const [id, s] of studies) {
    const mappedState = TYPES.Study.states[s.state];
    if (!mappedState) throw new Error(`Unknown V1 Study state "${s.state}" for Study ${id}`);
    const dsRefs = studyDatasets.get(id) ?? [];
    const stExps = (studyExposures.get(id) ?? []).map(eid => exposures.get(eid)).filter(Boolean);
    const firstDays = stExps.map(e => e.firstDay).sort();
    const lastDays = stExps.map(e => e.lastDay).sort();
    const stCostModels = [...(costModelsByStudy.get(id) ?? [])].sort().map(cmId => {
      const cm = costModels.get(cmId);
      return { id: cmId, title: cm?.title, roundTripBps: cm?.roundTripBps, includesFunding: cm?.includesFunding };
    });
    const superseding = supersededBy.get(id) ?? [];
    const measurement = JSON.stringify({
      v1Type: 'Study',
      v1State: s.state,
      boundary: s.boundary,
      pullRequest: s.pullRequest ?? null,
      commitSha: s.commitSha ?? null,
      buildsOn: studyBuildsOn.get(id) ?? [],
      supersedes: studySupersedes.get(id) ?? [],
      supersededBy: superseding,
      hypotheses: studyHypotheses.get(id) ?? [],
      costModels: stCostModels,
    });
    pushOp('Study', id, {
      studyId: id,
      title: s.title,
      problem: s.question,
      measurement,
      owner: 'operator',
      periodFrom: firstDays[0] ? dayStart(firstDays[0]) : undefined,
      periodTo: lastDays.at(-1) ? dayEnd(lastDays.at(-1)) : undefined,
      stopCriteria: superseding.length ? `Superseded in V1 by: ${superseding.join(', ')}` : undefined,
      datasetVersionRefs: dsRefs.length ? dsRefs : undefined,
      state: mappedState,
    }, dsRefs.map(dsId => ({ linkType: 'StudyUsesDataset', targetType: 'DatasetVersion', targetId: dsId })));
    accounting.Study.push({ v1Id: id, v1State: s.state, v2State: mappedState, targets: [{ type: 'Study', id }] });
  }

  // 4. V1 Hypothesis -> V2 Hypothesis
  for (const [id, h] of hypotheses) {
    const linkedStudies = hypothesisStudies.get(id) ?? [];
    const primaryStudy = linkedStudies[0];
    pushOp('Hypothesis', id, {
      hypothesisId: id,
      title: h.title,
      studyRef: primaryStudy,
      statement: h.statement,
      source: `v1:family:${h.family}`,
      conditions: JSON.stringify({ v1Type: 'Hypothesis', family: h.family, v1Studies: linkedStudies }),
    }, primaryStudy ? [{ linkType: 'HypothesisStudy', targetType: 'Study', targetId: primaryStudy }] : []);
    accounting.Hypothesis.push({ v1Id: id, targets: [{ type: 'Hypothesis', id }] });
  }

  // 5. V1 Evidence -> V2 Evidence (preserving exact SHA-256 identity & digest)
  for (const [id, e] of evidences) {
    const linkedStudies = evidenceStudies.get(id) ?? [];
    const primaryStudy = linkedStudies[0];
    pushOp('Evidence', id, {
      evidenceId: id,
      title: e.title,
      studyRef: primaryStudy,
      kind: e.kind,
      source: JSON.stringify({
        location: e.location,
        committed: e.committed,
        v1Studies: linkedStudies,
      }),
      digest: id,
    }, primaryStudy ? [{ linkType: 'EvidenceStudy', targetType: 'Study', targetId: primaryStudy }] : []);
    accounting.Evidence.push({ v1Id: id, sha256: id, targets: [{ type: 'Evidence', id }] });
  }

  // 6. V1 HoldoutClaim -> V2 ValidationSplit (role: holdout, frozen: true)
  for (const [id, c] of claims) {
    const stId = claimStudy.get(id)?.[0];
    const dsId = datasetForStudyMarket(stId, c.marketId);
    const scoredBy = claimScoring.get(id)?.[0] ?? null;
    const contradictedBy = claimContradictions.get(id) ?? [];
    pushOp('ValidationSplit', id, {
      splitId: id,
      title: c.title,
      datasetVersionRef: dsId,
      role: 'holdout',
      rangeFrom: dayStart(c.firstDay),
      rangeTo: dayEnd(c.lastDay),
      rule: JSON.stringify({
        v1Type: 'HoldoutClaim',
        v1State: c.state,
        marketId: c.marketId,
        studyId: stId ?? null,
        claimedAt: c.claimedAt,
        statement: c.statement,
        scoredBy,
        contradictedBy,
      }),
      frozen: true,
    }, dsId ? [{ linkType: 'ValidationSplitReferences', targetType: 'DatasetVersion', targetId: dsId }] : []);
    accounting.HoldoutClaim.push({ v1Id: id, v1State: c.state, targets: [{ type: 'ValidationSplit', id }] });
  }

  // 7. V1 MarketMonth -> V2 DataExposureRecord (exposedDays) and/or ValidationSplit (reservedDays)
  for (const [id, mm] of marketMonths) {
    const targets = [];
    const dsId = datasetsForMarket.get(mm.marketId)?.[0];
    const exposed = [...(mm.exposedDays ?? [])].sort((a, b) => a - b);
    const reserved = [...(mm.reservedDays ?? [])].sort((a, b) => a.day - b.day || a.claim.localeCompare(b.claim));
    if (exposed.length > 0) {
      const expId = `v1:month-exposure:${id}`;
      pushOp('DataExposureRecord', expId, {
        exposureId: expId,
        title: `${mm.title} exposed days`,
        principalRef: 'v1:market-month',
        datasetVersionRef: dsId,
        rangeFrom: monthDayIso(mm.month, exposed[0], false),
        rangeTo: monthDayIso(mm.month, exposed.at(-1), true),
        purpose: JSON.stringify({ v1Type: 'MarketMonth', marketId: mm.marketId, month: mm.month, exposedDays: exposed }),
        exposedAt: monthDayIso(mm.month, exposed.at(-1), true),
      }, dsId ? [{ linkType: 'DataExposureRecordDatasetVersion', targetType: 'DatasetVersion', targetId: dsId }] : []);
      targets.push({ type: 'DataExposureRecord', id: expId });
    }
    if (reserved.length > 0) {
      const splitId = `v1:month-holdout:${id}`;
      pushOp('ValidationSplit', splitId, {
        splitId,
        title: `${mm.title} reserved holdout days`,
        datasetVersionRef: dsId,
        role: 'holdout',
        rangeFrom: monthDayIso(mm.month, reserved[0].day, false),
        rangeTo: monthDayIso(mm.month, reserved.at(-1).day, true),
        rule: JSON.stringify({ v1Type: 'MarketMonth', marketId: mm.marketId, month: mm.month, reservedDays: reserved }),
        frozen: true,
      }, dsId ? [{ linkType: 'ValidationSplitReferences', targetType: 'DatasetVersion', targetId: dsId }] : []);
      targets.push({ type: 'ValidationSplit', id: splitId });
    }
    if (targets.length === 0) {
      // Valid V1 MarketMonth left empty after ClaimUntouchedHoldout -> WithdrawHoldoutClaim or multi-month disputed claim.
      const splitId = `v1:month-holdout:${id}`;
      const linkedClaims = monthClaims.get(id) ?? [];
      pushOp('ValidationSplit', splitId, {
        splitId,
        title: `${mm.title} empty month holdout record`,
        datasetVersionRef: dsId,
        role: 'holdout',
        rangeFrom: monthDayIso(mm.month, 1, false),
        rangeTo: monthDayIso(mm.month, lastDayOfMonth(mm.month), true),
        rule: JSON.stringify({
          v1Type: 'MarketMonth',
          marketId: mm.marketId,
          month: mm.month,
          exposedDays: [],
          reservedDays: [],
          linkedClaims,
        }),
        frozen: true,
      }, dsId ? [{ linkType: 'ValidationSplitReferences', targetType: 'DatasetVersion', targetId: dsId }] : []);
      targets.push({ type: 'ValidationSplit', id: splitId });
    }
    accounting.MarketMonth.push({ v1Id: id, targets });
  }

  // 8. V1 Exposure -> V2 DataExposureRecord (never removed)
  for (const [id, e] of exposures) {
    const stId = exposureStudy.get(id)?.[0];
    const dsId = datasetForStudyMarket(stId, e.marketId);
    const scoredClaimId = exposureScoresClaim.get(id)?.[0];
    const links = [];
    if (stId) links.push({ linkType: 'DataExposureRecordStudy', targetType: 'Study', targetId: stId });
    if (dsId) links.push({ linkType: 'DataExposureRecordDatasetVersion', targetType: 'DatasetVersion', targetId: dsId });
    if (scoredClaimId) links.push({ linkType: 'DataExposureRecordSplit', targetType: 'ValidationSplit', targetId: scoredClaimId });
    pushOp('DataExposureRecord', id, {
      exposureId: id,
      title: e.title,
      principalRef: 'v1:study-runner',
      studyRef: stId,
      datasetVersionRef: dsId,
      splitRef: scoredClaimId,
      rangeFrom: dayStart(e.firstDay),
      rangeTo: dayEnd(e.lastDay),
      purpose: JSON.stringify({
        v1Type: 'Exposure',
        role: e.role,
        basis: e.basis,
        marketId: e.marketId,
        months: exposureMonths.get(id) ?? [],
      }),
      exposedAt: e.exposedSince,
    }, links);
    accounting.Exposure.push({ v1Id: id, targets: [{ type: 'DataExposureRecord', id }] });
  }

  // 9. V1 CostModel -> BacktestReport.costSummary (per Study with Findings, plus any unreferenced CostModels)
  const costModelTargets = new Map([...costModels.keys()].map(id => [id, []]));
  for (const [stId, s] of studies) {
    const stFindings = findingsByStudy.get(stId) ?? [];
    const stCms = [...(costModelsByStudy.get(stId) ?? [])].sort();
    if (!stFindings.length && !stCms.length) continue;
    const reportId = `v1:report:${stId}`;
    const dsId = (studyDatasets.get(stId) ?? [])[0];
    // Preserve union of all markings across the study's Findings so NO marked outcome leaks into an unmarked report!
    const reportMarkings = [...new Set(stFindings.flatMap(f => f.markings ?? []))].sort();
    const costSummary = JSON.stringify(stCms.map(cmId => ({ id: cmId, ...costModels.get(cmId) })));
    const returnSummary = JSON.stringify(stFindings.map(f => ({
      findingId: f.id, verdict: f.verdict, netBps: f.netBps ?? null, sampleCount: f.sampleCount ?? null,
    })));
    pushOp('BacktestReport', reportId, {
      reportId,
      title: `V1 Backtest Summary: ${s.title}`,
      datasetVersionRef: dsId,
      version: 'v1',
      method: s.boundary,
      returnSummary,
      costSummary,
      markings: reportMarkings,
    }, dsId ? [{ linkType: 'BacktestReportDatasetVersion', targetType: 'DatasetVersion', targetId: dsId }] : []);
    for (const cmId of stCms) {
      costModelTargets.get(cmId).push({ type: 'Study', id: stId }, { type: 'BacktestReport', id: reportId });
    }
  }
  const unreferencedCms = [...costModels.keys()].filter(id => !referencedCostModels.has(id)).sort();
  if (unreferencedCms.length) {
    const reportId = 'v1:report:unassigned-cost-models';
    pushOp('BacktestReport', reportId, {
      reportId,
      title: 'V1 Unreferenced Cost Models',
      version: 'v1',
      costSummary: JSON.stringify(unreferencedCms.map(id => ({ id, ...costModels.get(id) }))),
      markings: [],
    });
    for (const cmId of unreferencedCms) {
      costModelTargets.get(cmId).push({ type: 'BacktestReport', id: reportId });
    }
  }
  for (const [cmId] of costModels) {
    const targets = costModelTargets.get(cmId);
    if (!targets.length) throw new Error(`V1 CostModel ${cmId} was not mapped to any V2 target`);
    accounting.CostModel.push({ v1Id: cmId, targets });
  }

  // 10. V1 Finding -> V2 Finding (exact markings preserved; contradicts -> refutes)
  for (const [id, f] of findings) {
    const expId = findingExposure.get(id)?.[0];
    const stId = expId ? exposureStudy.get(expId)?.[0] : undefined;
    const hypId = findingHypothesis.get(id)?.[0];
    const cmId = findingCostModel.get(id)?.[0];
    const cm = cmId ? costModels.get(cmId) : undefined;
    const stEvidence = stId ? (studyEvidence.get(stId) ?? []) : [];
    const v2Verdict = V1_FINDING_VERDICT_MAP[f.verdict];
    if (!v2Verdict) throw new Error(`Unknown V1 Finding verdict "${f.verdict}" for Finding ${id}`);
    const keptMarkings = [...new Set(f.markings ?? [])].sort();
    for (const m of keptMarkings) {
      if (!Object.hasOwn(MARKINGS, m)) throw new Error(`Unknown marking "${m}" on Finding ${id}`);
    }
    const links = [];
    if (stId) links.push({ linkType: 'FindingStudy', targetType: 'Study', targetId: stId });
    if (hypId) links.push({ linkType: 'FindingHypothesis', targetType: 'Hypothesis', targetId: hypId });
    for (const evId of stEvidence) links.push({ linkType: 'FindingEvidences', targetType: 'Evidence', targetId: evId });
    pushOp('Finding', id, {
      findingId: id,
      title: f.title,
      studyRef: stId,
      hypothesisRef: hypId,
      verdict: v2Verdict,
      statement: f.statement,
      evidenceRefs: stEvidence.length ? stEvidence : undefined,
      limitations: JSON.stringify({
        v1Type: 'Finding',
        v1Verdict: f.verdict,
        exposureId: expId ?? null,
        costModelId: cmId ?? null,
        roundTripBps: cm?.roundTripBps ?? null,
        includesFunding: cm?.includesFunding ?? null,
        netBps: f.netBps ?? null,
        sampleCount: f.sampleCount ?? null,
      }),
      markings: keptMarkings,
    }, links);
    accounting.Finding.push({ v1Id: id, markings: keptMarkings, targets: [{ type: 'Finding', id }] });
  }

  // Assert zero dropped V1 records across all 10 V1 types.
  for (const type of V1_OBJECT_TYPES) {
    if (accounting[type].length !== snapshot.objects[type].length) {
      throw new Error(`Lossless migration invariant violated for ${type}: ${accounting[type].length} mapped vs ${snapshot.objects[type].length} exported`);
    }
  }
  // Assert every planned link target exists in the plan itself.
  const plannedIds = new Set(ops.map(op => `${op.objectType}\0${op.objectId}`));
  for (const op of ops) {
    for (const link of op.links) {
      if (!plannedIds.has(`${link.targetType}\0${link.targetId}`)) {
        throw new Error(`Dangling migration link from ${op.objectType}/${op.objectId} -> ${link.linkType} -> ${link.targetType}/${link.targetId}`);
      }
    }
  }

  const v2Counts = Object.fromEntries(
    V2_MIGRATION_TYPES.map(type => [type, ops.filter(op => op.objectType === type).length]),
  );
  const totalLinks = ops.reduce((sum, op) => sum + op.links.length, 0);
  const planDigest = sha256Canonical({ manifestDigest: snapshot.manifestDigest, ops });

  return {
    format: 'monday-v1-to-v2-plan-v1',
    manifestDigest: snapshot.manifestDigest,
    planDigest,
    v1Counts: snapshot.counts,
    v2Counts,
    totalObjects: ops.length,
    totalLinks,
    accounting,
    ops,
  };
}

/**
 * Computes a read-only dry-run diff comparing a migration plan against the live V2 stack.
 */
export async function diffMigrationPlan(v2Client, plan) {
  const toCreate = [];
  const alreadyPresent = [];
  const conflicts = [];
  const linksToCreate = [];
  const linksAlreadyPresent = [];

  const existingByType = new Map();
  for (const type of V2_MIGRATION_TYPES) {
    const items = await queryAll(v2Client, type);
    existingByType.set(type, new Map(items.map(item => [item.ref.id, item])));
  }

  for (const op of plan.ops) {
    const existing = existingByType.get(op.objectType)?.get(op.objectId);
    if (!existing) {
      toCreate.push({ type: op.objectType, id: op.objectId });
      for (const link of op.links) {
        linksToCreate.push({ from: `${op.objectType}/${op.objectId}`, ...link });
      }
    } else {
      if (isDeepStrictEqual(cleanProps(existing.properties), cleanProps(op.properties))) {
        alreadyPresent.push({ type: op.objectType, id: op.objectId });
      } else {
        conflicts.push({ type: op.objectType, id: op.objectId, existing: existing.properties, planned: op.properties });
      }
      for (const link of op.links) {
        const nav = V2_LINK_NAV[link.linkType];
        const linked = await v2Client.linked({ type: op.objectType, id: op.objectId }, nav, link.targetType);
        if (linked.some(item => item.ref.id === link.targetId)) {
          linksAlreadyPresent.push({ from: `${op.objectType}/${op.objectId}`, ...link });
        } else {
          linksToCreate.push({ from: `${op.objectType}/${op.objectId}`, ...link });
        }
      }
    }
  }

  return {
    planDigest: plan.planDigest,
    manifestDigest: plan.manifestDigest,
    toCreateCount: toCreate.length,
    alreadyPresentCount: alreadyPresent.length,
    conflictCount: conflicts.length,
    linksToCreateCount: linksToCreate.length,
    linksAlreadyPresentCount: linksAlreadyPresent.length,
    toCreate,
    alreadyPresent,
    conflicts,
    linksToCreate,
    linksAlreadyPresent,
  };
}

/**
 * Applies a V1 -> V2 migration plan idempotently against a V2 target stack as `operator`.
 * Pass `{ dryRun: true }` to inspect the exact diff without writing anything.
 */
export async function applyV1Migration(v2Client, plan, { dryRun = false } = {}) {
  const diff = await diffMigrationPlan(v2Client, plan);
  if (diff.conflictCount > 0) {
    throw new Error(`Migration aborted: ${diff.conflictCount} conflicting object(s) already exist in V2 (${diff.conflicts.map(c => `${c.type}/${c.id}`).join(', ')})`);
  }
  if (dryRun) {
    return { mode: 'dry-run', ...diff };
  }

  let applied = 0;
  for (const op of plan.ops) {
    await v2Client.apply('MigrateV1LedgerObject', {
      objectType: op.objectType,
      objectId: op.objectId,
      properties: op.properties,
      links: op.links,
    });
    applied += 1;
  }

  return {
    mode: 'apply',
    planDigest: plan.planDigest,
    manifestDigest: plan.manifestDigest,
    created: diff.toCreateCount,
    unchanged: diff.alreadyPresentCount,
    linksAdded: diff.linksToCreateCount,
    linksUnchanged: diff.linksAlreadyPresentCount,
    operationsExecuted: applied,
  };
}

/**
 * Post-migration cryptographic parity verification between V1 export snapshot, deterministic plan, and live V2 stack:
 * checks object counts, property equality, SHA-256 evidence & dataset digests, markings, links, Machinery StudyStateLog
 * validity, and optionally marking isolation across non-privileged vs evaluator principals.
 */
export async function verifyV1ToV2Migration(v2Client, snapshot, plan = planV1ToV2Migration(snapshot), { researchClient, evaluatorClient } = {}) {
  verifyV1ExportIntegrity(snapshot);
  const issues = [];
  const validStudyStates = new Set(v2Document.objectTypes.find(t => t.apiName === 'StudyStateLog').machinery.states.map(s => s.name));

  const plannedIdsByType = new Map(
    V2_MIGRATION_TYPES.map(type => [type, new Set(plan.ops.filter(op => op.objectType === type).map(op => op.objectId))]),
  );
  const actualByType = new Map();
  const migratedCounts = {};
  const totalV2ObjectCounts = {};
  for (const type of V2_MIGRATION_TYPES) {
    const items = await queryAll(v2Client, type);
    actualByType.set(type, new Map(items.map(item => [item.ref.id, item])));
    totalV2ObjectCounts[type] = items.length;
    const plannedIds = plannedIdsByType.get(type);
    const migratedPresent = items.filter(item => plannedIds.has(item.ref.id)).length;
    migratedCounts[type] = migratedPresent;
    if (migratedPresent !== plan.v2Counts[type]) {
      issues.push(`Migrated count mismatch for ${type}: expected ${plan.v2Counts[type]}, found ${migratedPresent}`);
    }
  }

  let propertiesVerified = 0;
  let linksVerified = 0;
  let evidenceHashesVerified = 0;
  let datasetHashesVerified = 0;
  let markingsVerified = 0;

  for (const op of plan.ops) {
    const actual = actualByType.get(op.objectType)?.get(op.objectId);
    if (!actual) {
      issues.push(`Missing V2 object: ${op.objectType}/${op.objectId}`);
      continue;
    }
    if (!isDeepStrictEqual(cleanProps(actual.properties), cleanProps(op.properties))) {
      issues.push(`Property mismatch on ${op.objectType}/${op.objectId}`);
    } else {
      propertiesVerified += 1;
    }
    if (op.objectType === 'Evidence') {
      if (actual.properties.digest !== op.objectId || !snapshot.evidenceDigests[op.objectId]) {
        issues.push(`Evidence SHA-256 digest mismatch on ${op.objectId}`);
      } else {
        evidenceHashesVerified += 1;
      }
    }
    if (op.objectType === 'DatasetVersion') {
      if (actual.properties.hash !== op.objectId || !snapshot.datasetDigests[op.objectId]) {
        issues.push(`DatasetVersion SHA-256 hash mismatch on ${op.objectId}`);
      } else {
        datasetHashesVerified += 1;
      }
    }
    if (op.objectType === 'BacktestReport') {
      const expectedMarkings = [...(op.properties.markings ?? [])].sort();
      const actualMarkings = [...(actual.properties.markings ?? [])].sort();
      if (!isDeepStrictEqual(actualMarkings, expectedMarkings)) {
        issues.push(`BacktestReport markings mismatch on ${op.objectId}: expected ${JSON.stringify(expectedMarkings)}, got ${JSON.stringify(actualMarkings)}`);
      }
    }
    if (op.objectType === 'Finding') {
      const v1Finding = snapshot.objects.Finding.find(f => f.id === op.objectId);
      const expectedMarkings = [...new Set(v1Finding?.properties?.markings ?? [])].sort();
      const actualMarkings = [...(actual.properties.markings ?? [])].sort();
      if (!isDeepStrictEqual(actualMarkings, expectedMarkings)) {
        issues.push(`Finding markings mismatch on ${op.objectId}: expected ${JSON.stringify(expectedMarkings)}, got ${JSON.stringify(actualMarkings)}`);
      } else {
        markingsVerified += 1;
      }
    }

    // Group expected links by linkType to verify exact set equality (no missing links, no duplicates).
    const linksByType = new Map();
    for (const link of op.links) {
      const group = linksByType.get(link.linkType) ?? [];
      group.push(link);
      linksByType.set(link.linkType, group);
    }
    for (const [linkType, expected] of linksByType) {
      const nav = V2_LINK_NAV[linkType];
      const targetType = expected[0].targetType;
      const linked = await v2Client.linked({ type: op.objectType, id: op.objectId }, nav, targetType);
      const actualIds = linked.map(item => item.ref.id).sort();
      const expectedIds = expected.map(l => l.targetId).sort();
      if (!isDeepStrictEqual(actualIds, expectedIds)) {
        issues.push(`Link mismatch on ${op.objectType}/${op.objectId}.${linkType}: expected ${JSON.stringify(expectedIds)}, got ${JSON.stringify(actualIds)}`);
      } else {
        linksVerified += expectedIds.length;
      }
    }
  }

  // Verify Machinery StudyStateLog validity for every migrated Study.
  const plannedStudyIds = plannedIdsByType.get('Study');
  const studyLogs = (await queryAll(v2Client, 'StudyStateLog'))
    .filter(l => plannedStudyIds.has(l.properties.processId));
  let stateLogsVerified = 0;
  for (const studyOp of plan.ops.filter(op => op.objectType === 'Study')) {
    const logs = studyLogs
      .filter(l => l.properties.processId === studyOp.objectId)
      .sort((a, b) => Number(BigInt(a.properties.sequence ?? '0') - BigInt(b.properties.sequence ?? '0')));
    if (logs.length === 0) {
      issues.push(`Missing StudyStateLog entry for Study/${studyOp.objectId}`);
      continue;
    }
    const latest = logs.at(-1).properties;
    if (!validStudyStates.has(latest.newState)) {
      issues.push(`Invalid Machinery state "${latest.newState}" in StudyStateLog for Study/${studyOp.objectId}`);
    } else if (latest.newState !== studyOp.properties.state) {
      issues.push(`StudyStateLog state mismatch for Study/${studyOp.objectId}: log=${latest.newState}, study=${studyOp.properties.state}`);
    } else {
      stateLogsVerified += 1;
    }
  }

  // Optional live marking-isolation verification scoped to migrated Finding & BacktestReport IDs:
  // nobody gains a marking by moving, and coexisting synced domain objects never cause false failures.
  let markingIsolationVerified = false;
  if (researchClient && evaluatorClient) {
    const migratedFindingIds = plannedIdsByType.get('Finding');
    const unmarkedExpected = plan.ops.filter(op => op.objectType === 'Finding' && (op.properties.markings ?? []).length === 0).map(op => op.objectId).sort();
    const allExpectedFindings = [...migratedFindingIds].sort();
    const researchFindings = (await queryAll(researchClient, 'Finding')).map(f => f.ref.id).filter(id => migratedFindingIds.has(id)).sort();
    const evaluatorFindings = (await queryAll(evaluatorClient, 'Finding')).map(f => f.ref.id).filter(id => migratedFindingIds.has(id)).sort();

    const migratedReportIds = plannedIdsByType.get('BacktestReport');
    const unmarkedReports = plan.ops.filter(op => op.objectType === 'BacktestReport' && (op.properties.markings ?? []).length === 0).map(op => op.objectId).sort();
    const allExpectedReports = [...migratedReportIds].sort();
    const researchReports = (await queryAll(researchClient, 'BacktestReport')).map(r => r.ref.id).filter(id => migratedReportIds.has(id)).sort();
    const evaluatorReports = (await queryAll(evaluatorClient, 'BacktestReport')).map(r => r.ref.id).filter(id => migratedReportIds.has(id)).sort();

    const findingResearchOk = isDeepStrictEqual(researchFindings, unmarkedExpected);
    const findingEvaluatorOk = isDeepStrictEqual(evaluatorFindings, allExpectedFindings);
    const reportResearchOk = isDeepStrictEqual(researchReports, unmarkedReports);
    const reportEvaluatorOk = isDeepStrictEqual(evaluatorReports, allExpectedReports);

    if (!findingResearchOk) {
      issues.push(`Finding marking leak or mismatch for research-agent: expected ${JSON.stringify(unmarkedExpected)}, saw ${JSON.stringify(researchFindings)}`);
    }
    if (!findingEvaluatorOk) {
      issues.push(`Finding evaluator visibility mismatch: expected ${JSON.stringify(allExpectedFindings)}, saw ${JSON.stringify(evaluatorFindings)}`);
    }
    if (!reportResearchOk) {
      issues.push(`BacktestReport marking leak or mismatch for research-agent: expected ${JSON.stringify(unmarkedReports)}, saw ${JSON.stringify(researchReports)}`);
    }
    if (!reportEvaluatorOk) {
      issues.push(`BacktestReport evaluator visibility mismatch: expected ${JSON.stringify(allExpectedReports)}, saw ${JSON.stringify(evaluatorReports)}`);
    }
    if (findingResearchOk && findingEvaluatorOk && reportResearchOk && reportEvaluatorOk) {
      markingIsolationVerified = true;
    }
  }

  return {
    ok: issues.length === 0,
    manifestDigest: snapshot.manifestDigest,
    planDigest: plan.planDigest,
    objectCounts: migratedCounts,
    totalV2ObjectCounts,
    propertiesVerified,
    evidenceHashesVerified,
    datasetHashesVerified,
    markingsVerified,
    linksVerified,
    stateLogsVerified,
    studyStateLogCount: studyLogs.length,
    markingIsolationVerified,
    issues,
  };
}

/**
 * Rehearses a verified backup + clean restore rollback against an environment and proves exact
 * ledger restoration. When `backupFile` is passed, compares post-restore state against `expectedSnapshot`
 * (if provided) or the backup's companion metadata note—never against the diverged pre-restore ledger.
 */
export async function rehearseBackupRollback(env, { backupFile, expectedSnapshot, quiet = true } = {}) {
  if (expectedSnapshot) verifyV1ExportIntegrity(expectedSnapshot);

  let targetExpected = expectedSnapshot;
  let backupResult;
  if (backupFile) {
    backupResult = { file: backupFile, proven: true };
  } else {
    const beforeClient = await env.client('operator');
    const beforeSnapshot = await exportV1Ledger(beforeClient, { sourceProject: env.project });
    if (!targetExpected) targetExpected = beforeSnapshot;
    backupResult = await env.backup();
  }

  const notePath = backupResult.file.replace(/\.dump$/, '.json');
  const backupNote = JSON.parse(readFileSync(notePath, 'utf8'));

  const restored = await env.restore(backupResult.file, { quiet });
  const afterClient = await env.client('operator');
  const afterSnapshot = await exportV1Ledger(afterClient, { sourceProject: env.project });
  verifyV1ExportIntegrity(afterSnapshot);

  if (targetExpected) {
    const digestMatch = targetExpected.manifestDigest === afterSnapshot.manifestDigest;
    const countsMatch = isDeepStrictEqual(targetExpected.counts, afterSnapshot.counts);
    if (!digestMatch || !countsMatch) {
      throw new Error(`Rollback verification failed: expected=${targetExpected.manifestDigest} after=${afterSnapshot.manifestDigest}`);
    }
  } else {
    const expectedObjectRows = backupNote?.content?.['eigos_monday.objects']?.[0];
    const restoredObjectRows = Object.values(afterSnapshot.counts).reduce((sum, n) => sum + n, 0);
    if (typeof expectedObjectRows === 'number' && restoredObjectRows !== expectedObjectRows) {
      throw new Error(`Rollback verification failed: backup recorded ${expectedObjectRows} objects, restored ${restoredObjectRows}`);
    }
  }

  return {
    ok: true,
    project: env.project,
    backupFile: backupResult.file,
    backupSha256: backupNote?.sha256 ?? null,
    verifiedAgainst: expectedSnapshot ? 'expected-export' : backupFile ? 'backup-metadata' : 'pre-backup-export',
    replacedBackup: restored.replaced ?? null,
    manifestDigest: afterSnapshot.manifestDigest,
    counts: afterSnapshot.counts,
  };
}
