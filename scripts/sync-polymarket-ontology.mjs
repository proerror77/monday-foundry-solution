#!/usr/bin/env node
// Idempotent MondayV3 (v3.12.0+) Polymarket Ontology Registration, Seeding & Readback CLI.
//
// Registers into MondayV3:
//   1. `ProtectedWindowBoundary` (`gov:boundary:monday.polymarket_onchain.v1`) +
//      `HistoricalDataSource` (`gov:hist-src:sii-polymarket-data`)
//   2. `ProtectedWindowBoundary` (`gov:boundary:monday.polymarket_l2_book.v1`) +
//      `HistoricalDataSource` (`gov:hist-src:pmxt-telonex-l2`)
//   3. Governed `LearningDirective` records:
//      - `gov:dir:pm-flb-annualized-hurdle-and-negrisk`
//      - `gov:dir:pm-pit-social-no-backfill`
//      - `gov:dir:pm-maker-adverse-selection-and-no-copy`
//   4. Governed `Study` (`gov:study:pm-flb-calibration-v1`, state `Planning`, zero fabricated results)
//      linking all 3 directives (`addressedDirectiveRefs`) and `gov:hist-src:sii-polymarket-data`.
//
// Strictly follows ADR-0005 / §7.3: metadata/governance records only, zero raw market rows,
// zero fabricated backtest metrics, zero execution authority.
import { mkdirSync, writeFileSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import {
  PMXT_TELONEX_DATASET_FAMILY,
  PMXT_TELONEX_SOURCE_ID,
  buildPmxtTelonexBoundaryProjection,
  buildPmxtTelonexSourcePayload,
} from '../research-pipeline/polymarket/pmxt-telonex-l2-catalog.mjs';
import {
  SII_POLYMARKET_DATASET_FAMILY,
  SII_POLYMARKET_SOURCE_ID,
  buildSiiPolymarketBoundaryProjection,
  buildSiiPolymarketSourcePayload,
} from '../research-pipeline/polymarket/sii-polymarket-catalog.mjs';
import {
  applyTargetOption,
  createTargetDefaults,
  DEFAULT_ORG,
  resolveFoundryClient,
  UNIFIED_TARGET_USAGE,
} from '../solution-v2/integrations/foundry-target.mjs';
import { validateProtectedWindowBoundaryRecord } from '../solution-v3/handlers/protected-window-boundary.mjs';

export const DEFAULT_POLYMARKET_RECORDED_AT = '2026-12-28T00:00:00.000Z';
export const DEFAULT_POLYMARKET_V3_PROJECT = 'monday-foundry-v3';
export const DEFAULT_POLYMARKET_V3_PORT = 3313;
export const DEFAULT_POLYMARKET_V3_ONTOLOGY = 'MondayV3';

export const POLYMARKET_STUDY_ID = 'gov:study:pm-flb-calibration-v1';

export const POLYMARKET_DIRECTIVE_IDS = Object.freeze([
  'gov:dir:pm-flb-annualized-hurdle-and-negrisk',
  'gov:dir:pm-pit-social-no-backfill',
  'gov:dir:pm-maker-adverse-selection-and-no-copy',
]);

/**
 * Builds the 3 governed MondayV3 3.12.0 Polymarket LearningDirective payloads
 * (unmarked INTERNAL governance records; zero restricted markings or leakage text).
 */
export function buildPolymarketDirectives({
  recordedAt = DEFAULT_POLYMARKET_RECORDED_AT,
  recordedBy = 'operator',
} = {}) {
  const unmarked = {
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    markings: [],
  };
  return [
    {
      directiveId: 'gov:dir:pm-flb-annualized-hurdle-and-negrisk',
      title: 'Polymarket FLB Annualized Risk-Free Hurdle, V2 Fee & NegRisk Simplex Coherence',
      scope: 'prediction_parity:polymarket:calibration_flb_negrisk',
      summary:
        'Evaluate Page & Clemen (2013) favorite-longshot bias (FLB) calibration strictly on Polymarket OOS data by annualized excess return over risk-free rate r_f net of Polymarket V2 f*p*(1-p) fees, Brier Advantage, Log-Loss, and TTE-bucketed ECE. Enforce multi-outcome NegRisk simplex probability coherence (sum(pi_YES) == 1.0) and never blindly extrapolate 2002-2007 Intrade parameters (delta=0.94, gamma=0.80) to long-dated 683d contracts.',
      falsifiedClaim:
        'Applying 2002-2007 Intrade calibration parameters directly to long-dated Polymarket contracts or evaluating binary FLB without annualized r_f capital lockup, V2 f*p*(1-p) taker fees, and NegRisk simplex coherence guarantees positive net edge.',
      recordedAt,
      recordedBy,
      ...unmarked,
    },
    {
      directiveId: 'gov:dir:pm-pit-social-no-backfill',
      title: 'Forward-Only PIT Social/News Intelligence Strictly Forbidden in Historical Backtests',
      scope: 'prediction_parity:polymarket:pit_social_intel',
      summary:
        'Forward-only social and news intelligence (such as last30days-style Reddit/X/YouTube/HN/Polymarket flow synthesis) MUST run only on active/unresolved markets with pitForwardOnly=true, immutable knownAt=captureUtc, canonical SHA-256 evidenceDigest, mandatory inline sourceCitationsJson, Red-Team riskCritiqueJson, and executable=false. Historical backfilling into past backtests is strictly prohibited due to severe look-ahead bias.',
      falsifiedClaim:
        'Retroactively scraping or querying current social/news search indices against past resolved prediction markets provides valid point-in-time backtest features.',
      recordedAt,
      recordedBy,
      ...unmarked,
    },
    {
      directiveId: 'gov:dir:pm-maker-adverse-selection-and-no-copy',
      title: 'On-Chain Wallet Reverse-Engineering for Hypothesis Discovery Only & Maker Adverse-Selection Calibration',
      scope: 'prediction_parity:polymarket:wallet_behavior_and_maker_queue',
      summary:
        'Use on-chain fill reverse-engineering from gov:hist-src:sii-polymarket-data (complete-set pairing, behavioral profiling, replication similarity scoring) strictly for hypothesis discovery and never for blind wallet copy-trading. Zero-fee Maker strategies require calibrated queue-fill probability haircuts (paired with gov:hist-src:pmxt-telonex-l2 L2 deltas) and post-fill adverse-selection markout verification (+5s/+15s/+60s/+300s or settlement) before promotion.',
      falsifiedClaim:
        'Blindly copy-trading high-PnL Polymarket wallets from on-chain fills or assuming 100% passive zero-fee Maker fill rates without adverse-selection markout calibration produces reliable live alpha.',
      recordedAt,
      recordedBy,
      ...unmarked,
    },
  ];
}

/**
 * Builds the governed Study (`gov:study:pm-flb-calibration-v1`, zero fabricated results)
 * linking all 3 Polymarket directives and `gov:hist-src:sii-polymarket-data`.
 */
export function buildPolymarketFlbStudyPayload({
  knownAt = DEFAULT_POLYMARKET_RECORDED_AT,
  owner = 'research-agent',
} = {}) {
  return {
    studyId: POLYMARKET_STUDY_ID,
    title: 'Polymarket Page & Clemen FLB Calibration, Annualized r_f Hurdle & NegRisk Coherence Study v1',
    owner,
    paradigm: 'prediction_parity',
    hypothesisAxis: 'calibration',
    researchAllocationMode: 'manual',
    problem:
      'Empirically test whether Page & Clemen (2013) favorite-longshot bias calibration holds out-of-sample on Polymarket across categories and time-to-expiry buckets using gov:hist-src:sii-polymarket-data (on-chain fills, paired with gov:hist-src:pmxt-telonex-l2 for L2 Maker queue sensitivity). Require positive Cumulative Brier Advantage, Log-Loss Advantage, NegRisk simplex coherence, and positive annualized excess return over risk-free rate r_f net of Polymarket V2 f*p*(1-p) fees; strictly exclude historical social backfill and blind wallet copy-trading.',
    targetMetric: 'annualized_excess_return_bps_and_brier_advantage',
    targetThreshold: 0,
    addressedDirectiveRefs: [...POLYMARKET_DIRECTIVE_IDS],
    periodFrom: '2024-01-01T00:00:00.000Z',
    periodTo: '2026-08-30T00:00:00.000Z',
    datasetFamily: SII_POLYMARKET_DATASET_FAMILY,
    inputSnapshotResourceIds: [SII_POLYMARKET_SOURCE_ID],
    knownAt,
  };
}

/**
 * Builds the full deterministic bundle of payloads registered by `sync-polymarket-ontology.mjs`.
 */
export function buildPolymarketOntologySeedBundle({
  recordedAt = DEFAULT_POLYMARKET_RECORDED_AT,
  recordedBy = 'operator',
  boundaryAuthorityProducer = 'operator',
  boundaryGeneratedAt = new Date(Date.now() - 60_000).toISOString(),
  boundaryExpiresAt = new Date(Date.now() + 30 * 86_400_000).toISOString(),
} = {}) {
  const siiBoundary = buildSiiPolymarketBoundaryProjection({
    boundaryAuthorityProducer,
    boundaryGeneratedAt,
    boundaryExpiresAt,
  });
  const pmxtBoundary = buildPmxtTelonexBoundaryProjection({
    boundaryAuthorityProducer,
    boundaryGeneratedAt,
    boundaryExpiresAt,
  });
  const siiSource = buildSiiPolymarketSourcePayload({
    createdAt: recordedAt,
    knownAt: recordedAt,
  });
  const pmxtSource = buildPmxtTelonexSourcePayload({
    createdAt: recordedAt,
    knownAt: recordedAt,
  });
  const directives = buildPolymarketDirectives({ recordedAt, recordedBy });
  const study = buildPolymarketFlbStudyPayload({ knownAt: recordedAt });

  return {
    boundaries: [
      {
        boundaryId: siiBoundary.actionInput.boundaryId,
        datasetFamily: SII_POLYMARKET_DATASET_FAMILY,
        actionInput: siiBoundary.actionInput,
        validationSplitProperties: siiBoundary.validationSplitProperties,
      },
      {
        boundaryId: pmxtBoundary.actionInput.boundaryId,
        datasetFamily: PMXT_TELONEX_DATASET_FAMILY,
        actionInput: pmxtBoundary.actionInput,
        validationSplitProperties: pmxtBoundary.validationSplitProperties,
      },
    ],
    sources: [
      { sourceId: SII_POLYMARKET_SOURCE_ID, payload: siiSource },
      { sourceId: PMXT_TELONEX_SOURCE_ID, payload: pmxtSource },
    ],
    directives,
    study,
  };
}

export const USAGE = `npm run -s sync:polymarket-ontology -- [options]

Idempotently registers Polymarket 3.12.0 HistoricalDataSources, ProtectedWindowBoundaries,
LearningDirectives, and Study (gov:study:pm-flb-calibration-v1) into live MondayV3 and
performs readback verification.

Options:
${UNIFIED_TARGET_USAGE.replace('default: MondayV2', 'default: MondayV3')}
  --principal <name>           Foundry principal (default: operator)
  --at <iso-timestamp>         Override recordedAt/knownAt (default: ${DEFAULT_POLYMARKET_RECORDED_AT})
  --refresh-boundaries         Force refresh of existing unexpired ProtectedWindowBoundary projections
  --skip-readback              Skip post-registration live readback verification
  --dry-run                    Validate and print payloads without writing to Foundry
  --out <file.json>            Write sync + readback receipt JSON to file
  --env-project <name>         Local Compose fallback project (default: ${DEFAULT_POLYMARKET_V3_PROJECT})
  --port <number>              Local Compose fallback port (default: ${DEFAULT_POLYMARKET_V3_PORT})
  -h, --help                   Show this help message`;

export function parseSyncPolymarketArgs(argv = process.argv.slice(2), env = process.env) {
  const options = {
    ...createTargetDefaults(env, {
      project: env.MONDAY_PROJECT ?? DEFAULT_POLYMARKET_V3_PROJECT,
      port: Number(env.MONDAY_PORT ?? DEFAULT_POLYMARKET_V3_PORT),
      org: env.FOUNDRY_ORG ?? DEFAULT_ORG,
      ontology: env.FOUNDRY_ONTOLOGY ?? DEFAULT_POLYMARKET_V3_ONTOLOGY,
    }),
    principal: 'operator',
    at: DEFAULT_POLYMARKET_RECORDED_AT,
    refreshBoundaries: false,
    skipReadback: false,
    dryRun: false,
    outPath: undefined,
    help: false,
  };
  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    const next = () => {
      if (i + 1 >= argv.length) throw new Error(`Missing value for ${arg}`);
      return argv[++i];
    };
    if (applyTargetOption(arg, next, options)) continue;
    switch (arg) {
      case '-h':
      case '--help':
        options.help = true;
        break;
      case '--principal':
        options.principal = next();
        break;
      case '--at':
        options.at = next();
        break;
      case '--refresh-boundaries':
        options.refreshBoundaries = true;
        break;
      case '--skip-readback':
        options.skipReadback = true;
        break;
      case '--dry-run':
        options.dryRun = true;
        break;
      case '--out':
        options.outPath = next();
        break;
      case '--env-project':
        options.project = next();
        break;
      case '--port':
        options.port = Number(next());
        break;
      default:
        throw new Error(`Unknown option: ${arg}`);
    }
  }
  return options;
}

async function findByKey(client, type, keyField, id) {
  const res = await client.query({ type, where: { [keyField]: id }, limit: 5 });
  return (res?.items ?? []).find((item) => (item.ref?.id ?? item.properties?.[keyField]) === id) ?? null;
}

/**
 * Idempotently syncs Polymarket 3.12.0 governance assets into live MondayV3 and verifies readback.
 */
export async function syncPolymarketOntology(opts, {
  getClient,
  bundle: explicitBundle,
  nowMs = Date.now(),
} = {}) {
  const bundle = explicitBundle ?? buildPolymarketOntologySeedBundle({
    recordedAt: opts.at ?? DEFAULT_POLYMARKET_RECORDED_AT,
    recordedBy: opts.principal ?? 'operator',
  });

  if (opts.dryRun) {
    return {
      mode: 'dry-run',
      target: {
        foundryUrl: opts.foundryUrl ?? `http://127.0.0.1:${opts.port}`,
        organization: opts.org,
        ontology: opts.ontology,
      },
      counts: {
        boundaries: bundle.boundaries.length,
        sources: bundle.sources.length,
        directives: bundle.directives.length,
        studies: 1,
      },
      ids: {
        boundaries: bundle.boundaries.map((b) => b.boundaryId),
        sources: bundle.sources.map((s) => s.sourceId),
        directives: bundle.directives.map((d) => d.directiveId),
        study: bundle.study.studyId,
      },
      bundle,
    };
  }

  const client = getClient
    ? await getClient(opts.principal ?? 'operator')
    : await resolveFoundryClient(opts, opts.principal ?? 'operator');

  const actions = {
    boundaries: { createdOrUpdated: [], unchanged: [] },
    sources: { registered: [], unchanged: [] },
    directives: { created: [], existing: [] },
    study: { created: false, advancedToPlanning: false, state: null, studyId: bundle.study.studyId },
  };

  // 1. Register ProtectedWindowBoundaries first so HistoricalDataSource queries pass boundary gates immediately.
  for (const b of bundle.boundaries) {
    const existing = await findByKey(client, 'ValidationSplit', 'splitId', b.boundaryId);
    const existingValid = existing
      ? validateProtectedWindowBoundaryRecord(existing.properties, { nowMs, allowExpired: false, requireRole: true }).ok
      : false;
    if (existing && existingValid && !opts.refreshBoundaries) {
      actions.boundaries.unchanged.push(b.boundaryId);
      continue;
    }
    await client.apply('RegisterProtectedWindowBoundary', b.actionInput);
    actions.boundaries.createdOrUpdated.push(b.boundaryId);
  }

  // 2. Register HistoricalDataSources (idempotent replay on identical metadata digest).
  for (const s of bundle.sources) {
    const existing = await findByKey(client, 'HistoricalDataSource', 'sourceId', s.sourceId);
    if (
      existing
      && existing.properties?.indexSha256 === s.payload.indexSha256
      && existing.properties?.changelogRevision === s.payload.changelogRevision
      && existing.properties?.status === s.payload.status
    ) {
      actions.sources.unchanged.push(s.sourceId);
      continue;
    }
    await client.apply('RegisterHistoricalDataSource', s.payload);
    actions.sources.registered.push(s.sourceId);
  }

  // 3. Seed governed LearningDirectives idempotently.
  for (const directive of bundle.directives) {
    const existing = await findByKey(client, 'LearningDirective', 'directiveId', directive.directiveId);
    if (existing) {
      actions.directives.existing.push(directive.directiveId);
      continue;
    }
    await client.apply('CreateLearningDirective', directive);
    actions.directives.created.push(directive.directiveId);
  }

  // 4. Create governed Study linking all 3 directives and SII dataset family, then advance Proposed -> Planning.
  let studyDoc = await findByKey(client, 'Study', 'studyId', bundle.study.studyId);
  if (!studyDoc) {
    await client.apply('CreateStudy', bundle.study);
    actions.study.created = true;
    studyDoc = await findByKey(client, 'Study', 'studyId', bundle.study.studyId);
  }
  const currentState = studyDoc?.properties?.state ?? 'Proposed';
  if (currentState === 'Proposed') {
    await client.apply('AdvanceStudyState', {
      study: { type: 'Study', id: bundle.study.studyId },
      toState: 'Planning',
    });
    actions.study.advancedToPlanning = true;
    actions.study.state = 'Planning';
  } else {
    actions.study.state = currentState;
  }

  // 5. Readback verification (unless explicitly skipped).
  let readback = null;
  if (!opts.skipReadback) {
    const asOf = new Date(Math.max(nowMs, Date.parse(opts.at ?? DEFAULT_POLYMARKET_RECORDED_AT))).toISOString();
    const [histQuery, boundarySplits, directiveRows, finalStudy] = await Promise.all([
      client.call('QueryHistoricalDataSources', { asOf, venue: 'polymarket' }),
      Promise.all(bundle.boundaries.map((b) => findByKey(client, 'ValidationSplit', 'splitId', b.boundaryId))),
      Promise.all(bundle.directives.map((d) => findByKey(client, 'LearningDirective', 'directiveId', d.directiveId))),
      findByKey(client, 'Study', 'studyId', bundle.study.studyId),
    ]);
    const returnedSources = Array.isArray(histQuery?.sources) ? histQuery.sources : [];
    const returnedSourceIds = returnedSources.map((s) => s.sourceId).sort();
    const missingSources = bundle.sources.map((s) => s.sourceId).filter((id) => !returnedSourceIds.includes(id));
    const verifiedBoundaries = boundarySplits.filter(Boolean).map((sp) => ({
      splitId: sp.ref?.id ?? sp.properties?.splitId,
      role: sp.properties?.role,
      datasetFamily: sp.properties?.datasetFamily,
      protectedWindowCount: sp.properties?.protectedWindowCount,
      boundaryIntegrityDigest: sp.properties?.boundaryIntegrityDigest,
      boundaryExpiresAt: sp.properties?.boundaryExpiresAt,
    }));
    const verifiedDirectives = directiveRows.filter(Boolean).map((d) => ({
      directiveId: d.ref?.id ?? d.properties?.directiveId,
      status: d.properties?.status,
      scope: d.properties?.scope,
      markings: d.properties?.markings ?? [],
    }));
    const verifiedStudy = finalStudy ? {
      studyId: finalStudy.ref?.id ?? finalStudy.properties?.studyId,
      state: finalStudy.properties?.state,
      paradigm: finalStudy.properties?.paradigm,
      hypothesisAxis: finalStudy.properties?.hypothesisAxis,
      datasetFamily: finalStudy.properties?.datasetFamily,
      inputSnapshotResourceIds: finalStudy.properties?.inputSnapshotResourceIds ?? [],
      addressedDirectiveRefs: finalStudy.properties?.addressedDirectiveRefs ?? [],
    } : null;

    const ok = missingSources.length === 0
      && verifiedBoundaries.length === bundle.boundaries.length
      && verifiedBoundaries.every((b) => b.role === 'boundary_projection')
      && verifiedDirectives.length === bundle.directives.length
      && verifiedDirectives.every((d) => d.status === 'active')
      && Boolean(verifiedStudy && ['Proposed', 'Planning'].includes(verifiedStudy.state))
      && POLYMARKET_DIRECTIVE_IDS.every((id) => (verifiedStudy?.addressedDirectiveRefs ?? []).includes(id));

    readback = {
      ok,
      asOf,
      historicalSourcesCount: returnedSources.length,
      historicalSources: returnedSources.map((s) => ({
        sourceId: s.sourceId,
        sourceSlug: s.sourceSlug,
        datasetFamily: s.datasetFamily,
        status: s.status,
        indexSha256: s.indexSha256,
        knownIssueCount: s.knownIssueCount,
        protectedBoundaryOk: s.protectedBoundarySummary?.ok ?? false,
      })),
      missingSources,
      boundaries: verifiedBoundaries,
      directives: verifiedDirectives,
      study: verifiedStudy,
    };
  }

  return {
    mode: 'sync',
    target: {
      foundryUrl: client.base ?? opts.foundryUrl ?? `http://127.0.0.1:${opts.port}`,
      organization: client.organization ?? opts.org,
      ontology: client.ontology ?? opts.ontology,
    },
    actions,
    readback,
  };
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  try {
    const opts = parseSyncPolymarketArgs(process.argv.slice(2));
    if (opts.help) {
      console.log(USAGE);
      process.exit(0);
    }
    const result = await syncPolymarketOntology(opts);
    if (opts.outPath) {
      mkdirSync(dirname(resolve(opts.outPath)), { recursive: true });
      writeFileSync(resolve(opts.outPath), JSON.stringify(result, null, 2) + '\n', { mode: 0o600 });
    }
    console.log(JSON.stringify(result, null, 2));
    if (result.readback && !result.readback.ok) {
      console.error('ERROR: Polymarket Ontology readback verification failed');
      process.exit(1);
    }
  } catch (error) {
    console.error(error instanceof Error ? error.stack || error.message : String(error));
    process.exit(1);
  }
}
