#!/usr/bin/env node
// Offline maintenance client. The stream API has no atomic cross-type compare
// and delete. Use an operator with complete read access in a quiet write window.
import { randomUUID } from 'node:crypto';
import { setTimeout as sleep } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { isDeepStrictEqual } from 'node:util';
import { applyTargetOption, createTargetDefaults, resolveFoundryClient, UNIFIED_TARGET_USAGE } from '../lib/foundry-target.mjs';
import { redactText } from '../lib/redact.mjs';
import { UNMARKED_SQL_FILTER_GUARD } from '../solution-v3/handlers/guards.mjs';

const stages = ['OpportunityLeg', 'Opportunity', 'MarketRegime', 'Market', 'Instrument', 'Underlying'];
const usage = `node scripts/prune-settled-prediction-objects.mjs [--dry-run | --apply]
  --older-than-days <n>  Strict minimum age in days (default 7)
  --max-delete <n>       Global limit across all six stages (default 500, max 1000)
  --principal <name> --env-project <name> --port <number>  Local Compose options
${UNIFIED_TARGET_USAGE}
Dry-run reads MondayV3 and lists candidate IDs without writing. Whole connected
events that do not fit the remaining limit are deferred. Expected dates alone
cannot authorize deletion. Restricted or incomplete report dependencies stop
the run before the next submission. Use --apply only with
complete operator visibility and quiescent writers. Stream batches are separate
transactions. An abort stops later stages and does not roll back earlier ones.`;

function limits(opts) {
  const { olderThanDays = 7, maxDelete = 500 } = opts;
  if (!Number.isSafeInteger(olderThanDays) || olderThanDays < 1) throw new Error('Invalid --older-than-days');
  if (!Number.isSafeInteger(maxDelete) || maxDelete < 1 || maxDelete > 1000) throw new Error('Invalid --max-delete');
  if (opts.ontology && opts.ontology !== 'MondayV3') throw new Error('Pruning requires MondayV3');
  if (opts.apply && opts.dryRun) throw new Error('Choose --dry-run or --apply');
  return { olderThanDays, maxDelete };
}

export function parsePruneArgs(argv, env = process.env) {
  const opts = { ...createTargetDefaults(env), principal: 'operator', apply: false, olderThanDays: 7, maxDelete: 500 };
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    const next = () => {
      if (!argv[i + 1] || argv[i + 1].startsWith('-')) throw new Error('Missing value for ' + arg);
      return argv[++i];
    };
    if (applyTargetOption(arg, next, opts)) continue;
    switch (arg) {
      case '--apply': opts.apply = true; break;
      case '--dry-run': opts.dryRun = true; break;
      case '--max-delete': opts.maxDelete = Number(next()); break;
      case '--older-than-days': opts.olderThanDays = Number(next()); break;
      case '--principal': opts.principal = next(); break;
      case '--env-project': opts.project = next(); break;
      case '--port': opts.port = Number(next()); break;
      case '-h': case '--help': opts.help = true; break;
      default: throw new Error('Unknown option ' + (arg.match(/^--?[a-zA-Z][a-zA-Z0-9-]*(?==|$)/)?.[0] ?? '(invalid)'));
    }
  }
  limits(opts);
  opts.dryRun = !opts.apply;
  return opts;
}

// Select only the necessary stored fields. In particular, do not materialize
// derived links, time series or any ValidationSplit rows.
const fields = {
  Underlying: ['underlyingId', 'kind', 'assetClass', 'expectedResolutionAt', 'mutuallyExclusiveRefs', 'impliesRefs',
    'eventCheckpoint.lifecycleStage', 'eventCheckpoint.windowRegime', 'eventCheckpoint.observedAt', 'eventCheckpoint.knownAt'],
  Instrument: ['instrumentId', 'productKind', 'status', 'underlyingRef', 'quoteUnderlyingRef',
    'parityPeerRefs', 'componentInstrumentRefs', 'predictionSpec.closesAt', 'predictionSpec.resolutionState'],
  Market: ['marketId', 'instrumentRef', 'venueRef', 'status'],
  MarketRegime: ['regimeId', 'marketRef', 'eventAt', 'knownAt'],
  Opportunity: ['opportunityId', 'mandateRef', 'programRef', 'paradigm', 'opportunityFamily', 'detectedAt', 'knownAt', 'executable'],
  OpportunityLeg: ['legId', 'opportunityRef', 'marketRef', 'entryAt', 'exitAt'],
  SettlementUnit: ['unitId', 'underlyingRef'],
  PlaybookProgram: ['programId', 'studyRef', 'baselineProgramRef', 'primaryEvaluationRef', 'targetUnderlyingRefs',
    'modelArtifactResourceId', 'strategyConfigJson'],
  TradingMandate: ['mandateId', 'state', 'observedState', 'desiredState', 'targetMarketRefs', 'programRef', 'lastTelemetryRef',
    'marginAccountRefs', 'portfolioRef'],
  ExecutionTelemetry: ['telemetryId', 'mandateRef', 'marketRef'],
  MarginAccount: ['accountId', 'portfolioRef'],
  PositionGroup: ['groupId', 'state', 'mandateRef', 'portfolioRef'],
  Position: ['positionId', 'side', 'quantity', 'marketRef', 'groupRef', 'accountRef'],
  OperationalReview: ['reviewId', 'status', 'targetId', 'marketRegimeRef', 'opportunityRef',
    'mandateRef', 'marginAccountRef', 'portfolioRef', 'positionGroupRef', 'positionRef', 'studyRef', 'programRef'],
  Study: ['studyId', 'state', 'parentStudyRef', 'inputSnapshotResourceIds', 'trainingRunResourceIds', 'forwardPlanJson',
    'cexReplayRequestJson', 'cexReplayReceiptJson', 'problem', 'falsifiableHypothesis', 'acceptanceCriteria'],
  EvaluationReport: ['reportId', 'markings', 'dataClassification'],
};

const permittedSensitivities = ['PUBLIC', 'INTERNAL'];
const reportDetailFilter = {
  op: 'all',
  predicates: [
    ...UNMARKED_SQL_FILTER_GUARD.predicates,
    { op: 'in', property: 'dataClassification.sensitivity', values: permittedSensitivities },
    // MondayV3 requires string arrays. Require each array to exist and have no first element.
    ...['markings', 'dataClassification.compartments'].flatMap(property => [
      { op: 'ne', property, value: null },
      { op: 'eq', property: property + '.0', value: null },
    ]),
  ],
};

async function readType(client, type, select = fields[type], filter) {
  const rows = new Map();
  const seen = new Set();
  let cursor;
  do {
    const page = await client.query({ type, select, filter, limit: 100, ...(cursor ? { cursor } : {}) });
    if (!Array.isArray(page?.items) || page.truncated || (page.complete === false && !page.cursor)) {
      throw new Error('Incomplete ' + type + ' inventory');
    }
    for (const { ref, properties: p } of page.items) {
      const id = ref?.id;
      if (ref?.type !== type || typeof id !== 'string' || !id.trim() || p?.[select[0]] !== id || rows.has(id)) {
        throw new Error('Invalid or duplicate ' + type + ' identity');
      }
      // The engine projects an explicit null for every absent optional property.
      // A missing column could hide a protection or an active checkpoint.
      if (select.some(key => !Object.hasOwn(p, key))) throw new Error('Incomplete ' + type + ' inventory projection');
      rows.set(id, { type, id, p });
    }
    cursor = page.cursor;
    if (cursor != null && (typeof cursor !== 'string' || !cursor || seen.has(cursor) || !page.items.length)) {
      throw new Error('Invalid ' + type + ' cursor');
    }
    seen.add(cursor);
  } while (cursor);
  return rows;
}

async function inventory(client) {
  const data = {};
  for (const type of Object.keys(fields)) data[type] = await readType(client, type);
  // There is no complete dependency projection for restricted reports. Stop
  // before requesting detail, and repeat the checks on the server in case labels change.
  const metadata = data.EvaluationReport;
  if (!metadata.size) return data;
  for (const { p } of metadata.values()) {
    const classification = p.dataClassification;
    if (!Array.isArray(p.markings) || p.markings.length
        || !permittedSensitivities.includes(classification?.sensitivity)
        || !Array.isArray(classification.compartments) || classification.compartments.length
        || Object.keys(classification).length !== 2) {
      throw new Error('EvaluationReport dependencies unavailable for restricted or unknown classification');
    }
  }
  const detail = ['reportId', 'studyRef', 'programRef', 'modelArtifactResourceId', 'restatesReportId', 'predictionMetricsJson'];
  const reports = await readType(client, 'EvaluationReport', detail, reportDetailFilter);
  if (reports.size !== metadata.size) throw new Error('Incomplete EvaluationReport inventory');
  for (const { id, p } of reports.values()) {
    if (!metadata.has(id) || typeof p.studyRef !== 'string' || !p.studyRef.trim()) {
      throw new Error('Incomplete EvaluationReport dependencies');
    }
    if (p.predictionMetricsJson !== null) {
      try {
        const parsed = JSON.parse(p.predictionMetricsJson);
        if (!parsed || typeof parsed !== 'object') throw new Error();
        p.predictionMetricsJson = parsed;
      } catch { throw new Error('Invalid EvaluationReport dependency JSON'); }
    }
  }
  data.EvaluationReport = reports;
  return data;
}

function isProtectedRoot({ type, p }) {
  switch (type) {
    case 'TradingMandate':
      return p.state !== 'Retired' || p.observedState !== 'retired' || p.desiredState !== 'retired';
    case 'PositionGroup': return p.state !== 'Closed';
    case 'Position':
      // No status column on Position. Only explicit flat, exact decimal zero is safe.
      return p.side !== 'flat' || !/^[+-]?0+(?:\.0+)?$/.test(p.quantity);
    case 'OperationalReview': return !['resolved', 'dismissed'].includes(p.status);
    case 'Study': return !['Stopped', 'Concluded'].includes(p.state);
    case 'EvaluationReport': // immutable, no retirement state
    case 'SettlementUnit': return true;
    default: return false;
  }
}

// A root can reach an event through either side of a relationship, including
// scalar history keys. Cross event boundaries only through actual dependencies,
// never through common labels, venue IDs, quantities or lifecycle states.
function protectedIds(data, neighbors) {
  const ids = new Set();
  const edges = new Map();
  const connect = (a, b) => {
    if (!b || a === b) return;
    if (!edges.has(a)) edges.set(a, new Set());
    if (!edges.has(b)) edges.set(b, new Set());
    edges.get(a).add(b);
    edges.get(b).add(a);
  };
  for (const [row, peers] of neighbors) for (const peer of peers) connect(row.id, peer.id);
  const known = new Set(Object.values(data).flatMap(rows => [...rows.keys()]));
  function collect(id, value) {
    if (typeof value === 'string') {
      if (known.has(value)) connect(id, value);
      if (/^\s*[\[{]/.test(value)) {
        try { collect(id, JSON.parse(value)); } catch { /* free-form study text */ }
      }
      for (const token of value.match(/(?:src|gov):[\w.:/-]+/g) ?? []) {
        connect(id, token);
        if (token.endsWith('.')) connect(id, token.slice(0, -1));
      }
    } else if (value && typeof value === 'object') {
      for (const [key, child] of Object.entries(value)) {
        if (known.has(key)) connect(id, key);
        collect(id, child);
      }
    }
  }
  for (const [type, rows] of Object.entries(data)) {
    if (stages.includes(type) && type !== 'Opportunity') continue;
    for (const row of rows.values()) {
      const { id, p } = row;
      if (isProtectedRoot(row)) ids.add(id);
      if (type === 'Position' && p.groupRef && !data.PositionGroup.has(p.groupRef)) ids.add(id);
      if (type === 'Opportunity' && p.mandateRef && !data.TradingMandate.has(p.mandateRef)) ids.add(id);
      for (const [key, value] of Object.entries(p)) {
        if (value == null || key === fields[type][0]) continue;
        if (/Refs?$/.test(key) || key === 'targetId') {
          for (const target of Array.isArray(value) ? value : [value]) connect(id, target);
        } else if (/Ids?$|Json$/.test(key) || ['problem', 'falsifiableHypothesis', 'acceptanceCriteria'].includes(key)) {
          collect(id, value);
        }
      }
    }
  }
  // Set iteration visits newly reached dependencies, including reverse program
  // matches and their legs, until the entire connected chain is protected.
  for (const id of ids) for (const ref of edges.get(id) ?? []) ids.add(ref);
  return ids;
}

const predictionKey = {
  Underlying: /^src:underlying:(?:nba|ncaa[mw]?|poly|polymarket|event):.+/i,
  Instrument: /^src:(?:instrument|inst):(?:nba|ncaa[mw]?|poly|polymarket|event):.+/i,
  Market: /^src:market:(?:mkt:)?(?:model:)?(?:nba|ncaa[mw]?|poly|polymarket|kalshi|sportsbook):.+/i,
  MarketRegime: /^src:regime:(?:mkt:)?(?:model:)?(?:nba|ncaa[mw]?|poly|polymarket|kalshi|sportsbook):.+/i,
  Opportunity: /^src:(?:opp|opportunity):(?:nba|ncaa[mw]?|poly|polymarket):.+/i,
  OpportunityLeg: /^src:(?:oppleg|leg):(?:nba|ncaa[mw]?|poly|polymarket):.+/i,
};

function isPrediction({ type, id, p }) {
  if (!predictionKey[type].test(id)) return false;
  switch (type) {
    case 'Underlying': return p.kind === 'world_event' && p.assetClass === 'prediction_market';
    case 'Instrument': return ['prediction_outcome', 'event_contract'].includes(p.productKind);
    case 'Market': return /^(?:src:)?(?:market:|venue:)?(?:polymarket|kalshi|sportsbook-consensus|espn-d1-model-reference)$/i.test(p.venueRef);
    case 'Opportunity': return p.executable === false && (p.paradigm === 'prediction_parity'
      || (p.paradigm == null && p.opportunityFamily === 'prediction_arb'));
    default: return true;
  }
}

// Build weakly connected components. A protected or still-live sibling blocks
// the event, as does an unrecognized child. USD quote anchors never join events.
function components(data) {
  const neighbors = new Map();
  const blocked = new Set();
  const connect = (row, type, id, required = true) => {
    const target = data[type].get(id);
    if (!target) {
      if (required) blocked.add(row);
      return;
    }
    for (const [a, b] of [[row, target], [target, row]]) {
      if (!neighbors.has(a)) neighbors.set(a, []);
      neighbors.get(a).push(b);
    }
  };
  for (const row of data.Underlying.values()) {
    for (const id of [...(row.p.mutuallyExclusiveRefs ?? []), ...(row.p.impliesRefs ?? [])]) connect(row, 'Underlying', id);
  }
  for (const row of data.Instrument.values()) {
    connect(row, 'Underlying', row.p.underlyingRef);
    const quote = data.Underlying.get(row.p.quoteUnderlyingRef);
    if (quote && isPrediction(quote)) connect(row, 'Underlying', quote.id);
    for (const id of [...(row.p.parityPeerRefs ?? []), ...(row.p.componentInstrumentRefs ?? [])]) connect(row, 'Instrument', id);
  }
  for (const row of data.Market.values()) connect(row, 'Instrument', row.p.instrumentRef);
  for (const row of data.MarketRegime.values()) connect(row, 'Market', row.p.marketRef);
  for (const row of data.OpportunityLeg.values()) {
    connect(row, 'Market', row.p.marketRef);
    connect(row, 'Opportunity', row.p.opportunityRef);
  }
  // NCAA forecasts can be legless. The NBA/NCAA projectors key the corresponding
  // opportunity and instrument by the same league, game and outcome suffix.
  for (const row of data.Opportunity.values()) {
    if (/^src:opp:(?:nba|ncaa[mw]?):/.test(row.id)) {
      connect(row, 'Instrument', row.id.replace('src:opp:', 'src:instrument:'), false);
    }
  }
  const seen = new Set();
  const groups = [];
  for (const type of stages) for (const row of data[type].values()) {
    if (seen.has(row) || !predictionKey[type].test(row.id)) continue;
    const group = new Set([row]);
    for (const member of group) {
      seen.add(member);
      for (const neighbor of neighbors.get(member) ?? []) group.add(neighbor);
    }
    if ([...group].every(r => !blocked.has(r) && isPrediction(r))) groups.push([...group]);
  }
  return { groups, neighbors };
}

function expired(group, cutoff) {
  const old = value => typeof value === 'string' && /^\d{4}-\d\d-\d\dT.*(?:Z|[+-]\d\d:\d\d)$/.test(value)
    && Date.parse(value) < cutoff;
  const underlyings = group.filter(row => row.type === 'Underlying');
  const instruments = group.filter(row => row.type === 'Instrument');
  // Expected dates, scheduled closes and observation times establish age only.
  // A disconnected opportunity, temporary halt or stale quote never proves expiry.
  if (!underlyings.length) return false;
  let dated = false;
  for (const { type, p } of group) {
    const clocks = [p.expectedResolutionAt, p['predictionSpec.closesAt'], p['eventCheckpoint.observedAt'],
      p['eventCheckpoint.knownAt'], p.eventAt, p.knownAt, p.detectedAt, p.entryAt, p.exitAt].filter(t => t != null);
    if (clocks.some(t => !old(t))) return false;
    if (clocks.length) dated = true;
    if (type === 'MarketRegime' && !old(p.eventAt)) return false;
    if (type === 'Opportunity' && !old(p.detectedAt)) return false;
    if (type === 'OpportunityLeg' && !old(p.entryAt)) return false;
  }
  if (!dated) return false;
  return underlyings.every(({ id, p }) => {
    const stage = p['eventCheckpoint.lifecycleStage'];
    const window = p['eventCheckpoint.windowRegime'];
    const observed = p['eventCheckpoint.observedAt'];
    const checkpoint = [stage, window, observed, p['eventCheckpoint.knownAt']].some(v => v != null);
    if (checkpoint && (stage !== 'settled' || !old(observed) || !['quiescent_safe', 'frozen'].includes(window))) return false;
    const contracts = instruments.filter(i => i.p.underlyingRef === id);
    if (!contracts.length) return checkpoint;
    return contracts.every(({ p: contract }) => {
      const state = contract['predictionSpec.resolutionState'];
      if (['settled', 'resolved', 'void'].includes(state)) return true;
      if (state === 'closed') return old(contract['predictionSpec.closesAt']);
      if (state != null) return false;
      return checkpoint || ['settled', 'delisted'].includes(contract.status);
    });
  });
}

const perType = fn => Object.fromEntries(stages.map(type => [type, fn(type)]));
function plan(data, cutoff, maxDelete) {
  const { groups: componentsByEvent, neighbors } = components(data);
  const protectedSet = protectedIds(data, neighbors);
  const protectedSkipped = perType(() => 0);
  const eligibleCounts = perType(() => 0);
  const candidates = perType(() => []);
  const groups = componentsByEvent.filter(group => expired(group, cutoff));
  // Stable selection across pages and repeated dry runs, independent of query order.
  for (const group of groups) group.sort((a, b) => a.id.localeCompare(b.id));
  groups.sort((a, b) => a[0].id.localeCompare(b[0].id));
  let remaining = maxDelete;
  for (const group of groups) {
    if (group.some(r => protectedSet.has(r.id))) {
      for (const r of group) protectedSkipped[r.type]++;
      continue;
    }
    for (const r of group) eligibleCounts[r.type]++;
    if (group.length > remaining) continue;
    for (const r of group) candidates[r.type].push(r.id);
    remaining -= group.length;
  }
  return { eligibleCounts, protectedSkipped, candidates };
}

async function confirmIndex(client, tx, timeoutMs) {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const status = await client.service('index_status', { id: tx.transactionId });
    if ((status?.id != null && status.id !== tx.transactionId)
        || (status?.transactionId != null && status.transactionId !== tx.transactionId)
        || (status?.source != null && status.source !== tx.source)) throw new Error('Mismatched index receipt');
    tx.state = status?.state ?? 'unknown';
    if (tx.state === 'applied') return;
    if (tx.state !== 'pending') throw new Error(tx.source + ' index state=' + tx.state);
    if (Date.now() >= deadline) throw new Error(tx.source + ' index timeout');
    await sleep(Math.min(200, deadline - Date.now()));
  }
}

// Re-read before advancing. Reinsert only confirmed, absent children in the
// local comparison so their age evidence and links remain part of the plan.
function verifyNextStage(before, after, receipt, cutoff, maxDelete) {
  for (const type of stages) {
    for (const id of receipt.candidates[type]) {
      const original = before[type].get(id);
      if (receipt.deletedCounts[type]) {
        if (after[type].has(id)) throw new Error(type + ' deletion not visible');
        after[type].set(id, original);
      } else if (!isDeepStrictEqual(after[type].get(id), original)) {
        throw new Error(type + ' changed during pruning');
      }
    }
  }
  if (!isDeepStrictEqual(plan(after, cutoff, maxDelete).candidates, receipt.candidates)) {
    throw new Error('Candidate set or protection changed during pruning');
  }
}

export async function pruneSettledPredictionObjects(opts, {
  getClient = resolveFoundryClient, nowMs = Date.now(), timeoutMs = 30_000,
} = {}) {
  const { olderThanDays, maxDelete } = limits(opts);
  const cutoff = nowMs - olderThanDays * 86_400_000;
  const receipt = {
    dryRun: opts.apply !== true, cutoff: new Date(cutoff).toISOString(), maxDelete,
    eligibleCounts: perType(() => 0), protectedSkipped: perType(() => 0), candidates: perType(() => []),
    deletedCounts: perType(() => 0), transactions: [],
  };
  try {
    let client;
    try { client = await getClient(opts, opts.principal); }
    catch { throw new Error('Cannot initialize Foundry client. Check --foundry-url and --token or --token-file'); }
    const data = await inventory(client);
    Object.assign(receipt, plan(data, cutoff, maxDelete));
    if (receipt.dryRun) return receipt;

    const pending = stages.filter(type => receipt.candidates[type].length);
    for (const type of pending) {
      const source = type + 'Source';
      const deleted = receipt.candidates[type];
      const batchId = 'prediction-prune:' + randomUUID();
      const tx = { source, batchId, state: 'submitting' };
      receipt.transactions.push(tx);
      const submitted = await client.service('submit_stream_batch', {
        source, stream: 'monday-prediction-prune', batchId, observedAt: new Date().toISOString(),
        mode: 'stream', rows: [], deleted, onRowError: 'fail',
      });
      const id = submitted?.transactionId ?? submitted?.id;
      if (typeof id !== 'string' || !id.trim()) throw new Error(source + ' missing transactionId');
      tx.transactionId = id;
      if ((submitted.id != null && submitted.id !== id) || (submitted.batchId != null && submitted.batchId !== batchId)
          || submitted.ok === false || ['failed', 'canceled'].includes(submitted.state)) {
        throw new Error(source + ' failed or mismatched submission');
      }
      tx.state = 'submitted';
      await confirmIndex(client, tx, timeoutMs);

      // Applied can still preserve a source row due to reconciliation. Verify
      // actual absence before counting deletions or moving to the next parent.
      const last = type === pending.at(-1);
      const after = last ? { [type]: await readType(client, type) } : await inventory(client);
      if (deleted.some(key => after[type].has(key))) throw new Error(source + ' deletion not visible');
      receipt.deletedCounts[type] = deleted.length;
      if (!last) verifyNextStage(data, after, receipt, cutoff, maxDelete);
    }
    return receipt;
  } catch (error) {
    error.receipt = receipt;
    throw error;
  }
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  try {
    const opts = parsePruneArgs(process.argv.slice(2));
    console.log(opts.help ? usage : JSON.stringify(await pruneSettledPredictionObjects(opts), null, 2));
  } catch (error) {
    console.error(JSON.stringify({ ...error.receipt, error: redactText(error.message) }));
    process.exitCode = 1;
  }
}
