// Authoritative MondayV3 Ontology vs. Research ETL Storage Boundary for Shadow/Paper Runners.
//
// Architectural Contract:
//   - Live MondayV3 Ontology stores ONLY real accounts/balances/positions, formal TradingMandates,
//     and formally promoted research conclusions.
//   - Simulated Shadow/Paper accounts (`MarginAccountSource`, `BalanceSource`, `PortfolioSource`),
//     shadow probing mandates (`TradingMandateSource` with `environment === "shadow"`), simulated
//     telemetry (`ExecutionTelemetrySource`), and paper fills (`ExecutionReceiptSource`) belong in
//     append-only Research ETL storage (`evidence/local/shadow-etl/`), NEVER written into live
//     MondayV3 Ontology via `submit_stream_batch`.
import { createHash } from 'node:crypto';
import { appendFileSync, mkdirSync, writeFileSync } from 'node:fs';
import { dirname, join, resolve } from 'node:path';

export const SHADOW_ETL_SCHEMA_VERSION = 'monday.shadow_etl_snapshot.v1';

export const SIMULATED_ONTOLOGY_FORBIDDEN_SOURCES = Object.freeze([
  'MarginAccountSource',
  'BalanceSource',
  'PortfolioSource',
  'TradingMandateSource',
  'ExecutionTelemetrySource',
  'ExecutionReceiptSource',
  'PlaybookProgramSource',
]);

const FORBIDDEN_SET = new Set(SIMULATED_ONTOLOGY_FORBIDDEN_SOURCES);

function sha256Json(value) {
  return createHash('sha256').update(JSON.stringify(value)).digest('hex');
}

export function partitionShadowBatchesByStorageBoundary(built) {
  const ordered = Array.isArray(built?.orderedBatches) ? built.orderedBatches : [];
  const etlBatches = [];
  const blockedOntologySources = [];

  for (const [source, rows] of ordered) {
    if (!Array.isArray(rows) || rows.length === 0) continue;
    etlBatches.push([source, rows]);
    if (FORBIDDEN_SET.has(source)) {
      blockedOntologySources.push({ source, count: rows.length });
    }
  }

  return {
    etlBatches,
    blockedOntologySources,
    timeSeriesPoints: Array.isArray(built?.timeSeriesPoints) ? built.timeSeriesPoints : [],
  };
}

export function assertShadowOntologyWriteBlocked(built, { sink = 'research-etl', stream = 'unknown-shadow' } = {}) {
  if (sink === 'research-etl') {
    return;
  }
  const { blockedOntologySources } = partitionShadowBatchesByStorageBoundary(built);
  if (sink === 'ontology-v3' || blockedOntologySources.length > 0) {
    const names = blockedOntologySources.map((b) => `${b.source}(${b.count})`).join(', ') || 'shadow_batches';
    throw new Error(
      `Ontology storage boundary violation [${stream}]: refusing to write simulated shadow records [${names}] into live MondayV3 Ontology; use research-etl sink`,
    );
  }
}

export function resolveShadowSinkMode(argv = process.argv.slice(2), env = process.env) {
  const sinkArg = argv.find((a) => a.startsWith('--sink='));
  const sink = (sinkArg ? sinkArg.slice('--sink='.length) : (env.SHADOW_SINK || 'research-etl')).trim();
  const outArg = argv.find((a) => a.startsWith('--etl-dir='));
  const etlDir = resolve(
    outArg ? outArg.slice('--etl-dir='.length) : (env.SHADOW_ETL_DIR || 'evidence/local/shadow-etl'),
  );
  return { sink, etlDir };
}

export function writeShadowResearchEtlSnapshot(built, { stream, etlDir, host = null } = {}) {
  if (!stream || typeof stream !== 'string') {
    throw new Error('writeShadowResearchEtlSnapshot requires a non-empty stream name');
  }
  const baseDir = resolve(etlDir || 'evidence/local/shadow-etl');
  const streamDir = join(baseDir, stream);
  mkdirSync(streamDir, { recursive: true });

  const { etlBatches, blockedOntologySources, timeSeriesPoints } =
    partitionShadowBatchesByStorageBoundary(built);

  const nowIso = built?.nowIso || new Date().toISOString();
  const recordBody = {
    schemaVersion: SHADOW_ETL_SCHEMA_VERSION,
    stream,
    host,
    recordedAt: nowIso,
    sourceUpdatedAt: built?.updatedAt ?? null,
    ontologyVersionTarget: built?.ontologyVersion ?? null,
    programId: built?.programId ?? null,
    receiptId: built?.receiptId ?? null,
    ontologyWriteBlocked: true,
    redirectedSources: blockedOntologySources,
    batches: Object.fromEntries(etlBatches),
    timeSeriesPoints,
  };
  const snapshotDigest = sha256Json(recordBody);
  const record = { ...recordBody, snapshotDigest };

  const snapshotPath = join(streamDir, `snapshot-${snapshotDigest.slice(0, 16)}.json`);
  const ledgerPath = join(streamDir, 'snapshots.jsonl');
  mkdirSync(dirname(snapshotPath), { recursive: true });
  writeFileSync(snapshotPath, `${JSON.stringify(record, null, 2)}\n`, 'utf8');
  appendFileSync(ledgerPath, `${JSON.stringify({ recordedAt: nowIso, snapshotDigest, receiptId: record.receiptId })}\n`, 'utf8');

  return {
    ok: true,
    sink: 'research-etl',
    ontologyWriteBlocked: true,
    stream,
    snapshotDigest,
    snapshotPath,
    ledgerPath,
    redirectedSourceCount: blockedOntologySources.length,
    totalRows: etlBatches.reduce((acc, [, rows]) => acc + rows.length, 0),
    timeSeriesPointCount: timeSeriesPoints.length,
  };
}
