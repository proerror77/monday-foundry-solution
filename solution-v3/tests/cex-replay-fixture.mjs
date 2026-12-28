import { createHash } from 'node:crypto';
import { buildProtectedWindowBoundaryPayload } from '../handlers/protected-window-boundary.mjs';

export const digestReplay = raw => createHash('sha256').update(raw).digest('hex');

// Synthetic protocol records only. No binary, tape or strategy performance is asserted here.
export function syntheticReplay(venue = 'bybit_linear', change = false) {
  const studyId = 'gov:study:synthetic-cex-' + venue;
  const splitId = 'gov:split:synthetic-cex-' + venue;
  const datasetFamily = venue === 'bybit_linear' ? 'monday.bybit_l2_ofp.v1' : 'monday.binance_usdm_l2.v1';
  const periodFrom = '2026-06-01T00:00:00.000Z';
  const periodTo = '2026-06-01T01:00:00.000Z';
  const tapeSha256 = digestReplay('synthetic tape');
  const engineSha256 = digestReplay('synthetic binary');
  const study = { type: 'Study', id: studyId };
  const studyPayload = {
    studyId, title: 'Synthetic offline CEX replay', owner: 'synthetic-author', knownAt: '2026-05-30T00:00:00.000Z',
    paradigm: 'hft_microstructure', hypothesisAxis: 'cost_decision_rule', researchAllocationMode: 'manual',
    datasetFamily, periodFrom, periodTo, problem: 'Check replay admission and receipt immutability.',
    budgetCapJson: '{"maxTrials":2}', falsifiableHypothesis: 'An invalid run must not execute.',
    acceptanceCriteria: 'Only independently approved trials can run.', targetMetric: 'synthetic_frames', targetThreshold: 1,
  };
  const split = {
    splitId, title: 'Synthetic frozen training slice', studyRef: studyId, datasetFamily, role: 'train',
    frozen: true, knownAt: periodTo, rangeFrom: periodFrom, rangeTo: periodTo, evidenceDigest: tapeSha256,
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] }, markings: [],
  };
  const boundary = buildProtectedWindowBoundaryPayload({
    datasetFamily, restrictedRefIds: ['src:split:synthetic-restricted'],
    protectedWindows: [{
      windowId: 'synthetic-reserved-time', role: 'sealed_holdout', purgeGapSeconds: 28_800,
      rangeFrom: '2026-06-20T00:00:00.000Z', rangeTo: '2026-06-21T00:00:00.000Z',
    }],
  });
  const payload = {
    schema: 'monday.cex_replay.request.v1', studyId, splitId, venue, symbol: 'BTCUSDT',
    fromUs: Date.parse(periodFrom) * 1000, toUs: Date.parse(periodTo) * 1000, tapeSha256,
    initialCashUsd: '100', tickSize: '0.10', lotSize: '0.001', minQty: '0.001',
    minNotionalUsd: '5', maxOrderNotionalUsd: '80', intervalMs: 1000, threshold: 0.3,
    latencyMs: change ? 25 : 10, formula: { Terminal: { Field: 'book_imbalance' } },
  };
  const requestJson = JSON.stringify(payload);
  const requestSha256 = digestReplay(requestJson);
  const base = { schema: 'monday.cex_replay.result.v1', requestSha256, engineSha256 };
  const receipt = {
    ...base, state: 'completed', hostReceiptSha256: digestReplay('synthetic receipt'),
    frameCount: 3, eventCount: 6, orderCount: 2, fillCount: 1, cancelCount: 1,
    minEventTsUs: payload.fromUs, maxEventTsUs: payload.fromUs + 2_000_000,
    bboTraceSha256: digestReplay('bbo'), executionEventsSha256: digestReplay('events'),
    ledgerCheckpointDigest: digestReplay('ledger'),
    cashBalanceUsd: '99.95', realizedPnlUsd: '-0.04', totalFeesUsd: '0.01', positionQty: '0',
  };
  const failure = { ...base, state: 'failed', failureCode: 'timeout' };
  const run = { type: 'ResearchRun', id: 'gov:run:' + requestSha256 };
  const approval = { run, requestSha256, engineSha256 };
  const request = {
    study, engineSha256, requestJson,
    arm: change ? 'guided' : 'unguided_control', variable: change ? 'latencyMs' : 'baseline',
  };
  const result = { ...approval, receiptJson: JSON.stringify(receipt) };
  return { run, approval, studyId, study, studyPayload, split, boundary, payload, request, receipt, failure, result };
}
