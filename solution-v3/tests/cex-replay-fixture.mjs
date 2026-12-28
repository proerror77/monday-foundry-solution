import { createHash } from 'node:crypto';
import { buildProtectedWindowBoundaryPayload } from '../handlers/protected-window-boundary.mjs';

export const digestReplay = raw => createHash('sha256').update(raw).digest('hex');

// Synthetic protocol records only. No binary, tape or strategy performance is asserted here.
export function syntheticReplay(venue = 'bybit_linear', change = false, offsetDays = 0) {
  const suffix = offsetDays ? '-' + offsetDays : '';
  const studyId = 'gov:study:synthetic-cex-' + venue + suffix;
  const splitId = 'gov:split:synthetic-cex-' + venue + suffix;
  const datasetFamily = venue === 'bybit_linear' ? 'monday.bybit_l2_ofp.v1' : 'monday.binance_usdm_l2.v1';
  const start = Date.UTC(2026, 5, 1 + offsetDays);
  const periodFrom = new Date(start).toISOString();
  const periodTo = new Date(start + 3600_000).toISOString();
  const tapeSha256 = digestReplay('synthetic tape' + suffix);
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
    ...base, state: 'completed', hostReceiptSha256: digestReplay('synthetic receipt' + (offsetDays ? requestSha256 : '')),
    frameCount: 3, eventCount: 6, orderCount: 2, fillCount: 1, cancelCount: 1,
    minEventTsUs: payload.fromUs, maxEventTsUs: payload.fromUs + 2_000_000,
    bboTraceSha256: digestReplay('bbo' + suffix), executionEventsSha256: digestReplay('events' + suffix),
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

// Future metadata for isolated contract tests. Never presented as market evidence.
export function forwardFixture(start = Math.max(Date.UTC(2027, 0, 2), Date.now() + 86_400_000)) {
  const f = syntheticReplay('binance_usdm');
  const directive = {
    directiveId: 'gov:dir:prospective-latency', scope: f.studyPayload.datasetFamily, title: 'Latency sensitivity',
    summary: 'Change only the simulated delay.', falsifiedClaim: 'Latency is immaterial.',
    recordedAt: new Date(Date.now() - 1000).toISOString(), recordedBy: 'usr:author',
    dataClassification: f.split.dataClassification, markings: [],
  };
  const studies = [], splits = [], requests = [];
  for (const period of [0, 1]) {
    const from = start + period * (86_400_000 + 3600_000), to = from + 3600_000;
    const periodFrom = new Date(from).toISOString(), periodTo = new Date(to).toISOString();
    const studyId = 'gov:study:prospective-' + period, splitId = 'gov:split:prospective-' + period;
    const tapeSha256 = digestReplay('test tape ' + period);
    const { knownAt, ...study } = f.studyPayload;
    studies.push({
      ...study, studyId, title: 'Latency and net lift', owner: 'usr:owner', periodFrom, periodTo,
      targetMetric: 'paired_net_lift_usd', targetThreshold: 0, addressedDirectiveRefs: [directive.directiveId],
      ...(period ? { parentStudyRef: studies[0].studyId } : {}),
      budgetCapJson: '{"maxTrials":2,"replication":"forward"}',
    });
    splits.push({
      splitId, title: 'Depth slice', studyRef: studyId, datasetFamily: study.datasetFamily, role: 'inner_dev',
      rangeFrom: periodFrom, rangeTo: periodTo, frozen: true, evidenceDigest: tapeSha256,
      dataClassification: f.split.dataClassification, markings: [],
    });
    for (const guided of [false, true]) {
      const payload = { ...f.payload, schema: 'monday.cex_replay.forward_request.v1', studyId, splitId,
        fromUs: from * 1000, toUs: to * 1000, tapeSha256, latencyMs: guided ? 25 : 10 };
      const requestJson = JSON.stringify(payload);
      const requestSha256 = digestReplay(requestJson);
      const run = { type: 'ResearchRun', id: 'gov:run:' + requestSha256 };
      const approval = { run, requestSha256, engineSha256: f.request.engineSha256 };
      const forwardPermitSha256 = digestReplay('permit' + requestSha256);
      const receipt = {
        ...f.receipt, requestSha256, minEventTsUs: payload.fromUs, maxEventTsUs: payload.fromUs + 2_000_000,
        bboTraceSha256: digestReplay('inputs' + period), executionEventsSha256: digestReplay('orders' + requestSha256),
        realizedPnlUsd: guided ? '2' : '1', hostReceiptSha256: digestReplay('host' + requestSha256), forwardPermitSha256,
      };
      requests.push({
        request: { study: { type: 'Study', id: studyId }, requestJson, engineSha256: f.request.engineSha256,
          arm: guided ? 'guided' : 'unguided_control', variable: guided ? 'latencyMs' : 'baseline' },
        payload, approval, result: { ...approval, receiptJson: JSON.stringify(receipt) },
        permit: { runId: run.id, permitSha256: forwardPermitSha256 },
      });
    }
  }
  const recipe = ({ payload: { tapeSha256, ...r } }) => JSON.stringify(r);
  const precommit = {
    study: requests[0].request.study, replicationStudyId: studies[1].studyId, directiveId: directive.directiveId,
    engineSha256: f.request.engineSha256, selectionDigest: digestReplay('test selection rule'),
    controlJson: recipe(requests[0]), guidedJson: recipe(requests[1]), replicationSplitId: splits[1].splitId, splitRole: splits[0].role,
  };
  const freeze = { run: requests[1].approval.run, directiveId: directive.directiveId, replicationStudyId: studies[1].studyId };
  const review = { run: freeze.run, auditDigest: digestReplay('test audit'), permits: requests.map(r => r.permit) };
  return { studies, splits, requests, directive, precommit, freeze, review, boundary: f.boundary };
}
