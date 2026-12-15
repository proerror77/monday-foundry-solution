#!/usr/bin/env node
// Idempotent registration of LD-RSI-R7-01, LD-RSI-R8-01, and Strategy B v2
// (Strategy -> StrategyProposal -> StrategyVersion -> ValidationProtocol -> StrategyValidation [Submitted])
// on unified MDN Foundry (http://127.0.0.1:4780, --org monday --ontology MondayV2).
import { readFileSync } from 'node:fs';
import { codeDigest, frozenRunner, modelDigest, parameterDigest, protocol, protocolId, validationId,
  versionId, windowFrom, windowTo } from './paper_engine/strategy_b_v2.mjs';

frozenRunner(); // Verify the registered source before any write.
import { unifiedClient } from '../solution-v2/integrations/foundry-target.mjs';

const cfg = `${process.env.HOME}/.config/monday`;
const baseUrl = process.env.FOUNDRY_URL || 'http://127.0.0.1:4780';
const organization = process.env.FOUNDRY_ORG || 'monday';
const ontology = process.env.FOUNDRY_ONTOLOGY || 'MondayV2';

const op = unifiedClient({
  baseUrl,
  token: readFileSync(process.env.FOUNDRY_TOKEN_FILE || `${cfg}/foundry-operator.token`, 'utf8').trim(),
  organization,
  ontology,
});
const ev = unifiedClient({
  baseUrl,
  token: readFileSync(`${cfg}/foundry-evaluator.token`, 'utf8').trim(),
  organization,
  ontology,
});

async function ensure(client, type, where, action, input) {
  const found = (await client.query({ type, where })).items ?? [];
  if (found.length > 0) {
    console.log('EXISTS:', type, JSON.stringify(where));
    return found[0];
  }
  const res = await client.apply(action, input);
  console.log('CREATED:', action, JSON.stringify(where));
  return res;
}

await ensure(ev, 'LearningDirective', { directiveId: 'LD-RSI-R7-01' }, 'RecordLearningDirective', {
  directiveId: 'LD-RSI-R7-01',
  title: 'Deep-Wick Long-Only Requires Cross-Market Waterfall Breaker, Catastrophic Tail Stop, and Anti-Drift Rolling Quantile',
  status: 'active',
  scope: 'crypto_perps:vip0:deep_wick:long_only',
  summary: 'Never deploy un-protected NO-SL deep-wick catching or static scalar GBDT score thresholds. Systemic waterfalls (e.g., 2026-12-04 -15% crash) require a causal cross-market waterfall circuit breaker (cb_moderate 60m cooldown), a wide catastrophic tail stop (-8%/-10%, never tight -2.5%/-4%), and a trailing causal rolling quantile threshold (rolling_q50) instead of a static scalar thr50. 2026-12-01..07 is permanently burned as a holdout.',
  falsifiedClaim: 'Un-protected NO-SL bps_200 long-only wick catching with a static scalar GBDT threshold survives systemic multi-coin waterfalls without tail drawdown.',
  findingRefs: ['src:finding-rsi-r7-sealed-holdout-1207-20261207'],
  evidenceRefs: ['src:ev-rsi-r7-sealed-holdout-1207-20261207'],
  recordedAt: '2026-12-07T22:00:00.000Z',
  recordedBy: 'evaluator',
  markings: ['SEALED_HOLDOUT'],
});

await ensure(ev, 'LearningDirective', { directiveId: 'LD-RSI-R8-01' }, 'RecordLearningDirective', {
  directiveId: 'LD-RSI-R8-01',
  title: 'Pooled Multi-Depth Long-Only GBDT + cb_moderate + -8% Catastrophic SL + rolling_q50 Passed 3-Window Hardening',
  status: 'active',
  scope: 'crypto_perps:vip0:deep_wick:bps_200:long_only',
  summary: 'Pooled bps_120+160+200 Long-Only LightGBM training (~4.5k events with depth_bps feature) plus cb_moderate cross-market 60m waterfall breaker, -800 bps catastrophic tail stop, and rolling_q50 passed val, test (+4.02%, Sh +4.54, DD 1.43%, daily p=0.0445), and Dec 1-7 waterfall stress (+3.71%, DD 1.49%, blocking 88.7% of Dec 4 knives). Enforce bps_200__long_only standalone; all new holdout verification must be >= 2026-12-08T00:00:00Z.',
  falsifiedClaim: 'Single-depth bps_200 GBDT training (~679 events) generalizes as reliably as pooled multi-depth training with causal waterfall protection.',
  findingRefs: ['src:finding-rsi-r8-hardened-wick-20261208'],
  evidenceRefs: ['src:ev-rsi-r8-hardened-wick-20261208'],
  recordedAt: '2026-12-08T00:00:00.000Z',
  recordedBy: 'evaluator',
  markings: ['FOLD_VALIDATION'],
});

await ensure(op, 'Strategy', { strategyId: 'strat:bybit-deep-wick-long-only' }, 'RegisterStrategy', {
  strategyId: 'strat:bybit-deep-wick-long-only',
  title: 'Bybit VIP0 Deep-Wick Long-Only Mean Reversion (Strategy B)',
  objective: 'Capture -200 bps single-minute liquidation/flash wicks on 36 liquid Bybit USDT perpetuals via passive maker entry and passive reversion TP net of VIP0 fees, protected by causal cross-market waterfall circuit breaker and catastrophic tail stop.',
  methodCategory: 'tabular_gbdt_passive_maker_reversion',
  markets: 'bybit:usdt-perps:Established_All_36',
  owner: 'Q-1',
});

await ensure(op, 'StrategyProposal', { proposalId: 'prop:strategy-b-gbdt-v2' }, 'RegisterStrategyProposal', {
  proposalId: 'prop:strategy-b-gbdt-v2',
  title: 'Strategy B v2 Hardened bps_200__long_only Paper Validation Proposal',
  studyRefs: ['src:exp-rsi-r8-hardened-wick-20261208'],
  findingRefs: ['src:finding-rsi-r8-hardened-wick-20261208'],
  evidenceRefs: ['src:ev-rsi-r8-hardened-wick-20261208'],
  objective: 'Advance hardened strategy_b_gbdt_v2 into 7-day forward Paper validation (>=2026-12-08) on bybit-100usd-paper-tokyo.',
  status: 'accepted',
});

await ensure(op, 'StrategyVersion', { versionId }, 'RegisterStrategyVersion', {
  versionId,
  title: 'strategy_b_gbdt_v2 (bps_200__long_only + cb_moderate + -8% SL + rolling_q50)',
  strategy: { type: 'Strategy', id: 'strat:bybit-deep-wick-long-only' },
  proposalRef: 'prop:strategy-b-gbdt-v2',
  codeDigest,
  modelDigest,
  parameterDigest,
  scope: 'bybit:usdt-perps:Established_All_36:bps_200__long_only:1x',
  evidenceRefs: ['src:ev-rsi-r8-hardened-wick-20261208', 'src:ev-rsi-r6-l2-execution-audit-20261207'],
});

await ensure(ev, 'ValidationProtocol', { protocolId }, 'RegisterValidationProtocol', protocol);

await ensure(op, 'StrategyValidation', { validationId }, 'SubmitStrategyValidation', {
  validationId,
  title: 'Strategy B v2 7-Day Live Forward Paper Validation (>=2026-12-08)',
  version: { type: 'StrategyVersion', id: versionId },
  protocol: { type: 'ValidationProtocol', id: protocolId },
  proposalRef: 'prop:strategy-b-gbdt-v2',
  environment: 'paper:bybit-100usd-paper-tokyo',
  windowFrom,
  windowTo,
});

const svVal = (await ev.query({ type: 'StrategyValidation', where: { validationId } })).items[0];
const cur = svVal?.properties?.state;
console.log('StrategyValidation current state:', cur);
console.log('Registration complete.');
