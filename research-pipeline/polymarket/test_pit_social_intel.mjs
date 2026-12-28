import assert from 'node:assert/strict';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

import {
  DEFAULT_AWESOME_TOOLS_RADAR_PATH,
  ExecutionAirgapViolationError,
  PersistenceBoundaryError,
  PitAntiLookaheadError,
  SourceAttributionError,
  assertOutsideGitRepo,
  assertPitForwardOnlyGuard,
  buildOperationalReviewPayload,
  buildPitSocialIntelBundle,
  computeExcerptDigest,
  computePolymarketV2FeeBps,
  loadAwesomeToolsRadar,
  normalizeLast30DaysPayload,
  validateSourceAttribution,
} from './pit_social_intel.mjs';
import { opportunityDomain } from '../../solution-v3/ontology/domains/opportunity.mjs';
import { OPEN_REVIEW_INTERFACE_PARAMS } from '../../solution-v3/ontology/interfaces.mjs';
import { STRUCT_TYPES } from '../../solution-v3/ontology/types.mjs';

const THIS_DIR = dirname(fileURLToPath(import.meta.url));
const CAPTURE_UTC = '2026-12-28T12:00:00.000Z';

function makeActiveMarket(overrides = {}) {
  return {
    marketId: 'poly-fed-cut-2027-q1',
    conditionId: '0x9f3b8c1d4e7a2056ab1234567890abcdef1234567890abcdef1234567890abcd',
    question: 'Will the Federal Reserve cut interest rates by 25bps in March 2027?',
    status: 'active',
    endDateUtc: '2027-03-19T18:00:00.000Z',
    resolvedAtUtc: null,
    marketAnchorProb: 0.42,
    ruleBasisRiskLevel: 'low',
    ...overrides,
  };
}

function makeAttributedEvidence() {
  const redditText = 'Fed Governor speech signals cautious patience before any March easing.';
  const xText = 'Rates desk thread: OIS curve pricing ~46% chance of 25bps cut after core PCE dip.';
  const ytText = 'Macro breakdown transcript highlighting shelter disinflation ahead of FOMC.';
  const hnText = 'Discussion comparing CME FedWatch implied odds with Polymarket March contract.';
  return [
    {
      sourceId: 'reddit:t3_fomc_01',
      platform: 'reddit',
      url: 'https://www.reddit.com/r/economics/comments/fomc01/march_fomc_cut/',
      publishedAtUtc: '2026-12-26T15:30:00.000Z',
      observedAtUtc: '2026-12-28T11:55:00.000Z',
      engagementMetric: { name: 'upvotes', value: 842 },
      excerpt: redditText,
      excerptDigest: computeExcerptDigest(redditText),
      sentimentScore: 0.35,
    },
    {
      sourceId: 'x:1998234123412',
      platform: 'x',
      url: 'https://x.com/ratesdesk/status/1998234123412',
      publishedAtUtc: '2026-12-27T18:00:00.000Z',
      observedAtUtc: '2026-12-28T11:57:00.000Z',
      engagementMetric: { name: 'likes', value: 1420 },
      excerpt: xText,
      excerptDigest: computeExcerptDigest(xText),
      impliedProb: 0.48,
    },
    {
      sourceId: 'youtube:vid_fomc_2027',
      platform: 'youtube',
      url: 'https://www.youtube.com/watch?v=fomc2027vid',
      publishedAtUtc: '2026-12-25T10:00:00.000Z',
      observedAtUtc: '2026-12-28T11:56:00.000Z',
      engagementMetric: { name: 'views', value: 45200 },
      excerpt: ytText,
      excerptDigest: computeExcerptDigest(ytText),
      sentimentScore: 0.4,
    },
    {
      sourceId: 'hn:43219876',
      platform: 'hackernews',
      url: 'https://news.ycombinator.com/item?id=43219876',
      publishedAtUtc: '2026-12-27T22:10:00.000Z',
      observedAtUtc: '2026-12-28T11:58:00.000Z',
      engagementMetric: { name: 'points', value: 315 },
      excerpt: hnText,
      excerptDigest: computeExcerptDigest(hnText),
      impliedProb: 0.47,
    },
  ];
}

test('PIT anti-lookahead guard rejects resolved, closed, past-endDate, and historical backfill attempts fail-closed', () => {
  // 0. Default wall-clock check when nowUtc is omitted: historical captureUtc MUST be rejected fail-closed!
  assert.throws(
    () => assertPitForwardOnlyGuard({
      market: makeActiveMarket(),
      captureUtc: '2025-01-01T00:00:00.000Z',
    }),
    (err) => err instanceof PitAntiLookaheadError && err.code === 'HISTORICAL_BACKFILL_FORBIDDEN',
  );
  assert.throws(
    () => assertPitForwardOnlyGuard({
      market: makeActiveMarket({ endDateUtc: '2100-01-01T00:00:00.000Z' }),
      captureUtc: '2099-01-01T00:00:00.000Z',
    }),
    (err) => err instanceof PitAntiLookaheadError && err.code === 'CLOCK_SKEW_VIOLATION',
  );

  // 1. Resolved market with resolvedAtUtc
  assert.throws(
    () => assertPitForwardOnlyGuard({
      market: makeActiveMarket({ resolvedAtUtc: '2026-12-20T00:00:00.000Z' }),
      captureUtc: CAPTURE_UTC,
      nowUtc: CAPTURE_UTC,
    }),
    (err) => err instanceof PitAntiLookaheadError && err.code === 'MARKET_ALREADY_RESOLVED',
  );

  // 2. Market status = resolved or closed
  for (const badStatus of ['resolved', 'closed', 'settled', 'proposed', 'disputed', 'void', 'paused']) {
    assert.throws(
      () => assertPitForwardOnlyGuard({
        market: makeActiveMarket({ status: badStatus }),
        captureUtc: CAPTURE_UTC,
        nowUtc: CAPTURE_UTC,
      }),
      (err) => err instanceof PitAntiLookaheadError && err.code === 'MARKET_NOT_ACTIVE',
      `expected status=${badStatus} to be rejected`,
    );
  }

  // 3. Polymarket Gamma boolean flags (closed: true / resolved: true / active: false)
  assert.throws(
    () => assertPitForwardOnlyGuard({
      market: makeActiveMarket({ closed: true }),
      captureUtc: CAPTURE_UTC,
      nowUtc: CAPTURE_UTC,
    }),
    (err) => err instanceof PitAntiLookaheadError && err.code === 'MARKET_ALREADY_RESOLVED',
  );

  // 4. endDateUtc <= captureUtc (exact equality and past)
  assert.throws(
    () => assertPitForwardOnlyGuard({
      market: makeActiveMarket({ endDateUtc: CAPTURE_UTC }),
      captureUtc: CAPTURE_UTC,
      nowUtc: CAPTURE_UTC,
    }),
    (err) => err instanceof PitAntiLookaheadError && err.code === 'MARKET_END_DATE_PASSED',
  );
  assert.throws(
    () => assertPitForwardOnlyGuard({
      market: makeActiveMarket({ endDateUtc: '2026-12-27T23:59:59.000Z' }),
      captureUtc: CAPTURE_UTC,
      nowUtc: CAPTURE_UTC,
    }),
    (err) => err instanceof PitAntiLookaheadError && err.code === 'MARKET_END_DATE_PASSED',
  );

  // 5. mode === 'historical_backfill' (and other non-forward modes)
  for (const badMode of ['historical_backfill', 'backfill', 'replay', 'historical']) {
    assert.throws(
      () => assertPitForwardOnlyGuard({
        market: makeActiveMarket(),
        captureUtc: CAPTURE_UTC,
        nowUtc: CAPTURE_UTC,
        mode: badMode,
      }),
      (err) => err instanceof PitAntiLookaheadError && err.code === 'HISTORICAL_BACKFILL_FORBIDDEN',
    );
  }

  // 6. asOfUtc < captureUtc - maxSkewSeconds (backdated asOf backfill attempt)
  assert.throws(
    () => assertPitForwardOnlyGuard({
      market: makeActiveMarket(),
      captureUtc: CAPTURE_UTC,
      nowUtc: CAPTURE_UTC,
      asOfUtc: '2026-12-28T11:50:00.000Z', // 600s behind > 300s skew
      maxSkewSeconds: 300,
    }),
    (err) => err instanceof PitAntiLookaheadError && err.code === 'AS_OF_SKEW_VIOLATION',
  );

  // 7. captureUtc trailing wall clock nowUtc beyond maxSkewSeconds
  assert.throws(
    () => assertPitForwardOnlyGuard({
      market: makeActiveMarket(),
      captureUtc: '2026-12-20T00:00:00.000Z',
      nowUtc: CAPTURE_UTC,
      maxSkewSeconds: 300,
    }),
    (err) => err instanceof PitAntiLookaheadError && err.code === 'HISTORICAL_BACKFILL_FORBIDDEN',
  );

  // 8. Cannot weaken guard via excessive maxSkewSeconds
  assert.throws(
    () => assertPitForwardOnlyGuard({
      market: makeActiveMarket(),
      captureUtc: CAPTURE_UTC,
      nowUtc: CAPTURE_UTC,
      maxSkewSeconds: 86_400 * 30,
    }),
    (err) => err instanceof PitAntiLookaheadError && err.code === 'INVALID_SKEW_BOUND',
  );

  // 9. Naive / invalid calendar timestamps rejected fail-closed
  assert.throws(
    () => assertPitForwardOnlyGuard({
      market: makeActiveMarket({ endDateUtc: '2027-02-30T00:00:00Z' }),
      captureUtc: CAPTURE_UTC,
      nowUtc: CAPTURE_UTC,
    }),
    (err) => err instanceof PitAntiLookaheadError && err.code === 'INVALID_TIMESTAMP',
  );
  assert.throws(
    () => assertPitForwardOnlyGuard({
      market: makeActiveMarket({ endDateUtc: '2027-03-19 18:00:00' }),
      captureUtc: CAPTURE_UTC,
      nowUtc: CAPTURE_UTC,
    }),
    (err) => err instanceof PitAntiLookaheadError && err.code === 'INVALID_TIMESTAMP',
  );
});

test('executable: false is strictly enforced and cannot be bypassed via options or mutation', () => {
  // Attempt via top-level executable: true
  assert.throws(
    () => buildPitSocialIntelBundle({
      market: makeActiveMarket(),
      rawEvidence: makeAttributedEvidence(),
      captureUtc: CAPTURE_UTC,
      nowUtc: CAPTURE_UTC,
      executable: true,
    }),
    (err) => err instanceof ExecutionAirgapViolationError && err.code === 'EXECUTABLE_TRUE_FORBIDDEN',
  );

  // Attempt via opportunityOptions.executable: true
  assert.throws(
    () => buildPitSocialIntelBundle({
      market: makeActiveMarket(),
      rawEvidence: makeAttributedEvidence(),
      captureUtc: CAPTURE_UTC,
      nowUtc: CAPTURE_UTC,
      opportunityOptions: { executable: true },
    }),
    (err) => err instanceof ExecutionAirgapViolationError && err.code === 'EXECUTABLE_TRUE_FORBIDDEN',
  );

  // Attempt via nested opportunityOverrides.executable: true
  assert.throws(
    () => buildPitSocialIntelBundle({
      market: makeActiveMarket(),
      rawEvidence: makeAttributedEvidence(),
      captureUtc: CAPTURE_UTC,
      nowUtc: CAPTURE_UTC,
      opportunityOptions: { opportunityOverrides: { executable: true } },
    }),
    (err) => err instanceof ExecutionAirgapViolationError && err.code === 'EXECUTABLE_TRUE_FORBIDDEN',
  );

  // Post-construction mutation attempt throws TypeError in ESM strict mode
  const bundle = buildPitSocialIntelBundle({
    market: makeActiveMarket(),
    rawEvidence: makeAttributedEvidence(),
    captureUtc: CAPTURE_UTC,
    nowUtc: CAPTURE_UTC,
    marketMicrostructure: { spreadBps: 80, depthUsd: 2500 },
  });
  assert.equal(bundle.executable, false);
  assert.equal(bundle.opportunity.executable, false);
  assert.throws(() => {
    bundle.opportunity.executable = true;
  }, TypeError);
  assert.throws(() => {
    bundle.executable = true;
  }, TypeError);
  assert.equal(bundle.opportunity.executable, false);
});

test('deterministic canonical SHA-256 evidenceDigest and immutable knownAt = captureUtc', () => {
  const evidence = makeAttributedEvidence();
  // Reversed evidence order, reordered keys, and equivalent +00:00 UTC offset must yield identical evidenceDigest.
  const reorderedEvidence = [...evidence].reverse().map((item) => ({
    excerptDigest: item.excerptDigest,
    engagementMetric: { value: item.engagementMetric.value, name: item.engagementMetric.name },
    observedAtUtc: item.observedAtUtc.replace('Z', '+00:00'),
    publishedAtUtc: item.publishedAtUtc.replace('Z', '+00:00'),
    url: item.url,
    platform: item.platform,
    sourceId: item.sourceId,
    ...(item.impliedProb !== undefined ? { impliedProb: item.impliedProb } : {}),
    ...(item.sentimentScore !== undefined ? { sentimentScore: item.sentimentScore } : {}),
  }));

  const bundleA = buildPitSocialIntelBundle({
    market: makeActiveMarket(),
    rawEvidence: evidence,
    captureUtc: CAPTURE_UTC,
    nowUtc: CAPTURE_UTC,
    marketMicrostructure: { spreadBps: 70, depthUsd: 3000 },
  });
  const bundleB = buildPitSocialIntelBundle({
    market: makeActiveMarket({ endDateUtc: '2027-03-19T18:00:00+00:00' }),
    rawEvidence: reorderedEvidence,
    captureUtc: '2026-12-28T12:00:00+00:00',
    nowUtc: CAPTURE_UTC,
    marketMicrostructure: { spreadBps: 70, depthUsd: 3000 },
  });

  assert.match(bundleA.evidenceDigest, /^[a-f0-9]{64}$/);
  assert.equal(bundleA.evidenceDigest, bundleB.evidenceDigest);
  assert.equal(bundleA.knownAt, CAPTURE_UTC);
  assert.equal(bundleA.opportunity.knownAt, CAPTURE_UTC);
  assert.equal(bundleA.opportunity.detectedAt, CAPTURE_UTC);
  assert.equal(bundleA.opportunity.evidenceDigest, bundleA.evidenceDigest);
  assert.equal(bundleA.forecastAssessment.assessedAt, CAPTURE_UTC);
  assert.equal(bundleA.forecastAssessment.pitForwardOnly, true);

  // Every citation must carry knownAt = captureUtc (NOT publishedAtUtc!) and matching evidenceDigest
  for (const c of bundleA.citations) {
    assert.equal(c.knownAt, CAPTURE_UTC);
    assert.notEqual(c.knownAt, c.publishedAtUtc);
    assert.equal(c.evidenceDigest, bundleA.evidenceDigest);
    assert.match(c.excerptDigest, /^[a-f0-9]{64}$/);
  }

  // MondayV3 Opportunity + ForecastAssessmentSpec schema invariants
  assert.equal(bundleA.opportunity.paradigm, 'prediction_parity');
  assert.ok(['multi_day', 'until_resolution'].includes(bundleA.opportunity.horizonKind));
  assert.equal(bundleA.opportunity.horizonKind, 'multi_day');
  assert.equal(bundleA.opportunity.costCoverage, 'partial');
  assert.equal(bundleA.opportunity.riskState, 'partial_cost_unverified');
  assert.equal(bundleA.forecastAssessment.recommendedExecutionTier, 'no_trade');
  assert.equal(bundleA.forecastAssessment.invalidationShockVeto, false);
  assert.equal(bundleA.operationalReview, null);

  // Rejects HFT horizonKind values for slow social intelligence
  assert.throws(
    () => buildPitSocialIntelBundle({
      market: makeActiveMarket(),
      rawEvidence: evidence,
      captureUtc: CAPTURE_UTC,
      nowUtc: CAPTURE_UTC,
      opportunityOptions: { horizonKind: 'sub_second' },
    }),
    /horizonKind must be one of multi_day, until_resolution/,
  );
});

test('inline source attribution validation rejects missing fields, future timestamps, unattributed claims, and secrets', () => {
  const validItem = makeAttributedEvidence()[0];

  // Missing URL
  assert.throws(
    () => validateSourceAttribution({ ...validItem, url: '' }, { captureUtc: CAPTURE_UTC }),
    (err) => err instanceof SourceAttributionError && err.code === 'MISSING_OR_INVALID_ATTRIBUTION',
  );

  // Disallowed URL scheme
  assert.throws(
    () => validateSourceAttribution({ ...validItem, url: 'javascript:alert(1)' }, { captureUtc: CAPTURE_UTC }),
    (err) => err instanceof SourceAttributionError && err.code === 'MISSING_OR_INVALID_ATTRIBUTION',
  );

  // Missing engagementMetric
  assert.throws(
    () => validateSourceAttribution({ ...validItem, engagementMetric: undefined }, { captureUtc: CAPTURE_UTC }),
    (err) => err instanceof SourceAttributionError && err.code === 'MISSING_OR_INVALID_ATTRIBUTION',
  );

  // Missing both excerpt and excerptDigest
  assert.throws(
    () => validateSourceAttribution(
      { ...validItem, excerpt: undefined, excerptDigest: undefined },
      { captureUtc: CAPTURE_UTC },
    ),
    (err) => err instanceof SourceAttributionError && err.code === 'MISSING_OR_INVALID_ATTRIBUTION',
  );

  // Mismatched excerptDigest vs excerpt
  assert.throws(
    () => validateSourceAttribution(
      { ...validItem, excerptDigest: '0'.repeat(64) },
      { captureUtc: CAPTURE_UTC },
    ),
    (err) => err instanceof SourceAttributionError && err.code === 'EXCERPT_DIGEST_MISMATCH',
  );

  // Future publishedAtUtc (look-ahead leak!)
  assert.throws(
    () => validateSourceAttribution(
      { ...validItem, publishedAtUtc: '2026-12-29T00:00:00.000Z' },
      { captureUtc: CAPTURE_UTC },
    ),
    (err) => err instanceof PitAntiLookaheadError && err.code === 'FUTURE_EVIDENCE_TIMESTAMP',
  );

  // Published after observed (impossible chronology)
  assert.throws(
    () => validateSourceAttribution(
      {
        ...validItem,
        publishedAtUtc: '2026-12-28T11:58:00.000Z',
        observedAtUtc: '2026-12-28T10:00:00.000Z',
      },
      { captureUtc: CAPTURE_UTC },
    ),
    (err) => err instanceof PitAntiLookaheadError && err.code === 'FUTURE_EVIDENCE_TIMESTAMP',
  );

  // Archived stale observation timestamp (backfill attempt with chronologically valid publishedAtUtc <= observedAtUtc)
  assert.throws(
    () => validateSourceAttribution(
      {
        ...validItem,
        publishedAtUtc: '2026-12-19T12:00:00.000Z',
        observedAtUtc: '2026-12-20T00:00:00.000Z',
      },
      { captureUtc: CAPTURE_UTC, maxObservationLagSeconds: 3600 },
    ),
    (err) => err instanceof PitAntiLookaheadError && err.code === 'STALE_OBSERVATION_TIMESTAMP',
  );

  // Unattributed quantitative claim referencing unknown sourceId
  assert.throws(
    () => buildPitSocialIntelBundle({
      market: makeActiveMarket(),
      rawEvidence: makeAttributedEvidence(),
      quantitativeClaims: [{ claimId: 'c1', metric: 'ois_cut_prob', value: 0.48, sourceId: 'unknown:999' }],
      captureUtc: CAPTURE_UTC,
      nowUtc: CAPTURE_UTC,
    }),
    (err) => err instanceof SourceAttributionError && err.code === 'UNATTRIBUTED_CLAIM',
  );

  // Properly attributed quantitative claim inherits full inline citation + knownAt + evidenceDigest
  const withClaim = buildPitSocialIntelBundle({
    market: makeActiveMarket(),
    rawEvidence: makeAttributedEvidence(),
    quantitativeClaims: [
      {
        claimId: 'ois-cut-prob',
        metric: 'implied_cut_prob',
        value: 0.48,
        unit: 'probability',
        sourceId: 'x:1998234123412',
      },
    ],
    captureUtc: CAPTURE_UTC,
    nowUtc: CAPTURE_UTC,
    marketMicrostructure: { spreadBps: 75, depthUsd: 4000 },
  });
  assert.equal(withClaim.quantitativeClaims.length, 1);
  assert.equal(withClaim.quantitativeClaims[0].url, 'https://x.com/ratesdesk/status/1998234123412');
  assert.equal(withClaim.quantitativeClaims[0].knownAt, CAPTURE_UTC);
  assert.equal(withClaim.quantitativeClaims[0].evidenceDigest, withClaim.evidenceDigest);

  // Secret/credential leak rejected fail-closed
  assert.throws(
    () => buildPitSocialIntelBundle({
      market: makeActiveMarket(),
      rawEvidence: [{ ...validItem, x_bearer_token: 'Bearer super-secret-token-value' }],
      captureUtc: CAPTURE_UTC,
      nowUtc: CAPTURE_UTC,
    }),
    (err) => err instanceof SourceAttributionError && err.code === 'SECRET_LEAK_DETECTED',
  );
});

test('last30days JSON output normalization works cleanly across Reddit, X, YouTube, HN, and Polymarket buckets', () => {
  const last30daysRaw = {
    topic: 'Federal Reserve March 2027 rate cut',
    generated_at: '2026-12-28T11:58:00.000Z',
    reddit: [
      {
        id: 't3_abc123',
        url: 'https://www.reddit.com/r/macro/comments/abc123/fomc/',
        created_at: '2026-12-26T10:00:00.000Z',
        upvotes: 612,
        text: 'Core services inflation cooled for a third consecutive print.',
        sentimentScore: 0.3,
      },
    ],
    twitter: [
      {
        tweet_id: 'tw_998877',
        url: 'https://x.com/macroanalyst/status/998877',
        created_at: '2026-12-27T14:00:00.000Z',
        likes: 940,
        text: 'Swaps now imply 46% odds of a 25bp cut.',
        impliedProb: 0.46,
      },
    ],
    youtube: [
      {
        video_id: 'yt_5544',
        url: 'https://www.youtube.com/watch?v=yt_5544',
        published_at: '2026-12-24T08:00:00.000Z',
        views: 120000,
        snippet: 'Powell press conference Q&A transcript review.',
        sentimentScore: 0.25,
      },
    ],
    hn: [
      {
        id: 'hn_777',
        url: 'https://news.ycombinator.com/item?id=777',
        created_at: '2026-12-27T09:00:00.000Z',
        points: 205,
        title: 'Comparing Polymarket odds with SOFR futures',
        impliedProb: 0.45,
      },
    ],
    polymarket: [
      {
        slug: 'fed-cut-march-2027',
        url: 'https://polymarket.com/event/fed-cut-march-2027',
        published_at: '2026-12-28T11:50:00.000Z',
        volume_usd: 1850000,
        text: 'Polymarket March 25bps cut YES trading at 43%, up +120bps in 24h.',
        odds: 0.43,
        oddsDeltaBps: 120,
      },
    ],
  };

  const normalized = normalizeLast30DaysPayload(last30daysRaw, { captureUtc: CAPTURE_UTC });
  assert.equal(normalized.length, 5);

  const bundle = buildPitSocialIntelBundle({
    market: makeActiveMarket(),
    rawEvidence: last30daysRaw,
    captureUtc: CAPTURE_UTC,
    nowUtc: CAPTURE_UTC,
    marketMicrostructure: { spreadBps: 60, depthUsd: 5000 },
  });
  assert.deepEqual(bundle.signalSummary.distinctPlatforms, ['hackernews', 'polymarket', 'reddit', 'x', 'youtube']);
  assert.equal(bundle.citations.length, 5);
  assert.equal(bundle.opportunity.executable, false);
});

test('Red-Team riskCritique veto and sharp social-vs-odds conflict emit valid MondayV3 OpenOperationalReview payloads', () => {
  // Case A: Adverse-selection + liquidity-trap veto (single platform + wide spread + Polymarket opposing odds)
  const vetoBundle = buildPitSocialIntelBundle({
    market: makeActiveMarket({
      marketId: 'poly-thin-event-2027',
      endDateUtc: '2026-12-30T12:00:00.000Z',
      marketAnchorProb: 0.30,
    }),
    rawEvidence: [
      {
        sourceId: 'x:echo_01',
        platform: 'x',
        url: 'https://x.com/rumor/status/1',
        publishedAtUtc: '2026-12-28T10:00:00.000Z',
        observedAtUtc: '2026-12-28T11:59:00.000Z',
        engagementMetric: { name: 'likes', value: 5000 },
        excerpt: 'Unverified viral rumor claims imminent announcement.',
        impliedProb: 0.65,
      },
      {
        sourceId: 'polymarket:clob_move',
        platform: 'polymarket',
        url: 'https://polymarket.com/event/thin-event-2027',
        publishedAtUtc: '2026-12-28T11:55:00.000Z',
        observedAtUtc: '2026-12-28T11:59:00.000Z',
        engagementMetric: { name: 'volume_usd', value: 95000 },
        excerpt: 'Polymarket YES dropped -450bps into the viral X rumor.',
        oddsDeltaBps: -450,
      },
    ],
    captureUtc: CAPTURE_UTC,
    nowUtc: CAPTURE_UTC,
    marketMicrostructure: { spreadBps: 420, depthUsd: 80 },
    redTeamInput: {
      counterThesis: 'Informed insiders are selling YES into retail X hype.',
      earlyFalsificationSignals: ['Official press desk denies rumor within 2h'],
    },
  });

  assert.equal(vetoBundle.riskCritique.vetoTriggered, true);
  assert.ok(vetoBundle.riskCritique.vetoReasons.length >= 2);
  assert.ok(vetoBundle.riskCritique.counterThesis.includes('Informed insiders'));
  assert.ok(vetoBundle.riskCritique.earlyFalsificationSignals.length >= 2);
  assert.equal(vetoBundle.forecastAssessment.invalidationShockVeto, true);
  assert.equal(vetoBundle.forecastAssessment.recommendedExecutionTier, 'blocked_by_gate');
  assert.equal(vetoBundle.opportunity.riskState, 'rejected');
  assert.equal(vetoBundle.opportunity.horizonKind, 'until_resolution');
  assert.equal(vetoBundle.opportunity.executable, false);

  // Verify OpenOperationalReview payload matches OPEN_REVIEW_INTERFACE_PARAMS strictly (additionalProperties: false)
  const review = vetoBundle.operationalReview;
  assert.ok(review);
  assert.deepEqual(Object.keys(review).sort(), ['reason', 'recommendations', 'reviewId', 'target']);
  assert.match(review.reviewId, /^gov:review:pm-pit-toxic:/);
  assert.deepEqual(review.target, { type: 'Opportunity', id: vetoBundle.opportunity.opportunityId });
  assert.ok(review.reason.includes(vetoBundle.evidenceDigest));
  assert.ok(review.reason.includes(CAPTURE_UTC));
  assert.ok(review.recommendations.includes('executable=false'));

  // Case B: No veto, but sharp conflict (>1500bps) between multi-source social consensus and market anchor still opens review
  const conflictBundle = buildPitSocialIntelBundle({
    market: makeActiveMarket({ marketAnchorProb: 0.25 }),
    rawEvidence: [
      {
        sourceId: 'reddit:conflict_1',
        platform: 'reddit',
        url: 'https://www.reddit.com/r/politics/comments/conflict1/poll/',
        publishedAtUtc: '2026-12-28T06:00:00.000Z',
        observedAtUtc: '2026-12-28T11:55:00.000Z',
        engagementMetric: { name: 'upvotes', value: 1800 },
        excerpt: 'Multiple independent regional polls put outcome near 55%.',
        impliedProb: 0.55,
      },
      {
        sourceId: 'x:conflict_2',
        platform: 'x',
        url: 'https://x.com/pollster/status/2',
        publishedAtUtc: '2026-12-28T07:00:00.000Z',
        observedAtUtc: '2026-12-28T11:56:00.000Z',
        engagementMetric: { name: 'likes', value: 2200 },
        excerpt: 'Aggregated survey model now shows 56% probability.',
        impliedProb: 0.56,
      },
      {
        sourceId: 'news:conflict_3',
        platform: 'news',
        url: 'https://apnews.com/article/conflict-poll-example',
        publishedAtUtc: '2026-12-28T08:00:00.000Z',
        observedAtUtc: '2026-12-28T11:57:00.000Z',
        engagementMetric: { name: 'shares', value: 900 },
        excerpt: 'Wire report citing polling shift toward 54%.',
        impliedProb: 0.54,
      },
    ],
    captureUtc: CAPTURE_UTC,
    nowUtc: CAPTURE_UTC,
    marketMicrostructure: { spreadBps: 70, depthUsd: 5000 },
  });

  assert.equal(conflictBundle.riskCritique.vetoTriggered, false);
  assert.equal(conflictBundle.riskCritique.sharpConflictWithMarketOdds, true);
  assert.ok(conflictBundle.riskCritique.oddsDivergenceBps >= 1500);
  assert.ok(conflictBundle.operationalReview);
  assert.match(conflictBundle.operationalReview.reviewId, /^gov:review:pm-pit-conflict:/);
  assert.deepEqual(
    Object.keys(conflictBundle.operationalReview).sort(),
    ['reason', 'recommendations', 'reviewId', 'target'],
  );

  // Helper returns null when neither veto nor sharp conflict exists
  const noReview = buildOperationalReviewPayload({
    opportunity: conflictBundle.opportunity,
    riskCritique: { ...conflictBundle.riskCritique, vetoTriggered: false, sharpConflictWithMarketOdds: false, oddsDivergenceBps: 120 },
    evidenceDigest: conflictBundle.evidenceDigest,
    knownAt: CAPTURE_UTC,
  });
  assert.equal(noReview, null);
});

test('snapshot persistence rejects git repository paths and persists idempotently outside git repos', () => {
  // Refuses writing inside git repository
  assert.throws(
    () => assertOutsideGitRepo(THIS_DIR),
    (err) => err instanceof PersistenceBoundaryError && err.code === 'GIT_REPO_PERSISTENCE_FORBIDDEN',
  );
  assert.throws(
    () => buildPitSocialIntelBundle({
      market: makeActiveMarket(),
      rawEvidence: makeAttributedEvidence(),
      captureUtc: CAPTURE_UTC,
      nowUtc: CAPTURE_UTC,
      outputDir: join(THIS_DIR, 'forbidden-snapshot-dir'),
    }),
    (err) => err instanceof PersistenceBoundaryError && err.code === 'GIT_REPO_PERSISTENCE_FORBIDDEN',
  );

  // Persists cleanly to external temp directory and is idempotent on repeat writes
  const extDir = mkdtempSync(join(tmpdir(), 'monday-pit-social-'));
  try {
    const first = buildPitSocialIntelBundle({
      market: makeActiveMarket(),
      rawEvidence: makeAttributedEvidence(),
      captureUtc: CAPTURE_UTC,
      nowUtc: CAPTURE_UTC,
      marketMicrostructure: { spreadBps: 80, depthUsd: 3000 },
      outputDir: extDir,
    });
    assert.equal(first.persistence.persisted, true);
    assert.equal(first.persistence.idempotentReuse, false);
    assert.ok(first.persistence.path.startsWith(extDir));

    const persistedDoc = JSON.parse(readFileSync(first.persistence.path, 'utf8'));
    assert.equal(persistedDoc.evidenceDigest, first.evidenceDigest);
    assert.equal(persistedDoc.knownAt, CAPTURE_UTC);
    assert.equal(persistedDoc.executable, false);
    assert.equal(persistedDoc.opportunity.executable, false);

    const second = buildPitSocialIntelBundle({
      market: makeActiveMarket(),
      rawEvidence: makeAttributedEvidence(),
      captureUtc: CAPTURE_UTC,
      nowUtc: CAPTURE_UTC,
      marketMicrostructure: { spreadBps: 80, depthUsd: 3000 },
      outputDir: extDir,
    });
    assert.equal(second.persistence.persisted, true);
    assert.equal(second.persistence.idempotentReuse, true);
    assert.equal(second.persistence.path, first.persistence.path);
  } finally {
    rmSync(extDir, { recursive: true, force: true });
  }
});

test('Polymarket V2 fee helper matches f * p * (1 - p) in bps', () => {
  assert.equal(computePolymarketV2FeeBps(0.5, 0.02), 50); // 0.02 * 0.25 * 10000 = 50 bps
  assert.equal(computePolymarketV2FeeBps(0.9, 0.02), 18); // 0.02 * 0.09 * 10000 = 18 bps
  assert.equal(computePolymarketV2FeeBps(0.1, 0.02), 18);
});

test('awesome_tools_radar.json loads cleanly, covers all 5 required categories, and enforces airgap metadata', () => {
  const radar = loadAwesomeToolsRadar(DEFAULT_AWESOME_TOOLS_RADAR_PATH);
  assert.equal(radar.schemaVersion, 'monday.polymarket.awesome_tools_radar.v1');
  assert.equal(radar.readOnlyForAgents, true);
  assert.equal(radar.executable, false);
  assert.match(radar.digest, /^[a-f0-9]{64}$/);
  assert.ok(radar.tools.length >= 25);

  const expectedCategories = [
    'data_vendors',
    'apis',
    'devig_odds_benchmarks',
    'analytics',
    'competitive_arb_tools',
  ];
  const presentCategories = new Set(radar.tools.map((t) => t.category));
  for (const cat of expectedCategories) {
    assert.ok(presentCategories.has(cat), `missing expected radar category: ${cat}`);
    const filtered = loadAwesomeToolsRadar(DEFAULT_AWESOME_TOOLS_RADAR_PATH, { category: cat });
    assert.ok(filtered.tools.length >= 5, `category ${cat} should have at least 5 curated entries`);
  }

  // Ensure URLs are cleaned (no utm_source=polymark.et noise) and required fields are populated
  for (const tool of radar.tools) {
    assert.ok(!tool.url.includes('utm_source='), `UTM parameter leaked into radar URL: ${tool.url}`);
    assert.ok(tool.relevanceToMondayV3.length >= 20);
    assert.ok(tool.airgapBoundaryNote.length >= 20);
  }
});

test('emitted Opportunity, ForecastAssessmentSpec, and OpenOperationalReview payloads conform strictly to MondayV3 schemas', () => {
  const oppEntity = opportunityDomain.types.find((t) => t.apiName === 'Opportunity');
  assert.ok(oppEntity);
  const faStruct = STRUCT_TYPES.find((s) => s.apiName === 'ForecastAssessmentSpec');
  const costStruct = STRUCT_TYPES.find((s) => s.apiName === 'ExecutionCostBreakdown');
  const moneyStruct = STRUCT_TYPES.find((s) => s.apiName === 'MoneyAmount');
  assert.ok(faStruct && costStruct && moneyStruct);

  const bundle = buildPitSocialIntelBundle({
    market: makeActiveMarket(),
    rawEvidence: makeAttributedEvidence(),
    captureUtc: CAPTURE_UTC,
    nowUtc: CAPTURE_UTC,
    marketMicrostructure: { spreadBps: 400, depthUsd: 50 },
  });

  // Every required Opportunity property must exist, and no undeclared property may be emitted.
  for (const [propName, propDef] of Object.entries(oppEntity.properties)) {
    if (propDef.required) {
      assert.ok(propName in bundle.opportunity, `Opportunity missing required property: ${propName}`);
    }
  }
  for (const key of Object.keys(bundle.opportunity)) {
    assert.ok(key in oppEntity.properties, `Opportunity emitted undeclared property: ${key}`);
  }
  assert.equal(bundle.opportunity.executable, false);

  // Required fields of MoneyAmount, ExecutionCostBreakdown, and ForecastAssessmentSpec
  for (const reqField of moneyStruct.required) {
    assert.ok(reqField in bundle.opportunity.principal, `MoneyAmount missing required field: ${reqField}`);
  }
  for (const reqField of costStruct.required) {
    assert.ok(reqField in bundle.opportunity.costBreakdown, `ExecutionCostBreakdown missing required field: ${reqField}`);
  }
  for (const reqField of faStruct.required) {
    assert.ok(reqField in bundle.opportunity.forecastAssessment, `ForecastAssessmentSpec missing required field: ${reqField}`);
  }

  // MondayV3 v3.12.0 PIT extensions parse cleanly back to canonical objects
  const parsedCitations = JSON.parse(bundle.opportunity.forecastAssessment.sourceCitationsJson);
  const parsedCritique = JSON.parse(bundle.opportunity.forecastAssessment.riskCritiqueJson);
  assert.equal(parsedCitations.length, 4);
  assert.equal(parsedCritique.vetoTriggered, true);
  assert.ok(Array.isArray(parsedCritique.earlyFalsificationSignals));
  assert.ok(parsedCritique.earlyFalsificationSignals.length >= 3);

  // OpenOperationalReview payload conforms to OPEN_REVIEW_INTERFACE_PARAMS (additionalProperties: false)
  const review = bundle.operationalReview;
  assert.ok(review);
  const allowedReviewKeys = new Set(Object.keys(OPEN_REVIEW_INTERFACE_PARAMS.properties));
  for (const reqKey of OPEN_REVIEW_INTERFACE_PARAMS.required) {
    assert.ok(reqKey in review, `OpenOperationalReview missing required param: ${reqKey}`);
  }
  for (const key of Object.keys(review)) {
    assert.ok(allowedReviewKeys.has(key), `OpenOperationalReview has disallowed param: ${key}`);
  }
  assert.match(review.reviewId, new RegExp(OPEN_REVIEW_INTERFACE_PARAMS.properties.reviewId.pattern));
  assert.ok(!/^(?:src|sync|ledger|rollup|mirror):/i.test(review.reviewId));
});
