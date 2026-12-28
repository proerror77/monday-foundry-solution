import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { sha256Canonical } from '../research-pipeline/paper_engine/nba_oag_research_sync.mjs';
import { createGuards } from '../solution-v3/handlers/guards.mjs';
import {
  NBA_SHOCK_ALL_DIRECTIVES,
  SHOCK_DISCOVERY_STUDY_ID,
  SHOCK_FALSIFICATION_DIRECTIVE_ID,
  SHOCK_TAPE_SCHEMA,
  syncShockTapeToMondayV3,
  verifyAndSummarizeShockTape,
} from '../research-pipeline/paper_engine/nba_shock_oag_sync.mjs';

function buildSignedTapeLines(events) {
  let prev = '0'.repeat(64);
  const lines = [];
  for (let i = 0; i < events.length; i += 1) {
    const ev = events[i];
    const body = {
      schema_version: SHOCK_TAPE_SCHEMA,
      execution_mode: 'SHADOW_ONLY_ZERO_REAL_MONEY',
      seq: i + 1,
      recorded_utc_ms: ev.recorded_utc_ms,
      record_type: ev.record_type,
      payload: ev.payload,
      prev_record_sha256: prev,
    };
    const record_sha256 = sha256Canonical(body);
    prev = record_sha256;
    lines.push(JSON.stringify({ ...body, record_sha256 }));
  }
  return `${lines.join('\n')}\n`;
}

test('verifyAndSummarizeShockTape validates JCS hash chain, rejects tamper, and summarizes fresh markouts', () => {
  const dir = mkdtempSync(join(tmpdir(), 'nba-shock-oag-sync-'));
  try {
    const tapePath = join(dir, 'shock_events.jsonl');
    const baseMs = Date.parse('2026-12-26T20:00:00.000Z');
    const content = buildSignedTapeLines([
      {
        recorded_utc_ms: baseMs,
        record_type: 'session_start',
        payload: {
          session_id: 'shock-sess-1',
          source_revision: '6d80dba1815301ee31c2affbd9d088063f657748',
          rapm_as_of_date: '2026-12-25',
          rapm_table_sha256: 'a'.repeat(64),
          rapm_player_count: 540,
        },
      },
      {
        recorded_utc_ms: baseMs + 10_000,
        record_type: 'breaking_injury_rapm_signal',
        payload: {
          event: { player_norm: 'luka doncic', team_abbr: 'DAL', status: 'out' },
          repricing_decision: { verdict: 'actionable_shadow_snipe', beneficiary_team: 'LAL' },
        },
      },
      {
        recorded_utc_ms: baseMs + 20_000,
        record_type: 'breaking_injury_rapm_signal',
        payload: {
          event: { player_norm: 'jayson tatum', team_abbr: 'BOS', status: 'out' },
          repricing_decision: { verdict: 'overshoot_blocked', beneficiary_team: 'NYK' },
        },
      },
      {
        recorded_utc_ms: baseMs + 30_000,
        record_type: 'cross_venue_shock',
        payload: {
          event_id: 'shock:nba-dal-lal:LAL:1798315230000',
          verdict: 'actionable_shadow_snipe',
        },
      },
      {
        recorded_utc_ms: baseMs + 190_000,
        record_type: 'markout_sample',
        payload: {
          parent_event_id: `injury:luka doncic:DAL:${baseMs + 10_000}`,
          horizon_secs: 180,
          poly_quote_fresh: true,
          kalshi_quote_fresh: true,
          net_markout_bps_vs_poly_mid: 240.5,
          gross_markout_bps_vs_kalshi: 310.0,
        },
      },
      {
        recorded_utc_ms: baseMs + 210_000,
        record_type: 'markout_sample',
        payload: {
          parent_event_id: 'shock:nba-dal-lal:LAL:1798315230000',
          horizon_secs: 180,
          poly_quote_fresh: false,
          kalshi_quote_fresh: true,
          net_markout_bps_vs_poly_mid: -999.0,
          gross_markout_bps_vs_kalshi: 150.0,
        },
      },
    ]);
    writeFileSync(tapePath, content, 'utf8');

    const summary = verifyAndSummarizeShockTape(tapePath);
    assert.equal(summary.record_count, 6);
    assert.equal(summary.session_count, 1);
    assert.equal(summary.breaking_injury_signals, 2);
    assert.equal(summary.actionable_injury_snipes, 1);
    assert.equal(summary.overshoot_blocked_injuries, 1);
    assert.equal(summary.cross_venue_shocks, 1);
    assert.equal(summary.actionable_cross_venue_snipes, 1);
    assert.equal(summary.evaluation_status, 'observing_accumulating_samples');
    assert.equal(summary.falsified, null);
    assert.equal(summary.horizons['180s'].total_samples, 2);
    assert.equal(summary.horizons['180s'].fresh_poly_samples, 1);
    assert.equal(summary.horizons['180s'].actionable_samples, 1);
    assert.equal(summary.horizons['180s'].actionable_mean_net_poly_bps, 240.5);
    assert.equal(summary.horizons['180s'].mean_gross_kalshi_bps, 230);

    // Tamper check must fail closed
    const tampered = content.replace('240.5', '241.5');
    const tamperPath = join(dir, 'tampered.jsonl');
    writeFileSync(tamperPath, tampered, 'utf8');
    assert.throws(() => verifyAndSummarizeShockTape(tamperPath), /record_sha256 mismatch/);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('syncShockTapeToMondayV3 emits falsification directive only when >=20 actionable snipes prove negative +180s CI, and syncs idempotently', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'nba-shock-oag-falsify-'));
  try {
    const tapePath = join(dir, 'negative_tape.jsonl');
    const baseMs = Date.parse('2026-12-26T20:00:00.000Z');
    const events = [
      {
        recorded_utc_ms: baseMs,
        record_type: 'session_start',
        payload: { session_id: 's-neg', rapm_table_sha256: 'c'.repeat(64) },
      },
    ];
    for (let i = 0; i < 20; i += 1) {
      const evId = `shock:game-${i}:LAL:${baseMs + i * 1000}`;
      events.push({
        recorded_utc_ms: baseMs + 1000 + i * 1000,
        record_type: 'cross_venue_shock',
        payload: { event_id: evId, verdict: 'actionable_shadow_snipe' },
      });
      events.push({
        recorded_utc_ms: baseMs + 200_000 + i * 1000,
        record_type: 'markout_sample',
        payload: {
          parent_event_id: evId,
          horizon_secs: 180,
          poly_quote_fresh: true,
          kalshi_quote_fresh: true,
          net_markout_bps_vs_poly_mid: -120 - (i % 5) * 10,
          gross_markout_bps_vs_kalshi: -40,
        },
      });
    }
    writeFileSync(tapePath, buildSignedTapeLines(events), 'utf8');

    const dry = await syncShockTapeToMondayV3({
      tapePath,
      dryRun: true,
      autoEmitFalsificationDirective: true,
      nowIso: '2026-12-26T23:00:00.000Z',
    });
    assert.equal(dry.ok, true);
    assert.equal(dry.summary.evaluation_status, 'falsified_negative_180s_markout');
    assert.equal(dry.summary.falsified, true);
    assert.deepEqual(dry.studyPayload.addressedDirectiveRefs, [...NBA_SHOCK_ALL_DIRECTIVES]);
    assert.equal(dry.falsificationDirective?.directiveId, SHOCK_FALSIFICATION_DIRECTIVE_ID);
    assert.ok(dry.evaluationReportRow?.key.startsWith('src:eval:nba-subsecond-shock:'));
    assert.ok(!dry.falsificationDirective.falsifiedClaim.includes(dry.evaluationReportRow.key));
    assert.ok(dry.falsificationDirective.falsifiedClaim.includes(`evidence=${dry.summary.summary_sha256.slice(0, 12)}`));

    // Regression: real MondayV3 CanCreateLearningDirective guard must accept the unmarked
    // falsification directive when the live Study has no datasetFamily or boundary_projection.
    const guards = createGuards();
    const guardObjects = {
      async query({ type }) {
        if (type === 'Study') {
          return { items: [{ ref: { type: 'Study', id: dry.studyPayload.studyId }, properties: dry.studyPayload }] };
        }
        if (type === 'EvaluationReport') {
          return {
            items: [{
              ref: { type: 'EvaluationReport', id: dry.evaluationReportRow.key },
              properties: dry.evaluationReportRow.properties,
            }],
          };
        }
        return { items: [] };
      },
    };
    assert.equal(
      await guards.CanCreateLearningDirective(dry.falsificationDirective, { objects: guardObjects }),
      true,
    );

    // Duplicate +180s markout records for a single parent event must NOT inflate independent n to >=20
    const dupPath = join(dir, 'dup_single_parent.jsonl');
    const dupEvents = [
      { recorded_utc_ms: baseMs, record_type: 'session_start', payload: { session_id: 's-dup' } },
      {
        recorded_utc_ms: baseMs + 1000,
        record_type: 'cross_venue_shock',
        payload: { event_id: 'shock:single-parent:LAL:1', verdict: 'actionable_shadow_snipe' },
      },
    ];
    for (let i = 0; i < 25; i += 1) {
      dupEvents.push({
        recorded_utc_ms: baseMs + 200_000 + i * 100,
        record_type: 'markout_sample',
        payload: {
          parent_event_id: 'shock:single-parent:LAL:1',
          horizon_secs: 180,
          poly_quote_fresh: true,
          kalshi_quote_fresh: true,
          net_markout_bps_vs_poly_mid: -200,
          gross_markout_bps_vs_kalshi: -50,
        },
      });
    }
    writeFileSync(dupPath, buildSignedTapeLines(dupEvents), 'utf8');
    const dupSummary = verifyAndSummarizeShockTape(dupPath);
    assert.equal(dupSummary.horizons['180s'].actionable_samples, 1);
    assert.equal(dupSummary.evaluation_status, 'observing_accumulating_samples');
    assert.equal(dupSummary.falsified, null);

    const calls = [];
    const mockFetch = async (url, init) => {
      const body = JSON.parse(init.body);
      calls.push({ url, body });
      if (url.endsWith('/ontology/query')) {
        return new Response(JSON.stringify({ items: [] }), { status: 200 });
      }
      if (url.endsWith('/ontology/services/submit_stream_batch')) {
        return new Response(JSON.stringify({ id: 'tx-eval-1', state: 'applied' }), { status: 200 });
      }
      if (url.endsWith('/ontology/actions')) {
        return new Response(JSON.stringify({ ok: true, action: body.action }), { status: 200 });
      }
      if (url.endsWith('/ontology/functions')) {
        return new Response(JSON.stringify({ result: { summary: { totalShockOpportunities: 20 } } }), { status: 200 });
      }
      return new Response(JSON.stringify({ error: 'unexpected' }), { status: 404 });
    };

    const live = await syncShockTapeToMondayV3(
      {
        tapePath,
        foundryUrl: 'http://127.0.0.1:4780',
        token: 'test-token',
        autoEmitFalsificationDirective: true,
        nowIso: '2026-12-26T23:00:00.000Z',
      },
      { fetchImpl: mockFetch },
    );
    assert.equal(live.ok, true);
    assert.equal(live.studyId, SHOCK_DISCOVERY_STUDY_ID);
    assert.equal(live.studyAction, 'created');
    assert.equal(live.evaluationReportAction, 'submitted');
    assert.equal(live.directiveAction, 'created');
    const actionsCalled = calls.filter((c) => c.url.endsWith('/ontology/actions')).map((c) => c.body.action);
    assert.deepEqual(actionsCalled, ['CreateStudy', 'CreateLearningDirective', 'RelateV3DomainRecords', 'RelateV3DomainRecords']);
    const relatePayloads = calls
      .filter((c) => c.url.endsWith('/ontology/actions') && c.body.action === 'RelateV3DomainRecords')
      .map((c) => c.body.input.objectTypes);
    assert.deepEqual(relatePayloads, [['Study'], ['EvaluationReport']]);
    const batchesSubmitted = calls
      .filter((c) => c.url.endsWith('/ontology/services/submit_stream_batch'))
      .map((c) => c.body.source);
    assert.deepEqual(batchesSubmitted, ['EvaluationReportSource']);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});
