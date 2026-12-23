import assert from 'node:assert/strict';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { Ontology, parseOntologySql } from '@mdn-foundry/engine/packages/ontology/model.js';

import {
  buildOagPayloadsFromBacktestReport,
  NBA_V3_LEARNING_DIRECTIVES,
  NBA_V3_STUDIES,
  seedNbaOagResearch,
} from '../research-pipeline/paper_engine/nba_oag_research_sync.mjs';
import { document } from '../solution-v3/ontology/index.mjs';
import { queries } from '../solution-v3/package/implementation.mjs';

const model = new Ontology(document);

test('NBA OAG LearningDirectives and Studies conform strictly to MondayV3 action schemas and SQL parses cleanly', () => {
  const createDirAction = model.action('CreateLearningDirective');
  const createStudyAction = model.action('CreateStudy');
  assert.ok(createDirAction);
  assert.ok(createStudyAction);

  const dirReq = new Set(createDirAction.parameters.required);
  for (const dir of NBA_V3_LEARNING_DIRECTIVES) {
    assert.match(dir.directiveId, /^gov:dir:/);
    for (const req of dirReq) {
      assert.notEqual(dir[req], undefined, `Directive ${dir.directiveId} missing required field ${req}`);
    }
    assert.deepEqual(dir.markings, dir.dataClassification.compartments);
  }

  const studyReq = new Set(createStudyAction.parameters.required);
  const allDirIds = new Set(NBA_V3_LEARNING_DIRECTIVES.map((d) => d.directiveId));
  for (const study of NBA_V3_STUDIES) {
    assert.match(study.studyId, /^gov:study:/);
    for (const req of studyReq) {
      assert.notEqual(study[req], undefined, `Study ${study.studyId} missing required field ${req}`);
    }
    for (const refId of study.addressedDirectiveRefs || []) {
      assert.ok(allDirIds.has(refId), `Study ${study.studyId} references unknown directive ${refId}`);
    }
  }
  assert.equal(NBA_V3_STUDIES.length, 2, 'Default public seed must contain only completed falsification studies');

  const sqlFn = document.functionTypes.find((f) => f.apiName === 'QueryActiveLearningDirectives');
  assert.ok(sqlFn);
  const parsed = parseOntologySql(sqlFn.implementation.sql, model);
  assert.deepEqual(parsed.objectTypes, ['LearningDirective']);
});

test('InspectPredictionResearchDirectives enforces PIT regime filtering, surfaces falsified directives, and flags non-compliant studies/programs', async () => {
  const asOf = '2026-12-23T21:00:00.000Z';
  const records = {
    LearningDirective: [
      ...NBA_V3_LEARNING_DIRECTIVES.map((d) => ({
        ref: { type: 'LearningDirective', id: d.directiveId },
        properties: { ...d, status: 'active' },
      })),
      {
        ref: { type: 'LearningDirective', id: 'gov:dir:sealed-only-holdout' },
        properties: {
          directiveId: 'gov:dir:sealed-only-holdout',
          title: 'Sealed holdout internal note',
          scope: 'prediction_market:nba',
          status: 'active',
          markings: ['SEALED_HOLDOUT'],
        },
      },
      {
        ref: { type: 'LearningDirective', id: 'gov:dir:crypto-perp-10s' },
        properties: {
          directiveId: 'gov:dir:crypto-perp-10s',
          title: 'Crypto perp 10s taker falsified',
          scope: 'crypto_perps:vip0:10s',
          status: 'active',
          markings: [],
        },
      },
    ],
    Study: [
      {
        ref: { type: 'Study', id: 'gov:study:nba-compliant-active-test' },
        properties: {
          studyId: 'gov:study:nba-compliant-active-test',
          title: 'NBA compliant active test study',
          state: 'Proposed',
          owner: 'research-agent',
          problem: 'Test prediction study addressing all active directives',
          targetMetric: 'oos_net_bps',
          targetThreshold: 75,
          addressedDirectiveRefs: NBA_V3_LEARNING_DIRECTIVES.map((d) => d.directiveId),
        },
      },
      {
        ref: { type: 'Study', id: 'gov:study:nba-stale-uncompliant' },
        properties: {
          studyId: 'gov:study:nba-stale-uncompliant',
          title: 'NBA naive halftime taker retry',
          state: 'Planning',
          owner: 'research-agent',
          problem: 'Try halftime Stern taker again',
          targetMetric: 'net_bps',
          targetThreshold: 50,
          addressedDirectiveRefs: ['gov:dir:polymarket-v2-taker-fee-dominates-quiet-1c-nba-spread'],
        },
      },
      {
        ref: { type: 'Study', id: 'gov:study:nba-pregame-t3m-parity-2026q4' },
        properties: { ...NBA_V3_STUDIES[0], state: 'Concluded' },
      },
    ],
    PlaybookProgram: [
      {
        ref: { type: 'PlaybookProgram', id: 'src:program:nba-cross-market-l2-v1:2026-12' },
        properties: {
          programId: 'src:program:nba-cross-market-l2-v1:2026-12',
          title: 'NBA Cross-Market Weak-Signal L2',
          archetype: 'ContinuousQuoting',
          paradigm: 'prediction_parity',
          addressedDirectiveRefs: NBA_V3_LEARNING_DIRECTIVES.map((d) => d.directiveId),
        },
      },
    ],
    Instrument: [
      {
        ref: { type: 'Instrument', id: 'src:instrument:nba:2026-12-23:OKC-NOP:OKC' },
        properties: { productKind: 'prediction_outcome' },
      },
    ],
    Market: [
      {
        ref: { type: 'Market', id: 'src:market:polymarket:nba-okc-nop:OKC' },
        properties: { instrumentRef: 'src:instrument:nba:2026-12-23:OKC-NOP:OKC', status: 'trading' },
      },
    ],
    MarketRegime: [
      {
        ref: { type: 'MarketRegime', id: 'src:regime:okc:past' },
        properties: {
          marketRef: 'src:market:polymarket:nba-okc-nop:OKC',
          eventAt: '2026-12-23T20:55:00.000Z',
          knownAt: '2026-12-23T20:55:00.000Z',
          regimeState: 'toxic_flow_spike',
        },
      },
      {
        ref: { type: 'MarketRegime', id: 'src:regime:okc:future' },
        properties: {
          marketRef: 'src:market:polymarket:nba-okc-nop:OKC',
          eventAt: '2026-12-23T21:05:00.000Z',
          knownAt: '2026-12-23T21:05:00.000Z',
          regimeState: 'normal',
        },
      },
    ],
  };

  const objects = {
    query: async ({ type }) => ({ items: records[type] ?? [] }),
  };

  const out = await queries.InspectPredictionResearchDirectives({ asOf }, { objects });
  assert.equal(out.activePredictionDirectiveCount, 5);
  assert.equal(out.governanceAirgapExecutable, false);
  assert.equal(out.predictionRegimeSummary.scannedPredictionMarketCount, 1);
  assert.equal(out.predictionRegimeSummary.toxic_flow_spike, 1, 'Future normal regime must be excluded by PIT asOf');
  assert.equal(out.predictionRegimeSummary.inPlayScoreOnlyTakerBlocked, true);

  assert.equal(out.nonCompliantStudyCount, 1);
  const badStudy = out.studies.find((s) => s.studyId === 'gov:study:nba-stale-uncompliant');
  assert.equal(badStudy.compliant, false);
  assert.equal(badStudy.missingDirectiveIds.length, 4);

  const concludedStudy = out.studies.find((s) => s.studyId === 'gov:study:nba-pregame-t3m-parity-2026q4');
  assert.equal(concludedStudy.compliant, true, 'Concluded historical study should not fail active compliance check');

  assert.equal(out.nonCompliantProgramCount, 0);
});

test('seedNbaOagResearch supports report ingestion, dry-run, and idempotent live Foundry seeding with readback', async () => {
  const dir = mkdtempSync(join(tmpdir(), 'nba-oag-test-'));
  try {
    const reportPath = join(dir, 'report.json');
    writeFileSync(
      reportPath,
      JSON.stringify({
        mode: 'kalshi_inplay_falsification',
        date_range: ['2026-11-01', '2026-12-22'],
        games_matched: 347,
        halftime_calibration: { n_games: 337 },
        falsified: true,
        falsified_claim: 'Pure-score Stern halftime taker clears ask + fee',
      }),
    );

    const parsed = buildOagPayloadsFromBacktestReport(JSON.parse(JSON.stringify({
      mode: 'kalshi_inplay_falsification',
      date_range: ['2026-11-01', '2026-12-22'],
      games_matched: 347,
      falsified: true,
    })));
    assert.match(parsed.evidenceDigest, /^[a-f0-9]{64}$/);
    assert.ok(parsed.directivePayload);

    assert.throws(
      () => buildOagPayloadsFromBacktestReport({
        schema_version: 'monday.nba_kalshi_falsification_report.v1',
        total_games: 347,
        report_sha256: '0'.repeat(64),
      }),
      /report_sha256 mismatch/,
      'Tampered report_sha256 must fail closed',
    );

    const dry = await seedNbaOagResearch({ dryRun: true, reportPath });
    assert.equal(dry.ok, true);
    assert.equal(dry.mode, 'dry-run');
    assert.equal(dry.directiveCount, 6);
    assert.equal(dry.studyCount, 3);

    const calls = [];
    const store = {
      LearningDirective: [
        {
          ref: { type: 'LearningDirective', id: 'gov:dir:nba-pregame-t3m-static-taker-falsified' },
          properties: {
            ...NBA_V3_LEARNING_DIRECTIVES.find((d) => d.directiveId === 'gov:dir:nba-pregame-t3m-static-taker-falsified'),
            status: 'active',
          },
        },
      ],
      Study: [],
      PlaybookProgram: [],
      Instrument: [],
      Market: [],
      MarketRegime: [],
    };
    const mockFetch = async (url, init) => {
      const path = new URL(url).pathname;
      const body = JSON.parse(init.body);
      calls.push({ path, body });
      if (path === '/ontology/query') {
        assert.equal(typeof body.query, 'object', '/ontology/query must wrap spec inside body.query');
        const qType = body.query.type;
        assert.ok(qType, '/ontology/query must specify query.type');
        return new Response(JSON.stringify({ items: store[qType] ?? [] }), { status: 200 });
      }
      if (path === '/ontology/actions') {
        if (body.action === 'CreateLearningDirective') {
          store.LearningDirective.push({
            ref: { type: 'LearningDirective', id: body.input.directiveId },
            properties: { ...body.input, status: 'active' },
          });
        } else if (body.action === 'CreateStudy') {
          store.Study.push({
            ref: { type: 'Study', id: body.input.studyId },
            properties: { ...body.input, state: 'Proposed' },
          });
        } else if (body.action === 'AdvanceStudyState') {
          const found = store.Study.find((s) => s.ref.id === body.input.study.id);
          assert.ok(found, `Study ${body.input.study.id} must exist before AdvanceStudyState`);
          found.properties.state = body.input.toState;
        }
        return new Response(JSON.stringify({ status: 'ok' }), { status: 200 });
      }
      if (path === '/ontology/functions' && body.function === 'InspectPredictionResearchDirectives') {
        const out = await queries.InspectPredictionResearchDirectives(body.input, {
          objects: { query: async ({ type }) => ({ items: store[type] ?? [] }) },
        });
        return new Response(JSON.stringify(out), { status: 200 });
      }
      return new Response(JSON.stringify({ error: `unsupported route ${path}` }), { status: 404 });
    };

    const seeded = await seedNbaOagResearch(
      { foundryUrl: 'http://127.0.0.1:4780', token: 'test-token' },
      { fetchImpl: mockFetch },
    );
    assert.equal(seeded.ok, true);
    assert.equal(seeded.skippedDirectives.length, 1);
    assert.equal(seeded.createdDirectives.length, 4);
    assert.equal(seeded.createdStudies.length, 2);
    assert.equal(seeded.transitionedStudies.length, 2);
    assert.ok(seeded.transitionedStudies.every((t) => t.toState === 'Stopped'));
    assert.equal(seeded.relateStatus, 'ok');
    assert.equal(seeded.auditReadback.activePredictionDirectiveCount, 5);
    assert.equal(seeded.auditReadback.nonCompliantStudyCount, 0, 'Historical falsified studies must be transitioned to terminal Stopped state');
    assert.ok(calls.some((c) => c.path === '/ontology/query' && c.body.query?.type === 'LearningDirective'));
    assert.ok(calls.some((c) => c.path === '/ontology/actions' && c.body.action === 'AdvanceStudyState'));
    assert.ok(calls.some((c) => c.path === '/ontology/actions' && c.body.action === 'RelateV3DomainRecords'));
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});
