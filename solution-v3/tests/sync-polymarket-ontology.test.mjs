// Unit tests for `scripts/sync-polymarket-ontology.mjs`:
// Verifies dry-run payloads against real MondayV3 3.12.0 guards, idempotent execution
// (create on run 1, zero-mutation no-op on run 2), and complete readback verification.
import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  POLYMARKET_DIRECTIVE_IDS,
  POLYMARKET_STUDY_ID,
  buildPolymarketOntologySeedBundle,
  parseSyncPolymarketArgs,
  syncPolymarketOntology,
} from '../../scripts/sync-polymarket-ontology.mjs';
import { createEdits } from '../handlers/edits.mjs';
import { createGuards } from '../handlers/guards.mjs';
import { queries } from '../handlers/queries.mjs';
import { V3_DOMAIN_RELATIONS } from '../ontology/index.mjs';
import { V3_MACHINERY_TRANSITIONS } from '../ontology/machinery.mjs';

const guards = createGuards({ machineryTransitions: V3_MACHINERY_TRANSITIONS });
const edits = createEdits({ domainRelations: V3_DOMAIN_RELATIONS });

function createInMemoryMondayV3Client() {
  const store = new Map();
  const links = [];
  let applyCount = 0;

  const objects = {
    async read(ref) {
      const hit = store.get(`${ref.type}:${ref.id}`);
      if (!hit) throw new Error(`Not found: ${ref.type}:${ref.id}`);
      return hit;
    },
    async query({ type, where } = {}) {
      const items = [...store.entries()]
        .filter(([k]) => k.startsWith(`${type}:`))
        .map(([, v]) => v)
        .filter((doc) => {
          if (!where) return true;
          return Object.entries(where).every(([k, val]) => doc.properties?.[k] === val);
        });
      return { items };
    },
    async follow(ref, nav) {
      return links
        .filter((l) => l.from.type === ref.type && l.from.id === ref.id && l.nav === nav)
        .map((l) => store.get(`${l.to.type}:${l.to.id}`))
        .filter(Boolean);
    },
    async create(ref, properties) {
      store.set(`${ref.type}:${ref.id}`, { ref, revision: 1, properties: structuredClone(properties) });
    },
    async edit(ref, _rev, patch) {
      const cur = store.get(`${ref.type}:${ref.id}`);
      cur.revision += 1;
      cur.properties = { ...cur.properties, ...structuredClone(patch) };
    },
    async link({ type, from, to }) {
      links.push({ type, from, to });
    },
    async unlink() {},
  };

  const principal = { role: 'operator', organizationRole: 'admin', actorOwner: 'operator' };

  const client = {
    base: 'http://127.0.0.1:3313',
    organization: 'monday',
    ontology: 'MondayV3',
    async query(spec) {
      return objects.query(spec);
    },
    async call(fnName, input) {
      const handler = queries[fnName];
      assert.ok(handler, `Unknown query function ${fnName}`);
      return handler(input, { objects, principal });
    },
    async apply(actionName, input) {
      applyCount += 1;
      const guardMap = {
        RegisterProtectedWindowBoundary: 'CanRegisterProtectedWindowBoundary',
        RegisterHistoricalDataSource: 'CanRegisterHistoricalDataSource',
        CreateLearningDirective: 'CanCreateLearningDirective',
        CreateStudy: 'CanCreateStudy',
        AdvanceStudyState: 'StudyTransitionIsValid',
      };
      const guardName = guardMap[actionName];
      if (guardName) {
        const ok = await guards[guardName](input, { objects, principal });
        assert.equal(ok, true, `Guard ${guardName} rejected ${actionName} payload: ${JSON.stringify(input)}`);
      }
      const editFn = edits[actionName];
      assert.ok(editFn, `Unknown edit action ${actionName}`);
      await editFn(input, {
        objects,
        principal,
        edit: (_ref, fn) => fn(objects),
      });
      return { ok: true };
    },
  };

  return { client, store, links, getApplyCount: () => applyCount };
}

test('sync-polymarket-ontology dry-run validates all payloads and produces deterministic IDs', async () => {
  const opts = parseSyncPolymarketArgs(['--dry-run']);
  const res = await syncPolymarketOntology(opts);
  assert.equal(res.mode, 'dry-run');
  assert.deepEqual(res.counts, { boundaries: 2, sources: 2, directives: 3, studies: 1 });
  assert.deepEqual(res.ids.boundaries, [
    'gov:boundary:monday.polymarket_onchain.v1',
    'gov:boundary:monday.polymarket_l2_book.v1',
  ]);
  assert.deepEqual(res.ids.sources, [
    'gov:hist-src:sii-polymarket-data',
    'gov:hist-src:pmxt-telonex-l2',
  ]);
  assert.deepEqual(res.ids.directives, [...POLYMARKET_DIRECTIVE_IDS]);
  assert.equal(res.ids.study, POLYMARKET_STUDY_ID);
});

test('sync-polymarket-ontology passes all real MondayV3 3.12.0 guards, verifies readback, and is 100% idempotent on re-run', async () => {
  const mock = createInMemoryMondayV3Client();
  const bundle = buildPolymarketOntologySeedBundle();
  const opts = parseSyncPolymarketArgs(['--foundry-url', 'http://127.0.0.1:3313', '--token', 'test-token']);

  // First run: registers 2 boundaries, 2 sources, 3 directives, creates Study & advances Proposed -> Planning
  const run1 = await syncPolymarketOntology(opts, { getClient: async () => mock.client, bundle });
  assert.equal(run1.mode, 'sync');
  assert.equal(run1.actions.boundaries.createdOrUpdated.length, 2);
  assert.equal(run1.actions.sources.registered.length, 2);
  assert.equal(run1.actions.directives.created.length, 3);
  assert.equal(run1.actions.study.created, true);
  assert.equal(run1.actions.study.advancedToPlanning, true);
  assert.equal(run1.actions.study.state, 'Planning');
  assert.equal(run1.readback.ok, true, JSON.stringify(run1.readback));
  assert.equal(run1.readback.historicalSourcesCount, 2);
  assert.equal(run1.readback.boundaries.length, 2);
  assert.equal(run1.readback.directives.length, 3);
  assert.equal(run1.readback.study.studyId, POLYMARKET_STUDY_ID);
  assert.equal(run1.readback.study.state, 'Planning');
  assert.deepEqual(run1.readback.study.addressedDirectiveRefs, [...POLYMARKET_DIRECTIVE_IDS]);
  assert.deepEqual(run1.readback.study.inputSnapshotResourceIds, ['gov:hist-src:sii-polymarket-data']);
  const appliesAfterRun1 = mock.getApplyCount();
  assert.equal(appliesAfterRun1, 9); // 2 boundaries + 2 sources + 3 directives + CreateStudy + AdvanceStudyState

  // Second run: 100% no-op (zero applies!) and readback still ok
  const run2 = await syncPolymarketOntology(opts, { getClient: async () => mock.client, bundle });
  assert.equal(mock.getApplyCount(), appliesAfterRun1, 'Re-running sync-polymarket-ontology must execute 0 mutations');
  assert.equal(run2.actions.boundaries.unchanged.length, 2);
  assert.equal(run2.actions.sources.unchanged.length, 2);
  assert.equal(run2.actions.directives.existing.length, 3);
  assert.equal(run2.actions.study.created, false);
  assert.equal(run2.actions.study.advancedToPlanning, false);
  assert.equal(run2.actions.study.state, 'Planning');
  assert.equal(run2.readback.ok, true);
});
