import assert from 'node:assert/strict';
import { test } from 'node:test';
import { Ontology } from '@mdn-foundry/engine/packages/ontology/model.js';
import { compareDefinitions } from '../integrations/definition-comparison.mjs';
import { document } from '../ontology/index.mjs';

const field = (required = true) => ({ required, schema: { type: 'string' } });
const object = apiName => ({
  apiName, displayName: apiName, description: apiName, primaryKey: 'id', titleProperty: 'title',
  properties: { id: field(), title: field(), former: field(), observation: field(false) }, interfaces: {},
});
const fixture = () => ({
  id: 'MondayV2', version: '1.0.0', objectTypes: [object('Study'), object('Evidence')],
  linkTypes: [], interfaceTypes: [], functionTypes: [], actionTypes: [], dataSources: [],
  agentProfiles: [{ apiName: 'Research', terms: ['study'], objects: ['Study'] }],
});

test('engine definition identity and counts are read without changing the input', () => {
  const copy = structuredClone(document);
  const report = compareDefinitions(document, copy);
  assert.deepEqual(copy, document);
  assert.deepEqual(report.live, report.candidate);
  assert.equal(report.live.digest, new Ontology(document).digest);
  assert.equal(report.live.version, document.version);
  assert.equal(report.sameDefinition, true);
  assert.equal(report.reviewRequired, false);
  for (const key of ['objectTypes', 'interfaceTypes', 'linkTypes', 'actionTypes', 'functionTypes', 'dataSources', 'agentProfiles']) {
    assert.equal(report.live.counts[key], document[key].length);
    assert.deepEqual(report.sections[key], { added: [], removed: [], changed: [] });
  }
  assert.deepEqual(report.objectChanges, {});
  assert.deepEqual(report.agentProfileChanges, {});
});

test('same-version drift exposes field constraints, identity changes and declared agent resources', () => {
  const before = fixture();
  const after = fixture();
  const study = after.objectTypes[0];
  study.titleProperty = 'id';
  delete study.properties.former;
  study.properties.title.required = false;
  study.properties.observation = { required: true, schema: { type: 'string', maxLength: 500 } };
  study.properties.additional = field();
  study.properties.note = field(false);
  after.objectTypes[1] = object('Report');
  after.agentProfiles[0].objects = ['Report'];
  const report = compareDefinitions(before, after);
  assert.equal(report.sameDefinition, false);
  assert.equal(report.reviewRequired, true);
  assert.deepEqual(report.sections.objectTypes, { added: ['Report'], removed: ['Evidence'], changed: ['Study'] });
  assert.deepEqual(report.objectChanges.Study, {
    addedRequired: ['additional'], addedOptional: ['note'], removed: ['former'],
    becameRequired: ['observation'], becameOptional: ['title'], changedConstraints: ['observation'],
    identityChanges: ['titleProperty'],
  });
  assert.deepEqual(report.agentProfileChanges, { Research: { objects: { added: ['Report'], removed: ['Study'] } } });
});

test('profile declarations account for additions and removals separately from guidance changes', () => {
  const before = fixture();
  const after = fixture();
  after.agentProfiles[0].terms = ['research'];
  after.agentProfiles.push({ apiName: 'Reviewer', terms: ['review'], objects: ['Study'] });
  const forward = compareDefinitions(before, after);
  assert.deepEqual(forward.sections.agentProfiles, { added: ['Reviewer'], removed: [], changed: ['Research'] });
  assert.deepEqual(forward.agentProfileChanges, { Reviewer: { objects: { added: ['Study'], removed: [] } } });
  assert.deepEqual(compareDefinitions(after, before).agentProfileChanges,
    { Reviewer: { objects: { added: [], removed: ['Study'] } } });
});

test('rejects unrelated definitions, package envelopes and unresolved profile references', () => {
  const other = { ...fixture(), id: 'Other' };
  assert.throws(() => compareDefinitions(other, fixture()), /MondayV2/);
  assert.throws(() => compareDefinitions(fixture(), other), /MondayV2/);
  assert.throws(() => compareDefinitions({ document }, fixture()), /MondayV2/);
  const broken = fixture();
  broken.agentProfiles[0].objects = ['MissingType'];
  assert.throws(() => compareDefinitions(fixture(), broken), /MissingType/);
});
