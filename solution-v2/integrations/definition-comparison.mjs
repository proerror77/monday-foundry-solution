// Read-only inventory of two definitions. Never infer deployment or data compatibility from a version number.
import { isDeepStrictEqual as equal } from 'node:util';
import { Ontology } from '@mdn-foundry/engine/packages/ontology/model.js';

const sections = ['objectTypes', 'linkTypes', 'interfaceTypes', 'functionTypes', 'actionTypes', 'agentProfiles', 'dataSources'];
const scopes = ['objects', 'links', 'interfaces', 'functions', 'actions', 'sources'];
const index = entries => new Map((entries ?? []).map(item => [item.apiName, item]));
const difference = (left, right) => [...left.keys()].filter(key => !right.has(key)).sort();

function compareNames(before, after) {
  return { added: difference(after, before), removed: difference(before, after) };
}

function compareObject(before, after) {
  const oldFields = new Map(Object.entries(before.properties));
  const newFields = new Map(Object.entries(after.properties));
  const { added, removed } = compareNames(oldFields, newFields);
  const common = [...oldFields.keys()].filter(name => newFields.has(name)).sort();
  return {
    addedRequired: added.filter(name => newFields.get(name).required),
    addedOptional: added.filter(name => !newFields.get(name).required),
    removed,
    becameRequired: common.filter(name => !oldFields.get(name).required && newFields.get(name).required),
    becameOptional: common.filter(name => oldFields.get(name).required && !newFields.get(name).required),
    changedConstraints: common.filter(name => ['schema', 'derived', 'classification'].some(key =>
      !equal(oldFields.get(name)[key], newFields.get(name)[key]))),
    identityChanges: ['primaryKey', 'titleProperty', 'scope', 'classificationProperty', 'bitemporal']
      .filter(key => !equal(before[key], after[key])),
  };
}

function compareProfiles(before, after) {
  const changes = new Map();
  for (const profile of new Set([...before.keys(), ...after.keys()])) {
    const resources = {};
    for (const scope of scopes) {
      const delta = compareNames(new Set(before.get(profile)?.[scope]), new Set(after.get(profile)?.[scope]));
      if (delta.added.length || delta.removed.length) resources[scope] = delta;
    }
    if (Object.keys(resources).length) changes.set(profile, resources);
  }
  return Object.fromEntries(changes);
}

function describe(model) {
  return {
    version: model.document.version,
    digest: model.digest,
    counts: Object.fromEntries(sections.map(key => [key, model.resolvedDocument[key]?.length ?? 0])),
  };
}

export function compareDefinitions(live, candidate) {
  if (live?.id !== 'MondayV2' || candidate?.id !== 'MondayV2') {
    throw new Error('Expected two raw MondayV2 definitions');
  }
  const current = new Ontology(live);
  const next = new Ontology(candidate);
  const changes = {};
  const objectChanges = {};
  for (const section of sections) {
    const before = index(current.resolvedDocument[section]);
    const after = index(next.resolvedDocument[section]);
    const changed = [...before.keys()].filter(k => after.has(k) && !equal(before.get(k), after.get(k))).sort();
    changes[section] = { ...compareNames(before, after), changed };
    if (section === 'objectTypes') {
      for (const type of changed) objectChanges[type] = compareObject(before.get(type), after.get(type));
    }
  }
  return {
    live: describe(current), candidate: describe(next), sameDefinition: current.digest === next.digest,
    sections: changes, objectChanges,
    agentProfileChanges: compareProfiles(index(current.resolvedDocument.agentProfiles), index(next.resolvedDocument.agentProfiles)),
    reviewRequired: current.digest !== next.digest,
    limitations: [
      'Agent profiles describe available resources. Check role grants, markings and runtime bindings separately.',
      'Check stored records, historical references and link cardinalities before migration. Optional fields can lack historical values.',
      'Definition digests do not verify deployed handlers, source data, approval or rollback readiness.',
    ],
  };
}
