// Monday V2: one operating Ontology for the fund, in Domains. It holds no data. Each relation follows from a key, and each
// Machinery process follows a lifecycle of a business object.
import { addProcessLogs } from '@mdn-foundry/engine/packages/ontology/process-definition.js';
import { MACHINERY } from '../machinery/index.mjs';
import { CATALOGUE } from '../resources/catalogue.mjs';
import { capabilities } from './capabilities/index.mjs';
import { cost } from './cost/index.mjs';
import { data } from './data/index.mjs';
import { AGENT_PROFILES, GOVERNANCE_ACTIONS, GOVERNANCE_FUNCTIONS } from './governance.mjs';
import { identity } from './identity/index.mjs';
import { infrastructure } from './infrastructure/index.mjs';
import { portfolio } from './portfolio/index.mjs';
import { research } from './research/index.mjs';
import { risk } from './risk/index.mjs';
import { security } from './security/index.mjs';
import { strategy } from './strategy/index.mjs';
import { trading } from './trading/index.mjs';

/** In the order the architecture lists them. */
export const DOMAINS = [research, strategy, portfolio, risk, trading, security, data, infrastructure, capabilities, identity, cost];

const plural = name => name.endsWith('y') ? `${name.slice(0, -1)}ies` : name.endsWith('s') ? name : `${name}s`;
/** What a key is called as a relation: `studyRef` is `study`, `artifactRefs` is `artifacts`. */
export const navigation = property => property.endsWith('Refs') ? plural(property.slice(0, -4)) : property.slice(0, -3);

/** Every key: what one object names. */
export const REFERENCES = DOMAINS.flatMap(d => d.types.flatMap(type => Object.entries(type.properties).filter(([, p]) => p.relation).map(([key, { relation, description }]) => ({
  link: relation.link ?? `${type.apiName}${navigation(key)[0].toUpperCase()}${navigation(key).slice(1)}`,
  type: type.apiName, key, name: navigation(key), many: Boolean(relation.many), history: Boolean(relation.history), to: relation.to, back: relation.back, description,
}))));
/** Every relation, from the key that holds it. A record that piles up over time names what it is about without one. */
export const KEYS = REFERENCES.filter(reference => !reference.history);

const plain = ({ relation, lifecycle, ...property }) => property;
const objectTypes = DOMAINS.flatMap(d => d.types.map(({ properties, ...type }) => ({
  ...type, groups: [d.apiName], properties: Object.fromEntries(Object.entries(properties).map(([name, property]) => [name, plain(property)])),
})));
const linkTypes = KEYS.map(({ link, type, name, many, to, back, description }) => ({
  apiName: link, description, from: { type, name, cardinality: many ? 'many' : 'one' }, to: { type: to, name: back, cardinality: 'many' },
}));

/** The relations the resource catalogue holds: every key of a type it feeds. The relate step ships with exactly these. */
export const CATALOGUE_RELATIONS = KEYS.filter(k => Object.hasOwn(CATALOGUE, k.type)).map(({ type, key, link, name, to, many }) => ({ type, key, link, name, to, many }));

// The resource catalogue is discovery's own store. A Data Connection reads it into one data source per type, keyed by
// the catalogue key; each property is the one discovery wrote. Relations are made afterwards, from the keys.
const typeOf = name => objectTypes.find(type => type.apiName === name);
const dataSources = Object.keys(CATALOGUE).map(name => ({
  apiName: `${name}Catalogue`, objectType: name, function: 'ReadResourceCatalogue',
  properties: Object.fromEntries(Object.keys(typeOf(name).properties).map(p => [p, p === typeOf(name).primaryKey ? 'key' : `properties.${p}`])),
}));
const empty = { type: 'object', additionalProperties: false, properties: {} };
const reference = { type: 'object', required: ['type', 'id'], additionalProperties: false, properties: { type: { type: 'string' }, id: { type: 'string', minLength: 1 } } };
const relate = 'Make every relation of what was discovered at one provider what its keys say';
const functionTypes = [
  { apiName: 'ReadResourceCatalogue', description: 'Where the resource catalogue comes from: Data Connections read its store; nothing pulls it', parameters: empty, returns: { type: 'object' } },
  { apiName: 'RelateProviderResources', description: relate, parameters: { ...empty, required: ['provider'], properties: { provider: reference } }, returns: reference, edits: true },
  ...GOVERNANCE_FUNCTIONS,
];
const actionTypes = [
  {
    apiName: 'RelateProviderResources', description: relate, parameters: { ...empty, required: ['provider'], properties: { provider: reference } },
    objectParameters: { provider: 'CloudProvider' }, submissionCriteria: [], function: 'RelateProviderResources',
  },
  ...GOVERNANCE_ACTIONS,
];

export const document = {
  id: 'MondayV2', version: '2.0.0',
  typeGroups: DOMAINS.map(d => ({ apiName: d.apiName, displayName: d.displayName, description: d.description, objectTypes: d.types.map(t => t.apiName) })),
  agentProfiles: AGENT_PROFILES,
  objectTypes, linkTypes, interfaceTypes: [], functionTypes, actionTypes, dataSources,
};

// Machinery: each process is a log of committed changes to a lifecycle, kept by the engine, in the Domain of its object.
addProcessLogs(document, MACHINERY.map(({ type, property }) => ({ type, property })));
for (const { type, terminal, transitions, subprocesses } of MACHINERY) {
  const log = document.objectTypes.find(t => t.apiName === `${type}StateLog`), owner = document.typeGroups.find(g => g.objectTypes.includes(type));
  const states = document.objectTypes.find(t => t.apiName === type).properties.state.schema.enum;
  Object.assign(log, {
    groups: [owner.apiName],
    machinery: {
      states: states.map(name => ({ name, ...(terminal.includes(name) ? { terminal: true } : {}) })),
      transitions: transitions.map(([from, to, meta]) => ({ from, to, ...(meta ?? {}) })),
      ...(subprocesses.length ? { subprocesses } : {}),
    },
  });
  owner.objectTypes.push(log.apiName);
}
