// Monday V2: one operating Ontology for the fund, in Domains. It holds no data. Each relation follows from a key, and each
// Machinery process follows a lifecycle of a business object.
import { addProcessLogs } from '@mdn-foundry/engine/packages/ontology/process-definition.js';
import { MACHINERY } from '../machinery/index.mjs';
import { CATALOGUE } from '../resources/catalogue.mjs';
import { DOMAIN_SOURCE_DOMAINS, DOMAIN_SOURCES } from '../resources/domains.mjs';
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
import { observable } from './trading/facts.mjs';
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

/** The relations held by read-only Business Domain sources (Research, Data, Strategy, Portfolio, Risk, Trading). */
export const DOMAIN_RELATIONS = KEYS.filter(k => Object.hasOwn(DOMAIN_SOURCES, k.type)).map(({ type, key, link, name, to, many }) => ({
  domain: DOMAIN_SOURCES[type].domain, type, key, link, name, to, many,
}));

// The resource catalogue and Business Domain sources are read-only projections. Data Connections read Postgres
// `inventory` (`catalogue.*` / `sources.*`) into one data source per type, keyed by its primary key; each property is
// written by its collector. Relations are reconciled afterwards, strictly from the keys.
const typeOf = name => objectTypes.find(type => type.apiName === name);
for (const name of ['MarketObservation', 'MarketState']) {
  typeOf(name).interfaces.Observable = { properties: { eventAt: 'eventAt' }, links: {}, actions: {} };
}
const catalogueDataSources = Object.keys(CATALOGUE).map(name => ({
  apiName: `${name}Catalogue`, objectType: name, function: 'ReadResourceCatalogue',
  properties: Object.fromEntries(Object.keys(typeOf(name).properties).map(p => [p, p === typeOf(name).primaryKey ? 'key' : `properties.${p}`])),
}));
const domainDataSources = Object.keys(DOMAIN_SOURCES).map(name => ({
  apiName: `${name}Source`, objectType: name, function: 'ReadDomainSource',
  properties: Object.fromEntries(Object.keys(typeOf(name).properties).map(p => [p, p === typeOf(name).primaryKey ? 'key' : `properties.${p}`])),
}));
const dataSources = [...catalogueDataSources, ...domainDataSources];
const empty = { type: 'object', additionalProperties: false, properties: {} };
const reference = { type: 'object', required: ['type', 'id'], additionalProperties: false, properties: { type: { type: 'string' }, id: { type: 'string', minLength: 1 } } };
const relate = 'Make every relation of what was discovered at one provider what its keys say';
const relateDomain = 'Idempotently reconcile graph relations for read-only ingested records in one Business Domain from their key properties';
const domainParam = { ...empty, required: ['domain'], properties: { domain: { type: 'string', enum: DOMAIN_SOURCE_DOMAINS } } };
const functionTypes = [
  { apiName: 'ReadResourceCatalogue', description: 'Where the resource catalogue comes from: Data Connections read its store; nothing pulls it', parameters: empty, returns: { type: 'object' } },
  { apiName: 'RelateProviderResources', description: relate, parameters: { ...empty, required: ['provider'], properties: { provider: reference } }, returns: reference, edits: true },
  { apiName: 'ReadDomainSource', description: 'Where read-only Business Domain records come from: Data Connections read Postgres inventory; nothing pulls it', parameters: empty, returns: { type: 'object' } },
  { apiName: 'RelateDomainRecords', description: relateDomain, parameters: domainParam, returns: reference, edits: true },
  ...GOVERNANCE_FUNCTIONS,
];
const actionTypes = [
  {
    apiName: 'RelateProviderResources', description: relate, parameters: { ...empty, required: ['provider'], properties: { provider: reference } },
    objectParameters: { provider: 'CloudProvider' }, submissionCriteria: [], function: 'RelateProviderResources',
  },
  {
    apiName: 'RelateDomainRecords', description: relateDomain, parameters: domainParam,
    objectParameters: {}, submissionCriteria: [], function: 'RelateDomainRecords',
  },
  ...GOVERNANCE_ACTIONS,
];

export const document = {
  id: 'MondayV2', version: '2.5.0',
  typeGroups: DOMAINS.map(d => ({ apiName: d.apiName, displayName: d.displayName, description: d.description, objectTypes: d.types.map(t => t.apiName) })),
  agentProfiles: AGENT_PROFILES,
  objectTypes, linkTypes, interfaceTypes: [observable], functionTypes, actionTypes, dataSources,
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
