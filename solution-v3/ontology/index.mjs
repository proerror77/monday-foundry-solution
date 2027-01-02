// MondayV3 (v3.20.3). DOMAINS defines the business objects. The engine adds scenario and process types.
import { decisionInterfaces } from '@mdn-foundry/engine/packages/ontology/decision-definition.js';
import { addProcessLogs } from '@mdn-foundry/engine/packages/ontology/process-definition.js';
import { scenarioInterface, scenarioObjectType } from '@mdn-foundry/engine/packages/ontology/scenario-definition.js';
import { V3_SOURCES } from '../resources/sources.mjs';
import { V3_ACTIONS } from './actions.mjs';
import { V3_AGENT_PROFILES } from './agents.mjs';
import { DECISION_POLICIES } from './decisions.mjs';
import { marketDomain } from './domains/market.mjs';
import { operationsDomain } from './domains/operations.mjs';
import { opportunityDomain } from './domains/opportunity.mjs';
import { researchDomain } from './domains/research.mjs';
import { riskDomain } from './domains/risk.mjs';
import { strategyDomain } from './domains/strategy.mjs';
import { tradingDomain } from './domains/trading.mjs';
import { V3_FUNCTIONS } from './functions.mjs';
import { DOMAIN_INTERFACES } from './interfaces.mjs';
import { V3_MACHINERY } from './machinery.mjs';
import { SHARED_PROPERTIES, STRUCT_TYPES, VALUE_TYPES } from './types.mjs';

export const DOMAINS = [
  marketDomain,
  opportunityDomain,
  strategyDomain,
  tradingDomain,
  riskDomain,
  researchDomain,
  operationsDomain,
];

const plural = (name) => (name.endsWith('y') ? `${name.slice(0, -1)}ies` : name.endsWith('s') ? name : `${name}s`);
export const navigation = (property) => (property.endsWith('Refs') ? plural(property.slice(0, -4)) : property.slice(0, -3));

export const REFERENCES = DOMAINS.flatMap((d) =>
  d.types.flatMap((type) =>
    Object.entries(type.properties)
      .filter(([, p]) => p.relation)
      .map(([key, { relation, description }]) => ({
        domain: d.apiName,
        link: relation.link ?? `${type.apiName}${navigation(key)[0].toUpperCase()}${navigation(key).slice(1)}`,
        type: type.apiName,
        key,
        name: navigation(key),
        many: Boolean(relation.many),
        history: Boolean(relation.history),
        to: relation.to,
        back: relation.back,
        description,
      })),
  ),
);

export const KEYS = REFERENCES.filter((r) => !r.history);

// The standalone ingest runners submit source keys, including MarketRegime and
// Opportunity batches. Keep accepting those keys after retiring their edges.
// MarketLastRegime is maintained from the regime batch, not a prerequisite
// for submitting a Market (the market must exist before the first snapshot).
const latestRegime = KEYS.find(r => r.link === 'MarketLastRegime');
export const V3_DOMAIN_RELATIONS = REFERENCES
  .filter(r => r !== latestRegime && (!r.history || ['MarketRegime', 'Opportunity'].includes(r.type)))
  .map(({ domain, type, key, link, name, to, many, history }) => ({
    domain, type, key, link, name, to, many,
    sourceBacked: Object.hasOwn(V3_SOURCES, type),
    ...(history ? { history: true } : {}),
    ...(type === 'MarketRegime' ? { pointer: latestRegime } : {}),
  }));

const stripMeta = (name, { relation, lifecycle, ...property }) => {
  if (relation && !relation.history) {
    return {
      ...property,
      renderHints: {
        hidden: true,
        navName: navigation(name),
        targetType: relation.to,
        cardinality: relation.many ? 'many' : 'one',
        ...(relation.link ? { backingLink: relation.link } : {}),
        ...(property.renderHints ?? {}),
      },
    };
  }
  return property;
};

// PointInTimeObservation inherits objectKey from Observable and EvidenceBacked.
const keyedInterfaces = new Set(DOMAIN_INTERFACES.filter(i => i.properties.objectKey).map(i => i.apiName));
keyedInterfaces.add('PointInTimeObservation');

const objectTypes = [
  ...DOMAINS.flatMap((d) =>
    d.types.map(({ properties, ...type }) => ({
      ...type,
      groups: [d.apiName],
      interfaces: Object.fromEntries(Object.entries(type.interfaces).map(([name, impl]) => [
        name, keyedInterfaces.has(name)
          ? { ...impl, properties: { ...impl.properties, objectKey: type.primaryKey } }
          : impl,
      ])),
      properties: Object.fromEntries(
        Object.entries(properties).map(([name, prop]) => [name, stripMeta(name, prop)]),
      ),
    })),
  ),
  { ...scenarioObjectType, displayName: '推演方案沙箱', groups: ['Strategy'] },
];

const linkTypes = KEYS.map(({ link, type, name, many, to, back, description }) => ({
  apiName: link,
  description,
  from: { type, name, cardinality: many ? 'many' : 'one' },
  to: { type: to, name: back, cardinality: 'many' },
}));

const typeOf = (name) => objectTypes.find((t) => t.apiName === name);

// Reconciliation owns the complete standing projection. A market metadata
// refresh must never supply a new pointer or reset the accepted event clock.
const regimeProjection = new Set(['lastRegimeRef', 'lastRegimeEventAt', 'lastRegimeState']);
const dataSources = Object.keys(V3_SOURCES).map((name) => {
  const def = typeOf(name);
  return {
    apiName: `${name}Source`,
    objectType: name,
    function: 'ReadV3DomainSource',
    properties: Object.fromEntries(
      Object.entries(def.properties)
        .filter(([key, prop]) => !prop.derived && !(name === 'Market' && regimeProjection.has(key)))
        .map(([propName]) => [propName, propName === def.primaryKey ? 'key' : `properties.${propName}`]),
    ),
  };
});

export const document = {
  id: 'MondayV3',
  version: '3.20.3',
  sharedProperties: SHARED_PROPERTIES,
  valueTypes: VALUE_TYPES,
  structTypes: STRUCT_TYPES,
  typeGroups: DOMAINS.map((d) => ({
    apiName: d.apiName,
    displayName: d.displayName,
    description: d.description,
    objectTypes: [
      ...d.types.map((t) => t.apiName),
      ...(d.apiName === 'Strategy' ? [scenarioObjectType.apiName] : []),
    ],
  })),
  agentProfiles: V3_AGENT_PROFILES,
  decisionPolicies: DECISION_POLICIES,
  objectTypes,
  interfaceTypes: [
    ...DOMAIN_INTERFACES,
    { ...scenarioInterface, description: '【反事实推演方案】受治理的假设调仓、风控包络与策略剧本沙箱推演容器' },
    ...decisionInterfaces.map((iface) => ({
      ...iface,
      description:
        iface.apiName === 'DecisionRecord'
          ? '【闭环决策档案契约】记录事前假设、风险与预期结果的可审计决策记录'
          : '【决策事后实测观测契约】独立测量决策生效后真实市场与损益结果的观测事实',
    })),
  ],
  linkTypes,
  functionTypes: V3_FUNCTIONS,
  actionTypes: V3_ACTIONS,
  dataSources,
};

// Attach Machinery ProcessLog types, Chinese displayNames, dwellSeconds SLAs, and quantitative metrics.
addProcessLogs(document, V3_MACHINERY.map(({ type, property }) => ({ type, property })));
const procLogIface = document.interfaceTypes.find((i) => i.apiName === 'ProcessLog');
if (procLogIface) procLogIface.description = '【状态机跃迁日志契约】统一投影业务状态机前后状态、停留耗时与操作者的不可变过程日志';

for (const { displayName, type, property, terminal, dwell, transitions, subprocesses, metrics } of V3_MACHINERY) {
  const logName = `${type}${property[0].toUpperCase()}${property.slice(1)}Log`;
  const log = document.objectTypes.find((t) => t.apiName === logName);
  const owner = document.typeGroups.find((g) => g.objectTypes.includes(type));
  const states = document.objectTypes.find((t) => t.apiName === type).properties[property].schema.enum;
  Object.assign(log, {
    displayName,
    groups: [owner.apiName],
    machinery: {
      states: states.map((name) => ({
        name,
        ...(terminal.includes(name) ? { terminal: true } : {}),
        ...(dwell[name] ? { dwellSeconds: dwell[name] } : {}),
      })),
      transitions: transitions.map(([from, to, meta]) => ({ from, to, ...(meta ?? {}) })),
      ...(subprocesses.length ? { subprocesses } : {}),
      ...(metrics ? { metrics } : {}),
    },
  });
  owner.objectTypes.push(log.apiName);
}
