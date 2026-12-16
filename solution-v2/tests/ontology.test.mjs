import assert from 'node:assert/strict';
import { existsSync, readFileSync } from 'node:fs';
import { test } from 'node:test';
import { Ontology } from '@mdn-foundry/engine/packages/ontology/model.js';
import { ontologySchema } from '@mdn-foundry/engine/packages/ontology/schema.js';
import { document as v1 } from '../../src/ontology.mjs';
import { NATIVE } from '../integrations/native.mjs';
import { MACHINERY } from '../machinery/index.mjs';
import { MARKINGS, ROLES, TYPES } from '../migrations/v1.mjs';
import { key, externalKey } from '../ontology/define.mjs';
import { DOMAINS, KEYS, REFERENCES, document } from '../ontology/index.mjs';
import { CATALOGUE } from '../resources/catalogue.mjs';
import { DOMAIN_SOURCE_DOMAINS, DOMAIN_SOURCES } from '../resources/domains.mjs';

const model = new Ontology(document);
const roles = JSON.parse(readFileSync(new URL('../policies/roles.json', import.meta.url), 'utf8'));
const v1Roles = JSON.parse(readFileSync(new URL('../../access/roles.json', import.meta.url), 'utf8'));
const business = document.objectTypes.filter(type => !type.machinery && !type.apiName.endsWith('StateLog'));
const typeOf = name => document.objectTypes.find(type => type.apiName === name);

// The object types of the architecture, Domain by Domain.
const ARCHITECTURE = {
  Research: ['Study', 'ResearchPlanVersion', 'Hypothesis', 'Experiment', 'ExperimentRun', 'ResearchArtifact', 'BacktestReport', 'Evidence', 'Finding', 'ResearchEvaluation', 'ResearchDecision', 'LearningDirective'],
  Strategy: ['Strategy', 'StrategyProposal', 'StrategyVersion', 'ValidationProtocol', 'StrategyValidation', 'TrialDeployment', 'PerformanceObservation', 'TrialReport', 'PromotionDecision', 'StrategyDeployment'],
  Portfolio: ['Portfolio', 'TradingAccount', 'Position', 'Balance', 'PortfolioSnapshot', 'CapitalAllocation', 'AllocationProposal'],
  Risk: ['RiskPolicy', 'RiskLimit', 'RiskAssessment', 'StressTestReport', 'RiskApproval', 'RiskObservation', 'RiskIncident'],
  Trading: ['TradingRuntime', 'ExecutionVenue', 'Instrument', 'Order', 'Fill', 'TradingPerformanceSnapshot', 'ExecutionHealthObservation', 'ReconciliationCase', 'OperationalReview',
    'PaperSession', 'SearcherStrategy', 'TradingOpportunity', 'TradingRoute', 'OpportunityLeg',
    'MarketState', 'OrderBookSnapshot', 'ExecutionCostEstimate', 'OpportunitySimulation', 'OpportunityOutcome',
    'Asset', 'BlockchainNetwork', 'AssetRepresentation', 'ProtocolDeployment', 'Market',
    'MarketObservation', 'SearchRun', 'OpportunityCandidate', 'StrategyRunMetrics'],
  Security: ['SecurityPolicy', 'SecurityObservation', 'SecurityIncident'],
  Data: ['DataSource', 'Dataset', 'DatasetVersion', 'DataQualityReport', 'DataUsagePolicy', 'ValidationSplit', 'DataExposureRecord', 'DataPreparationRequest'],
  Infrastructure: ['CloudProvider', 'CloudAccount', 'CloudScope', 'CloudRegion', 'DeploymentEnvironment', 'InfrastructureResource', 'ComputePool', 'ComputeInstance', 'ComputeLease',
    'ResearchEnvironmentSpec', 'ResearchEnvironmentInstance', 'StorageResource', 'DatabaseResource', 'NetworkResource', 'ServiceDeployment', 'ServiceEndpoint', 'ComputeJob',
    'ResourceHealthObservation', 'InfrastructureIncident'],
  Capability: ['SoftwareArtifact', 'ServiceDefinition', 'ResourceCapability', 'ProviderAdapterBinding', 'ExecutionReceipt'],
  Identity: ['CredentialBinding', 'AccessGrant'],
  Cost: ['ResourceQuota', 'Budget', 'UsageRecord'],
};

test('it compiles in the pinned engine as its own release', () => {
  assert.deepEqual([model.document.id, model.document.version], ['MondayV2', '2.5.0']);
  assert.notEqual(model.document.id, v1.id, 'V1 stays as it is');
});

test('the Domains are the architecture\'s, in its order, and each object type lives in exactly one', () => {
  assert.deepEqual(document.typeGroups.map(g => g.apiName), Object.keys(ARCHITECTURE));
  for (const [domain, types] of Object.entries(ARCHITECTURE))
    assert.deepEqual(document.typeGroups.find(g => g.apiName === domain).objectTypes.filter(name => !name.endsWith('StateLog')), types, domain);
  for (const type of document.objectTypes) {
    const homes = document.typeGroups.filter(g => g.objectTypes.includes(type.apiName)).map(g => g.apiName);
    assert.deepEqual([homes, type.groups], [type.groups, homes], type.apiName);
    assert.equal(homes.length, 1, type.apiName);
  }
});

test('it holds no data itself and exposes governed P2/P4 read-only source ingestion and P3 governance-only Actions/Functions', () => {
  const catalogueTypes = Object.keys(CATALOGUE);
  const domainSourceTypes = Object.keys(DOMAIN_SOURCES);
  assert.deepEqual(document.dataSources.map(s => s.apiName), [
    ...catalogueTypes.map(t => `${t}Catalogue`),
    ...domainSourceTypes.map(t => `${t}Source`),
  ]);
  assert.deepEqual(document.dataSources.map(s => s.objectType), [...catalogueTypes, ...domainSourceTypes]);
  for (const source of document.dataSources) {
    const expectedFn = source.apiName.endsWith('Catalogue') ? 'ReadResourceCatalogue' : 'ReadDomainSource';
    assert.equal(source.function, expectedFn, source.apiName);
  }
  assert.equal(document.functionTypes.find(f => f.apiName === 'ReadResourceCatalogue').edits, undefined);
  assert.equal(document.functionTypes.find(f => f.apiName === 'ReadDomainSource').edits, undefined);
  assert.equal(document.functionTypes.find(f => f.apiName === 'RelateProviderResources').edits, true);
  assert.equal(document.functionTypes.find(f => f.apiName === 'RelateDomainRecords').edits, true);
  assert.ok(document.actionTypes.some(a => a.apiName === 'RelateProviderResources'));
  assert.ok(document.actionTypes.some(a => a.apiName === 'RelateDomainRecords'));
  assert.ok(document.actionTypes.some(a => a.apiName === 'MigrateV1LedgerObject'));
  for (const required of ['RequestDeployment', 'ActivateStrategy', 'RequestResume', 'ApproveDeployment', 'RecordExecutionReceipt']) {
    assert.ok(document.actionTypes.some(a => a.apiName === required), `missing P3 action ${required}`);
  }
  // Zero external webhook/dispatch effects on any Action: governance-only boundary.
  for (const action of document.actionTypes) {
    assert.equal(action.effects, undefined, `${action.apiName} must not declare external dispatch effects`);
  }
  assert.equal(document.agentProfiles?.length, 9, 'all 9 V2 Agents have Foundry agentProfiles');
  for (const type of business) for (const [name, { schema }] of Object.entries(type.properties))
    assert.ok(!['eigos-timeseries-ref', 'eigos-timeseries'].includes(schema.format), `${type.apiName}.${name}`);
});

test('every relation is a key, spelled like the identity it names, and leads to a type that exists', () => {
  assert.equal(new Set(KEYS.map(k => k.link)).size, KEYS.length);
  for (const { link, type, key, to, many } of KEYS) {
    const schema = typeOf(type).properties[key].schema, target = typeOf(to);
    assert.ok(target, `${link}: ${to}`);
    assert.equal(schema.type, many ? 'array' : 'string', link);
    assert.ok(/Refs?$/.test(key), `${type}.${key} is a key, and says so`);
  }
  // What lives outside the Ontology is referred to by name: an IAM principal, a secret, a policy document, an address.
  const outside = ['principalRef', 'secretRef', 'federatedRoleRef', 'billingScopeRef', 'permissionRef', 'costPolicyRef', 'egressPolicyRef', 'networkPolicyRef',
    'addressRef', 'schemaRef', 'reportRef', 'repositoryRef', 'runnerRef', 'approvalRef', 'allocationRef', 'ledgerRef'];
  for (const type of business) for (const name of Object.keys(type.properties))
    if (/Refs?$/.test(name) && name !== type.primaryKey && !(outside.includes(name) && !REFERENCES.some(k => k.type === type.apiName && k.key === name)))
      assert.ok(REFERENCES.some(k => k.type === type.apiName && k.key === name), `${type.apiName}.${name} names something, but it is no key`);
});

test('the relations the architecture names are there, between the types it names', () => {
  const named = [
    ['CloudProviderHasAccounts', 'CloudAccount', 'CloudProvider'], ['CloudAccountContainsScopes', 'CloudScope', 'CloudAccount'], ['CloudScopeContainsScopes', 'CloudScope', 'CloudScope'],
    ['CloudScopeOwnsResources', 'InfrastructureResource', 'CloudScope'], ['InfrastructureResourceLocatedIn', 'InfrastructureResource', 'CloudRegion'],
    ['InfrastructureResourceExposesCapabilities', 'InfrastructureResource', 'ResourceCapability'], ['ComputePoolContainsInstances', 'ComputeInstance', 'ComputePool'],
    ['ComputeLeaseAllocatesFrom', 'ComputeLease', 'ComputePool'], ['StudyHasComputeLeases', 'ComputeLease', 'Study'], ['StudyUsesDataset', 'Study', 'DatasetVersion'],
    ['ExperimentUsesDataset', 'Experiment', 'DatasetVersion'], ['ResearchEnvironmentInstanceRealizesSpec', 'ResearchEnvironmentInstance', 'ResearchEnvironmentSpec'],
    ['ResearchEnvironmentInstanceRunsOn', 'ResearchEnvironmentInstance', 'ComputeLease'], ['ComputeJobExecutesIn', 'ComputeJob', 'ResearchEnvironmentInstance'],
    ['ComputeJobUsesCapability', 'ComputeJob', 'ResourceCapability'], ['ComputeJobProducesArtifacts', 'ComputeJob', 'SoftwareArtifact'],
    ['ServiceDefinitionHasDeployments', 'ServiceDeployment', 'ServiceDefinition'], ['ServiceDeploymentDeployedToResource', 'ServiceDeployment', 'InfrastructureResource'],
    ['ServiceDeploymentDeployedToEnvironment', 'ServiceDeployment', 'DeploymentEnvironment'], ['ServiceDeploymentExposesEndpoint', 'ServiceEndpoint', 'ServiceDeployment'],
    ['ResourceCapabilityImplementedBy', 'ResourceCapability', 'ProviderAdapterBinding'], ['ServiceEndpointAuthorizedBy', 'ServiceEndpoint', 'CredentialBinding'],
    ['ProviderAdapterBindingAuthorizedBy', 'ProviderAdapterBinding', 'CredentialBinding'], ['AccessGrantAuthorizes', 'AccessGrant', 'ResourceCapability'],
    ['ComputeLeaseChargedAgainst', 'ComputeLease', 'Budget'], ['ComputeJobChargedAgainst', 'ComputeJob', 'Budget'],
    ['DataSourceProvides', 'Dataset', 'DataSource'], ['DatasetHasVersion', 'DatasetVersion', 'Dataset'], ['DatasetVersionAssessedBy', 'DataQualityReport', 'DatasetVersion'],
    ['ValidationSplitReferences', 'ValidationSplit', 'DatasetVersion'],
  ];
  for (const [link, from, to] of named) {
    const reference = REFERENCES.find(r => r.link === link);
    assert.deepEqual([reference?.type, reference?.to], [from, to], link);
    assert.equal(Boolean(model.links.get(link)), !reference.history, `${link} is a relation unless what holds it piles up`);
  }
  // The path from a Study to a deployment and back, as the architecture draws it.
  const path = [['Study', 'ResearchPlanVersion'], ['Study', 'Hypothesis'], ['ResearchPlanVersion', 'Experiment'], ['Experiment', 'DatasetVersion'], ['Experiment', 'ExperimentRun'],
    ['ExperimentRun', 'ComputeJob'], ['ComputeJob', 'ResearchEnvironmentInstance'], ['ResearchEnvironmentInstance', 'ComputeLease'], ['ComputeLease', 'ComputePool'],
    ['ComputePool', 'CloudScope'], ['ComputeJob', 'ResourceCapability'], ['ResourceCapability', 'ProviderAdapterBinding'], ['ProviderAdapterBinding', 'CredentialBinding'],
    ['ExperimentRun', 'ResearchArtifact'], ['ResearchArtifact', 'BacktestReport'], ['BacktestReport', 'Evidence'], ['Evidence', 'Finding'], ['BacktestReport', 'ResearchEvaluation'],
    ['Finding', 'StrategyProposal'], ['StrategyProposal', 'StrategyVersion'], ['StrategyVersion', 'StrategyValidation'], ['StrategyVersion', 'TrialDeployment'],
    ['StrategyValidation', 'AllocationProposal'], ['AllocationProposal', 'PortfolioSnapshot'], ['AllocationProposal', 'RiskAssessment'], ['RiskAssessment', 'RiskApproval'],
    ['RiskAssessment', 'StrategyDeployment'], ['RiskApproval', 'StrategyDeployment'], ['StrategyDeployment', 'ServiceDeployment'], ['TradingRuntime', 'ServiceDeployment'],
    ['StrategyDeployment', 'PerformanceObservation'], ['StrategyDeployment', 'RiskObservation'], ['ServiceDeployment', 'SecurityObservation'],
    ['PerformanceObservation', 'OperationalReview'], ['RiskObservation', 'RiskIncident'], ['SecurityObservation', 'SecurityIncident'], ['OperationalReview', 'Study']];
  const joined = (a, b) => REFERENCES.some(k => (k.type === a && k.to === b) || (k.type === b && k.to === a));
  for (const [a, b] of path) assert.ok(joined(a, b), `${a} — ${b}`);
});

const EXTERNAL = ['CloudAccount', 'CloudScope', 'InfrastructureResource', 'ComputeInstance', 'StorageResource', 'DatabaseResource', 'NetworkResource'];
test('one stable identity for each entity; an external resource is known by provider, account, scope and native id', () => {
  for (const type of business) {
    const identity = type.properties[type.primaryKey];
    assert.ok(identity?.required, `${type.apiName} has a required identity`);
    assert.ok(identity.schema.pattern, `${type.apiName}: an identity is spelled one way`);
  }
  for (const name of EXTERNAL) {
    const type = typeOf(name), pattern = new RegExp(type.properties[type.primaryKey].schema.pattern);
    assert.ok(pattern.test('aliyun:1234:rg-default:i-abc') && !pattern.test('i-abc'), `${name} is not known by a name alone`);
    assert.ok(Object.keys(type.properties).some(p => /^native/.test(p)), `${name} keeps what the provider calls it`);
  }
  const defined = DOMAINS.flatMap(d => d.types.map(t => t.apiName));
  assert.equal(new Set(defined).size, defined.length, 'no entity is defined twice, in two Domains');
  for (const name of ['CredentialBinding', 'AccessGrant']) assert.deepEqual(typeOf(name).groups, ['Identity'], `${name} is shared by Security, not copied`);
});

// Records made at a machine's pace pile up without bound. What a Study, an Experiment or a run gathers ends with it, and a
// Budget is a period.
const PILING = ['ComputeLease', 'ComputeInstance', 'ResearchEnvironmentInstance', 'ComputeJob', 'ExecutionReceipt', 'SoftwareArtifact', 'ResearchArtifact', 'DatasetVersion',
  'UsageRecord', 'ResourceHealthObservation', 'PerformanceObservation', 'RiskObservation', 'ExecutionHealthObservation', 'SecurityObservation', 'TradingPerformanceSnapshot',
  'PortfolioSnapshot', 'Order', 'Fill', 'MarketObservation'];
const BOUNDED = ['Study', 'Experiment', 'ExperimentRun', 'Budget'];
test('a record that piles up names the standing object it belongs to, but never by a relation, so no relation grows without bound', () => {
  for (const r of REFERENCES.filter(r => PILING.includes(r.type) && ![...PILING, ...BOUNDED].includes(r.to)))
    assert.ok(r.history && !KEYS.includes(r), `${r.type}.${r.key} would make ${r.to} gather every ${r.type} ever made`);
  for (const r of REFERENCES.filter(r => r.history)) assert.ok(PILING.includes(r.type), `${r.type}.${r.key} is a relation that need not be dropped`);
  for (const link of document.linkTypes) assert.ok(!(PILING.includes(link.from.type) && ![...PILING, ...BOUNDED, link.from.type].includes(link.to.type)), link.apiName);
  const named = ['ComputeLeaseAllocatesFrom', 'ComputePoolContainsInstances', 'ResearchEnvironmentInstanceRealizesSpec', 'ComputeJobUsesCapability', 'DatasetHasVersion'];
  for (const link of named) assert.ok(REFERENCES.find(r => r.link === link)?.history, `${link} keeps the architecture's name, as a key`);
});

test('every identity can be named by a key, however long, external ones included', () => {
  const longest = `aws:${'a'.repeat(97)}:${'b'.repeat(98)}`;
  assert.equal(longest.length, 200);
  for (const id of [longest, 'aliyun:1234:rg-default:i-abc']) {
    assert.match(id, new RegExp(externalKey.pattern));
    assert.ok(id.length <= externalKey.maxLength && id.length <= 200 && new RegExp(key.pattern).test(id), id.slice(0, 20));
  }
  assert.ok(`${longest}x`.length > externalKey.maxLength, 'an identity no key could hold is not an identity');
});

test('no second runtime: no generic task, workflow or request object; external runs are projections with their own ids', () => {
  for (const type of business) assert.doesNotMatch(type.apiName, /Task$|Workflow|^OperationRequest$|^Request$/, type.apiName);
  for (const [name, id] of [['ExperimentRun', 'externalRunId'], ['ComputeJob', 'externalJobId'], ['Order', 'externalOrderId'], ['Fill', 'externalFillId']])
    assert.ok(typeOf(name).properties[id], `${name}.${id}`);
  for (const name of ['Principal', 'ServiceIdentity']) assert.equal(typeOf(name), undefined, `${name} is a Foundry IAM principal`);
});

test('Machinery: one process per lifecycle, its states are the lifecycle, and the research lifecycle is the architecture\'s', () => {
  assert.equal(document.objectTypes.filter(t => t.machinery).length, MACHINERY.length);
  for (const { name, type, terminal, transitions } of MACHINERY) {
    const log = typeOf(`${type}StateLog`), states = typeOf(type).properties.state.schema.enum;
    assert.deepEqual(log.machinery.states.map(s => s.name), states, name);
    assert.deepEqual(log.machinery.states.filter(s => s.terminal).map(s => s.name).sort(), [...terminal].sort(), name);
    for (const [from, to] of transitions) for (const end of [from, to]) assert.ok(end === null || states.includes(end), `${name}: ${end}`);
    assert.deepEqual(log.groups, typeOf(type).groups, `${name} lives in the Domain of its object`);
  }
  const research = typeOf('StudyStateLog').machinery.transitions.map(t => `${t.from ?? '*'}>${t.to ?? '*'}`).sort();
  assert.deepEqual(research, ['*>Proposed', 'AwaitingEvidence>Blocked', 'AwaitingEvidence>Executing', 'AwaitingEvidence>Reviewing', 'AwaitingPlanApproval>Executing',
    'AwaitingPlanApproval>Planning', 'Blocked>Planning', 'Blocked>Stopped', 'Concluded>*', 'Executing>AwaitingEvidence', 'Executing>Blocked', 'Executing>Reviewing',
    'Planning>AwaitingPlanApproval', 'Planning>Stopped', 'Proposed>Planning', 'Proposed>Stopped', 'Reviewing>Concluded', 'Reviewing>Planning', 'Stopped>*']);
  assert.deepEqual(typeOf('StudyStateLog').machinery.subprocesses.map(s => s.process), ['ComputeLeaseStateLog', 'DataPreparationRequestStateLog'], 'a Study holds its leases and its data preparation');
  const deployment = typeOf('StrategyDeployment').properties.state.schema.enum;
  for (const state of ['Requested', 'AwaitingPortfolioRisk', 'AwaitingApproval', 'Authorized', 'Activating', 'Active', 'SuspensionRequested', 'Suspended',
    'RetirementRequested', 'Retired', 'Blocked', 'ActivationFailed', 'Reconciling', 'Unknown', 'CancelRequested']) assert.ok(deployment.includes(state), state);
  const deploymentEdges = typeOf('StrategyDeploymentStateLog').machinery.transitions.map(t => `${t.from}>${t.to}`);
  assert.ok(deploymentEdges.includes('Suspended>AwaitingPortfolioRisk'), 'resuming checks risk again');
  assert.ok(!deploymentEdges.some(edge => edge.startsWith('Suspended>Active')), 'nothing goes from suspended straight back to active');
  assert.ok(!deploymentEdges.some(edge => edge.endsWith('>Active') && !edge.startsWith('Activating') && !edge.startsWith('Reconciling')), 'only a runtime receipt makes it active');
});

test('migration: every V1 type, marking and role has a place in V2, and nobody gains a marking by moving', () => {
  const v1Types = v1.objectTypes.filter(t => !t.typeClasses?.some(c => c.kind === 'machinery-log')).map(t => t.apiName);
  assert.deepEqual(Object.keys(TYPES).sort(), v1Types.sort());
  for (const [from, { to }] of Object.entries(TYPES)) for (const target of [to].flat()) {
    const [type, property] = target.split('.');
    assert.ok(typeOf(type) && (!property || typeOf(type).properties[property]), `${from} -> ${target}`);
  }
  assert.deepEqual(Object.entries(MARKINGS), [['FOLD_VALIDATION', 'FOLD_VALIDATION'], ['SEALED_HOLDOUT', 'SEALED_HOLDOUT']]);
  for (const [type, property] of Object.entries(v1Roles.markedTypes)) assert.equal(roles.markedTypes[TYPES[type].to], property, `${type} stays marked`);
  for (const type of Object.keys(roles.markedTypes)) assert.ok(typeOf(type).properties.markings?.required, `${type} carries its markings`);
  assert.deepEqual(Object.keys(ROLES).sort(), Object.keys(v1Roles.principals).sort());
  for (const [from, { to }] of Object.entries(ROLES)) for (const target of [to].flat()) {
    assert.ok(roles.principals[target], target);
    for (const marking of roles.principals[target].markings) assert.ok(v1Roles.principals[from].markings.includes(marking), `${target} gains ${marking} from ${from}`);
  }
});

test('Agents see their Domains only; marked outcomes only where they are evaluated; actions and submits are least-privilege', () => {
  const domains = Object.keys(ARCHITECTURE);
  const catalogueDomains = ['Infrastructure', 'Capability', 'Identity', 'Cost'];
  const actionNames = new Set(document.actionTypes.map(a => a.apiName));
  for (const [name, role] of Object.entries(roles.principals)) {
    for (const domain of role.reads) assert.ok(domains.includes(domain), `${name}: ${domain}`);
    for (const domain of role.submits ?? []) {
      assert.ok(domains.includes(domain), `${name} submits ${domain}`);
      assert.ok(role.reads.includes(domain), `${name} only submits to Domains it may read: ${domain}`);
    }
    if (role.actions !== 'all') {
      for (const action of role.actions) assert.ok(actionNames.has(action), `${name} unknown action ${action}`);
    }
  }
  assert.deepEqual(roles.principals.operator.reads, domains);
  assert.deepEqual(roles.principals.operator.submits, [...new Set([...catalogueDomains, ...DOMAIN_SOURCE_DOMAINS])]);
  assert.deepEqual(roles.principals['infrastructure-agent'].submits, catalogueDomains);
  assert.deepEqual(roles.principals['research-agent'].submits, ['Research']);
  assert.deepEqual(roles.principals['independent-evaluator'].submits, ['Research']);
  assert.deepEqual(roles.principals['data-agent'].submits, ['Data']);
  assert.deepEqual(roles.principals['strategy-operations-agent'].submits, ['Strategy']);
  assert.deepEqual(roles.principals['portfolio-agent'].submits, ['Portfolio']);
  assert.deepEqual(roles.principals['risk-reviewer'].submits, ['Risk']);
  assert.deepEqual(roles.principals['trading-operations-agent'].submits, ['Trading']);
  assert.deepEqual(roles.principals['security-agent'].submits ?? [], []);
  assert.ok(roles.principals['infrastructure-agent'].actions.includes('RelateProviderResources'));
  for (const [name, role] of Object.entries(roles.principals)) if (name !== 'operator') {
    assert.equal(role.modeler, undefined, `${name} cannot edit definitions`);
    assert.ok(!role.actions.includes('RegisterRiskPolicy'), `${name} cannot register risk policies`);
    assert.ok(!role.actions.includes('MigrateV1LedgerObject'), `${name} cannot invoke operator-only V1 migration`);
    assert.ok(role.markings.length === 0 || name === 'independent-evaluator', `${name} sees no marked outcome`);
  }
  assert.ok(!roles.principals['research-agent'].reads.includes('Portfolio') && !roles.principals['research-agent'].reads.includes('Trading'), 'research does not see accounts or positions');
  assert.ok(!roles.principals['strategy-operations-agent'].actions.includes('ApproveDeployment'), 'strategy ops cannot self-approve deployments');
  assert.ok(!roles.principals['strategy-operations-agent'].actions.includes('RecordRiskApproval'), 'strategy ops cannot create risk approvals');
  assert.ok(!roles.principals['risk-reviewer'].actions.includes('ActivateStrategy'), 'risk reviewer does not activate strategies');
  assert.ok(!roles.principals['risk-reviewer'].actions.includes('RequestResume'), 'risk reviewer does not request resume');
});

test('what V2 takes from Foundry is in the pinned engine', () => {
  const engine = new URL('../../node_modules/@mdn-foundry/engine/packages/', import.meta.url);
  const services = readFileSync(new URL('runtime/services.js', engine), 'utf8');
  for (const { capability, modules = [], services: names = [], schema = [] } of NATIVE) {
    for (const module of modules) assert.ok(existsSync(new URL(module, engine)), `${capability}: ${module}`);
    for (const name of names) assert.ok(services.includes(`register('${name}'`), `${capability}: ${name}`);
    for (const key of schema) assert.ok(key in ontologySchema.shape, `${capability}: ${key}`);
  }
});

test('one market contract separates custody, network, assets, price formation and adjudication', () => {
  const venue = {
    venueId: 'venue', title: 'Example', kind: 'exchange', exchangeModel: 'dex', chainId: 'eip155:8453',
    networkFamily: 'evm', settlementChainId: 'eip155:1', protocolId: 'factory', deploymentVersion: 'v3',
    settlementModel: 'on_chain', custodyModel: 'self_custody', capabilityRefs: ['quotes'],
  };
  const parse = (type, values) => model.parseObject({ type, id: values[model.object(type).primaryKey] }, values);
  assert.deepEqual(parse('ExecutionVenue', venue), venue);
  assert.throws(() => parse('ExecutionVenue', { ...venue, custodyModel: 'dex' }));
  assert.equal(model.links.get('ExecutionVenueCapabilities').to.type, 'ResourceCapability');
  const instrument = { instrumentId: 'sample', title: 'Sample', venueRef: 'venue', symbol: 'SAMPLE' };
  const derivativeSpec = { underlyingAssetId: 'ETH', settlementAssetId: 'USDC', payoff: 'linear', contractMultiplier: '0.01', fundingIntervalSeconds: 3600 };
  const perpetual = {
    ...instrument, productKind: 'perpetual', marketMechanism: 'order_book', pricingModel: 'index', derivativeSpec,
    assetRepresentations: [{ assetId: 'ETH', representationId: 'chain:wrapped', kind: 'wrapped', chainId: 'eip155:8453', decimals: 18 }],
  };
  assert.deepEqual(parse('Instrument', perpetual), perpetual);
  for (const patch of [{ contractMultiplier: '0.0' }, { contractMultiplier: 0.01 }, { fundingIntervalSeconds: -1 }]) {
    assert.throws(() => parse('Instrument', { ...perpetual, derivativeSpec: { ...derivativeSpec, ...patch } }));
  }
  const predictionSpec = { eventId: 'event', marketId: 'market', outcomeId: 'YES', conditionId: 'condition', tokenId: '900719925474099312345',
    rulesDigest: 'a'.repeat(64), resolutionState: 'disputed', closesAt: '2026-01-01T00:00:00Z' };
  const contract = { ...instrument, productKind: 'event_contract', pricingModel: 'order_book', predictionSpec };
  assert.deepEqual(parse('Instrument', contract), contract);
  for (const patch of [{ outcomeId: undefined }, { tokenId: 42 }, { rulesDigest: 'unknown' }, { closesAt: 'tomorrow' }]) {
    assert.throws(() => parse('Instrument', { ...contract, predictionSpec: { ...predictionSpec, ...patch } }));
  }
  for (const type of ['ExecutionVenue', 'Instrument']) {
    const mapping = document.dataSources.find(s => s.objectType === type).properties;
    for (const name of Object.keys(typeOf(type).properties)) {
      assert.equal(mapping[name], name === typeOf(type).primaryKey ? 'key' : 'properties.' + name);
    }
  }
});
