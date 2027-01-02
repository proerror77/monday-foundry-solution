import assert from 'node:assert/strict';
import { test } from 'node:test';
import { automationRule } from '../../docker/bootstrap.mjs';
import { V3_AUTOMATE_RULES } from '../automate/rules.mjs';
import {
  applyMondayV3RoleGrantsToMemoryStore, computeMondayV3RoleGrants, loadBuiltMondayV3Package,
} from '../../scripts/install-monday-v3.mjs';

const { model, roles } = loadBuiltMondayV3Package();
const plan = computeMondayV3RoleGrants({ model, roles });
const profiles = {
  'research-agent': 'ResearchAgent',
  'independent-evaluator': 'IndependentEvaluatorAgent',
  'market-intelligence-agent': 'MarketIntelligenceAgent',
  'portfolio-risk-agent': 'PortfolioRiskAgent',
  'strategy-deployment-agent': 'StrategyDeploymentAgent',
  'trading-operations-agent': 'TradingOperationsAgent',
};
const granted = (principal, permission) => principal.grants.filter(g => g.permission === permission).map(g => g.resource);

test('Only operator ingests streams and inventory or executes all functions', () => {
  const { operator } = plan.principals;
  const sources = granted(operator, 'ingest_source');
  for (const name of model.sources.keys()) assert.ok(sources.includes('MondayV3/datasource/' + name));
  assert.equal(sources.length, model.sources.size + 2);
  assert.equal(granted(operator, 'execute_function').length, model.functions.size);
  for (const [name, profileName] of Object.entries(profiles)) {
    const role = roles.principals[name];
    assert.deepEqual(role.submits, [], name);
    assert.deepEqual(granted(plan.principals[name], 'ingest_source'), [], name);
    const profile = model.document.agentProfiles.find(p => p.apiName === profileName);
    const expected = new Set(profile.functions);
    for (const action of role.actions.map(a => model.action(a))) {
      if (action.function) expected.add(action.function);
      for (const criterion of action.submissionCriteria) expected.add(criterion.function);
    }
    if (role.actions.includes('ApproveScenarioReview') || role.actions.some(a => /^Apply.*Scenario$/.test(a))) {
      for (const policy of model.document.decisionPolicies) {
        expected.add(policy.matchFunction);
        expected.add(policy.evaluateOutcomeFunction);
      }
    }
    if (expected.has('QueryResearchKnowledgeNetwork')) expected.add('embedTextLocal');
    const actual = granted(plan.principals[name], 'execute_function').map(s => s.split('/').at(-1));
    assert.deepEqual(new Set(actual), expected, name);
  }
});

test('Explicit source grants are scoped to one validated source and never imply inventory access', () => {
  const withRole = patch => {
    const spec = structuredClone(roles);
    Object.assign(spec.principals['market-intelligence-agent'], patch);
    return computeMondayV3RoleGrants({ model, roles: spec, ontologyId: 'MondayV3Sandbox' });
  };
  const scoped = withRole({ ingestSources: ['MarketSource'] });
  assert.deepEqual(granted(scoped.principals['market-intelligence-agent'], 'ingest_source'),
    ['MondayV3Sandbox/datasource/MarketSource']);
  const legacy = withRole({ submits: ['Risk', 'Market'], ingestSources: undefined });
  assert.deepEqual(granted(legacy.principals['market-intelligence-agent'], 'ingest_source'), []);
  for (const ingestSources of ['MarketSource', null, ['MissingSource'], ['RiskPolicySource'], ['ValidationSplitSource'],
    ['EvaluationReportSource'], ['OpportunitySource'], ['PlaybookProgramSource'], ['ExecutionReceiptSource'],
    ['TradingMandateSource'], ['MarketSource', 'DecisionObservationSource']]) {
    assert.throws(() => withRole({ ingestSources }), /ingestSources/);
  }
});

test('Upgrading revokes old agent stream, inventory and function grants only in the target ontology', () => {
  const { subject } = plan.principals['market-intelligence-agent'];
  const inventory = granted(plan.principals.operator, 'ingest_source').find(r => r.includes('/connection-secret/'));
  assert.ok(inventory);
  const previous = [
    { subject, resource: 'MondayV3/function/QueryFactorFactoryStatus', permission: 'execute_function' },
    { subject, resource: 'MondayV3/datasource/OpportunitySource', permission: 'ingest_source' },
    { subject, resource: inventory, permission: 'ingest_source' },
    { subject, resource: 'MondayV3/function/CompileMandateToRustBundle', permission: 'execute_function' },
  ];
  const unrelated = { ...previous[1], resource: 'MondayV3Sandbox/datasource/OpportunitySource' };
  const store = { resourceGrants: [...previous, unrelated] };
  const summary = applyMondayV3RoleGrantsToMemoryStore(store, plan);
  assert.equal(summary.revokedStaleGrantsCount, previous.length);
  assert.deepEqual(new Set(summary.revokedStaleGrants), new Set(previous));
  assert.deepEqual(store.resourceGrants.filter(g => g.subject === subject),
    [unrelated, ...plan.desiredGrantsFlat.filter(g => g.subject === subject)]);
  const repeated = applyMondayV3RoleGrantsToMemoryStore(store, plan);
  assert.equal(repeated.revokedStaleGrantsCount, 0);
  assert.deepEqual(repeated.revokedStaleGrants, []);
});

test('Docker Automate preserves field watches and explicit removal triggers on compare and write', () => {
  for (const name of ['ReviewMarginBufferDrop', 'ReviewVenueApiSurfaceDrift']) {
    const { rule } = V3_AUTOMATE_RULES.find(spec => spec.rule.name === name);
    const desired = automationRule(rule, 'workflow-id');
    assert.ok(desired.onModified?.watch.length);
    assert.deepEqual(desired.onModified, rule.onModified);
    assert.deepEqual(automationRule(desired, desired.workflow), desired);
    for (const onRemoved of [true, false]) {
      assert.deepEqual(automationRule({ ...rule, onRemoved }, 'workflow-id'), { ...desired, onRemoved });
    }
  }
});
