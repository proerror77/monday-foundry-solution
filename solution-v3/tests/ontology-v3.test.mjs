// MondayV3 3.0.0 comprehensive schema, metamodel, interface, Machinery, DecisionPolicy,
// Scenario, Automate, and §7.3 airgap invariant tests.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { test } from 'node:test';
import { Ontology, parseOntologySql } from '@mdn-foundry/engine/packages/ontology/model.js';
import { compileMachineryExecution } from '@mdn-foundry/engine/packages/ontology/process-definition.js';
import { ontologySchema } from '@mdn-foundry/engine/packages/ontology/schema.js';
import { saveRuleSchema, workflowSchema } from '@mdn-foundry/engine/packages/runtime/automation.js';
import { document as v2 } from '../../solution-v2/ontology/index.mjs';
import { V3_AUTOMATE_RULES } from '../automate/rules.mjs';
import { buildV3OperationsSpec } from '../integrations/operations-config.mjs';
import { DOMAINS, KEYS, document } from '../ontology/index.mjs';
import { V3_MACHINERY } from '../ontology/machinery.mjs';
import { V3_SOURCE_TYPES } from '../resources/sources.mjs';

const model = new Ontology(document);
const roles = JSON.parse(readFileSync(new URL('../policies/roles.json', import.meta.url), 'utf8'));
const builtPkg = JSON.parse(readFileSync(new URL('../package/mondayv3.package.json', import.meta.url), 'utf8'));
const builtImplBytes = readFileSync(new URL('../package/implementation.mjs', import.meta.url), 'utf8');

test('MondayV3 3.0.2 compiles cleanly as its own release distinct from MondayV2', () => {
  ontologySchema.parse(document);
  assert.deepEqual([model.document.id, model.document.version], ['MondayV3', '3.0.2']);
  assert.notEqual(model.document.id, v2.id, 'V2 stays untouched until cutover is approved');
  assert.equal(builtPkg.digest, model.digest, 'Built mondayv3.package.json matches live model digest');
  assert.equal(DOMAINS.map((d) => d.apiName).join(','), 'Market,Trading,Opportunity,Strategy,Risk,Research');
  assert.ok(model.document.objectTypes.length < v2.objectTypes.length, 'V3 is significantly slimmer than V2');
});

test('Zero hardcoded ETH/WETH/USDT currency property names exist anywhere in MondayV3', () => {
  const forbiddenPropName = /(?:Eth|Weth|Usdt|Wei)$/;
  for (const type of model.document.objectTypes) {
    for (const propName of Object.keys(type.properties)) {
      assert.doesNotMatch(
        propName,
        forbiddenPropName,
        `${type.apiName}.${propName} must be asset-agnostic (use MoneyAmount/DecimalString instead)`,
      );
    }
  }
});

test('Rich Foundry metamodel is genuinely activated (ValueTypes, StructTypes, SharedProperties, Bitemporal, TimeSeries, Derived, Classification)', () => {
  assert.equal(document.valueTypes.length, 12);
  assert.equal(document.structTypes.length, 10);
  assert.equal(document.sharedProperties.length, 12);

  const bitemporal = document.objectTypes.filter((o) => o.bitemporal).map((o) => o.apiName);
  for (const name of ['ExecutionVenue', 'Instrument', 'Market', 'PortfolioSnapshot', 'StrategyVersion', 'StrategyDeployment', 'RiskPolicy', 'RiskLimit', 'DatasetVersion']) {
    assert.ok(bitemporal.includes(name), `${name} must be bitemporal`);
  }

  const tsProps = [];
  const derivedProps = [];
  const classifiedTypes = [];
  for (const o of model.resolvedDocument.objectTypes) {
    if (o.classificationProperty) classifiedTypes.push(o.apiName);
    for (const [propName, prop] of Object.entries(o.properties)) {
      if (['eigos-timeseries', 'eigos-timeseries-ref'].includes(prop.schema?.format)) {
        tsProps.push(`${o.apiName}.${propName}`);
      }
      if (prop.derived) {
        derivedProps.push(`${o.apiName}.${propName}`);
      }
    }
  }
  assert.ok(tsProps.length >= 8, `expected >= 8 TimeSeries properties, got ${tsProps.length}`);
  assert.ok(derivedProps.length >= 10, `expected >= 10 Derived properties, got ${derivedProps.length}`);
  assert.deepEqual(classifiedTypes.sort(), ['DataExposureRecord', 'EvaluationReport', 'LearningDirective']);
});

test('Every Domain Interface has >= 2 concrete implementors, inheritance expands cleanly, and consumers exist', () => {
  const domainIfaces = ['Observable', 'EvidenceBacked', 'PointInTimeObservation', 'Reconcilable', 'RiskBearing', 'Reviewable'];
  for (const iface of domainIfaces) {
    const impls = model.concreteTypes(iface);
    assert.ok(impls.length >= 2, `Interface ${iface} must have >= 2 implementors, got ${impls}`);
  }
  // Verify PointInTimeObservation inherits both Observable and EvidenceBacked automatically
  for (const type of ['MarketObservation', 'PortfolioSnapshot', 'ExecutionQualityRollup']) {
    assert.ok(model.implements(type, 'PointInTimeObservation'));
    assert.ok(model.implements(type, 'Observable'));
    assert.ok(model.implements(type, 'EvidenceBacked'));
  }
  // Verify Reviewable interface enforces links.reviews and actions.openReview
  const reviewable = model.interfaces.get('Reviewable');
  assert.equal(reviewable.links.reviews.target, 'OperationalReview');
  assert.equal(reviewable.actions.openReview.objectParameters.target, 'Reviewable');

  // Verify every AgentProfile exposes Interfaces
  assert.equal(document.agentProfiles.length, 6);
  for (const profile of document.agentProfiles) {
    assert.ok((profile.interfaces?.length ?? 0) >= 3, `${profile.apiName} must declare interfaces`);
  }
});

test('Declarative ontology_sql Functions compile cleanly, quote camelCase identifiers for DataFusion, and target Interfaces and core trading types', () => {
  const sqlFns = document.functionTypes.filter((f) => f.implementation?.kind === 'ontology_sql');
  assert.equal(sqlFns.length, 6);
  const queriedInterfaces = new Set();
  for (const fn of sqlFns) {
    const parsed = parseOntologySql(fn.implementation.sql, model);
    // Strip single- and double-quoted literals/identifiers so any unquoted camelCase column
    // (which DataFusion would fold to lowercase) fails this test immediately.
    const unquoted = fn.implementation.sql.replace(/"[^"]*"|'[^']*'/g, ' ');
    assert.doesNotMatch(
      unquoted,
      /\b[a-z]+[A-Z][A-Za-z0-9]*\b/,
      `${fn.apiName} must double-quote every camelCase identifier for DataFusion case sensitivity`,
    );
    for (const iface of parsed.interfaces) queriedInterfaces.add(iface);
  }
  for (const required of ['Observable', 'EvidenceBacked', 'Reconcilable', 'ProcessLog']) {
    assert.ok(queriedInterfaces.has(required), `ontology_sql Functions should query Interface ${required}`);
  }
});

test('Scenarios, DecisionPolicies, Reservations, and Machinery SLAs/metrics are wired natively', () => {
  assert.ok(model.objects.has('OntologyScenario'));
  assert.ok(model.interfaces.has('Scenario'));
  for (const name of ['SubmitScenarioReview', 'ApproveScenarioReview', 'RejectScenarioReview', 'ApplyAllocationScenario', 'ApplyRiskPolicyScenario']) {
    assert.ok(model.actions.has(name), `missing Scenario action ${name}`);
  }

  assert.equal(document.decisionPolicies.length, 3);
  assert.ok(model.implements('DecisionLog', 'DecisionRecord'));
  assert.ok(model.implements('DecisionObservation', 'DecisionOutcomeObservation'));

  const reservationActions = document.actionTypes.filter((a) => a.reservation);
  assert.deepEqual(
    reservationActions.map((a) => `${a.apiName}:${a.reservation.state}`),
    [
      'HoldComputeBudgetReservation:held',
      'CommitComputeBudgetReservation:committed',
      'ReleaseComputeBudgetReservation:released',
    ],
  );
  assert.equal(model.actions.get('HoldComputeBudgetReservation').parameters.properties.allocations.items.properties.resource.type, 'object');
  assert.equal(model.actions.get('ReleaseComputeBudgetReservation').parameters.properties.allocations.maxItems, 0);
  // Standing Portfolio must not accumulate unbounded PortfolioSnapshot relations (AGENTS.md L33).
  assert.equal(model.links.has('PortfolioSnapshotPortfolio'), false);

  const compiled = compileMachineryExecution(model);
  assert.equal(compiled.byType.size, V3_MACHINERY.length);
  const leaseLog = model.object('ComputeLeaseStateLog');
  assert.equal(leaseLog.machinery.metrics.node.aggregation.op, 'sum');
  assert.equal(leaseLog.machinery.metrics.node.aggregation.property, 'estimatedCost');
  assert.ok(leaseLog.machinery.states.some((s) => s.name === 'BudgetReserved' && s.dwellSeconds === 3600));
});

test('Automate rules (including Interface-level Reconcilable rule) validate against engine schemas', () => {
  assert.equal(V3_AUTOMATE_RULES.length, 6);
  let hasInterfaceRule = false;
  for (const entry of V3_AUTOMATE_RULES) {
    workflowSchema.parse(entry.workflow);
    saveRuleSchema.parse({ ...entry.rule, workflow: '00000000-0000-4000-8000-000000000001' });
    if (model.interfaces.has(entry.rule.query.type)) hasInterfaceRule = true;
  }
  assert.ok(hasInterfaceRule, 'At least one Automate rule must query an Interface directly');
});

test('§7.3 airgap invariant: zero external effects, zero hot-path ledger mutations, zero imports/IO in bundled implementation', async () => {
  const forbiddenTargets = new Set(['Order', 'Fill', 'Position', 'Balance', 'RiskLimit']);
  for (const action of document.actionTypes) {
    assert.equal(action.effects, undefined, `${action.apiName} must not declare external dispatch effects`);
    for (const targetType of Object.values(action.objectParameters)) {
      assert.ok(!forbiddenTargets.has(targetType), `${action.apiName} must never mutate ${targetType}`);
    }
    assert.doesNotMatch(action.apiName, /PlaceOrder|CancelOrder|SetRiskLimit|ModifyRiskLimit|ExecuteTrade|SignTransaction/i);
  }

  assert.ok(!/^\s*import\s+/m.test(builtImplBytes), 'built implementation.mjs must import nothing');
  assert.ok(!/\bfetch\s*\(|\bchild_process\b|\bexecFile\b/.test(builtImplBytes), 'built implementation.mjs must do zero external I/O');

  const builtMod = await import('../package/implementation.mjs');
  const { handlers, sources } = builtMod.register();
  const nonSqlFns = document.functionTypes
    .filter((f) => f.implementation?.kind !== 'ontology_sql')
    .map((f) => f.apiName)
    .sort();
  assert.deepEqual([...handlers.keys()].sort(), nonSqlFns, '1:1 handler parity with all non-SQL FunctionTypes');
  assert.equal(sources.size, V3_SOURCE_TYPES.length, '1:1 read-only source projection parity');

  // Verify operations spec covers every source with sync schedules and quarantine enabled
  const ops = buildV3OperationsSpec();
  assert.equal(ops.pipelineSyncSchedules.length, V3_SOURCE_TYPES.length);
  assert.ok(ops.pipelineSyncSchedules.every((s) => s.quarantineOnSchemaError === true));
  assert.equal(ops.timeSeriesSyncs.length, 4);
  assert.ok(ops.semanticSearchIndexes.length >= 4);
  assert.ok(ops.savedObjectSets.length >= 5);

  // Verify RBAC roles align with V3 domains and markings
  assert.deepEqual(Object.keys(roles.markedTypes).sort(), ['EvaluationReport', 'LearningDirective']);
  assert.equal(new Set(KEYS.map((k) => k.link)).size, KEYS.length);
});

test('MarketObservation validates EVM hex and Solana Base58 blockHash plus optional slot and commitment, failing closed on malformed inputs', () => {
  const baseObs = {
    observationId: 'src:obs:solana:482444719',
    title: 'Solana Raydium CLMM swap observation',
    marketRef: 'src:market:solana:raydium:pool1',
    eventAt: '2026-12-17T03:20:00Z',
    knownAt: '2026-12-17T03:20:01Z',
    evidenceDigest: 'a'.repeat(64),
    sourceSystem: 'gmgn-collector',
    observationKind: 'swap',
  };

  // 1. EVM 0x 64-hex blockHash remains valid without slot/commitment.
  const evm = model.parseObject(
    { type: 'MarketObservation', id: 'src:obs:evm:1' },
    {
      ...baseObs,
      observationId: 'src:obs:evm:1',
      blockNumber: '21000042',
      blockHash: '0x' + 'ab'.repeat(32),
    },
  );
  assert.equal(evm.blockHash, '0x' + 'ab'.repeat(32));

  // 2. Solana Base58 blockHash (32..44 chars) + slot + commitment all validate.
  for (const commitment of ['processed', 'confirmed', 'finalized']) {
    const sol = model.parseObject(
      { type: 'MarketObservation', id: `src:obs:sol:${commitment}` },
      {
        ...baseObs,
        observationId: `src:obs:sol:${commitment}`,
        blockHash: '5eykt4UsFv8P8NJdTREpY1vzqKqZKvdpKuc147dw2N9d',
        slot: 482444719,
        commitment,
      },
    );
    assert.equal(sol.blockHash, '5eykt4UsFv8P8NJdTREpY1vzqKqZKvdpKuc147dw2N9d');
    assert.equal(sol.slot, 482444719);
    assert.equal(sol.commitment, commitment);
  }

  // 3. Malformed blockHash values fail closed.
  const badHashes = [
    '',
    '0x1234',
    '0x' + 'a'.repeat(63),
    '0x' + 'a'.repeat(65),
    '0x' + 'g'.repeat(64),
    'shortBase58Hash',
    '5eykt4UsFv8P8NJdTREpY1vzqKqZKvdpKuc147dw2N9dExtra',
    '0OIl1111111111111111111111111111111111111111',
    '5eykt4UsFv8P8NJdTREpY1vzqKqZKvdp 123',
  ];
  for (const badHash of badHashes) {
    assert.throws(
      () => model.parseObject(
        { type: 'MarketObservation', id: 'src:obs:bad' },
        { ...baseObs, observationId: 'src:obs:bad', blockHash: badHash },
      ),
      `must reject malformed blockHash '${badHash}'`,
    );
  }

  // 4. Negative/non-integer slot and unknown commitment fail closed.
  for (const badSlot of [-1, 1.5, '482444719']) {
    assert.throws(
      () => model.parseObject(
        { type: 'MarketObservation', id: 'src:obs:bad-slot' },
        { ...baseObs, observationId: 'src:obs:bad-slot', slot: badSlot },
      ),
      `must reject invalid slot '${badSlot}'`,
    );
  }
  for (const badCommitment of ['', 'latest', 'safe', 'FINALIZED']) {
    assert.throws(
      () => model.parseObject(
        { type: 'MarketObservation', id: 'src:obs:bad-commit' },
        { ...baseObs, observationId: 'src:obs:bad-commit', commitment: badCommitment },
      ),
      `must reject invalid commitment '${badCommitment}'`,
    );
  }
});
