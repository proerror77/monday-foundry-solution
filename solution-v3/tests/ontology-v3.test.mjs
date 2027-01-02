// MondayV3 3.1.0 comprehensive schema, metamodel, orthogonal Market/Instrument separation,
// Platform Resource decoupling, 7 Domain Interfaces, Algebraic Object Sets, Machinery,
// DecisionPolicy, Scenario, Automate, and §7.3 airgap invariant tests.
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { test } from 'node:test';
import { DatabaseSync } from 'node:sqlite';
import { matchesPredicate } from '@mdn-foundry/engine/packages/runtime/query-filter.js';
import { Ontology, parseOntologySql } from '@mdn-foundry/engine/packages/ontology/model.js';
import { compileMachineryExecution } from '@mdn-foundry/engine/packages/ontology/process-definition.js';
import { ontologySchema } from '@mdn-foundry/engine/packages/ontology/schema.js';
import { objectViewSchema } from '@mdn-foundry/engine/packages/runtime/applications.js';
import { saveRuleSchema, workflowSchema } from '@mdn-foundry/engine/packages/runtime/automation.js';
import { registerDataHealthCheckSchema } from '@mdn-foundry/engine/packages/runtime/data-health.js';
import { loadInstallation } from '@mdn-foundry/engine/packages/runtime/installation.js';
import { setExpressionSchema } from '@mdn-foundry/engine/packages/runtime/object-sets.js';
import { semanticConfigureSchema } from '@mdn-foundry/engine/packages/runtime/semantic.js';
import { semanticIndexBinding } from '@mdn-foundry/engine/packages/runtime/semantic-publication.js';
import { V3_AUTOMATE_RULES } from '../automate/rules.mjs';
import {
  buildCanonicalLinearPerpRecords,
  buildCanonicalPredictionEventContract,
  canonicalPerpFundingSeriesId,
  canonicalPerpMarketId,
  canonicalPerpPriceSeriesId,
  canonicalVenueSettlementUnitId,
  derivePerpPrecisionSpec,
  isOpaquePredictionTokenId,
  normalizePerpMarketKey,
  parseKalshiTickerExpiryIso,
  unwrapQuotedAssetMultiplier,
  validateMarketDomainInvariants,
  wireSpotPerpInstrumentParity,
} from '../integrations/market-primitives.mjs';
import { buildV3OperationsSpec } from '../integrations/operations-config.mjs';
import { DOMAINS, KEYS, REFERENCES, V3_DOMAIN_RELATIONS, document } from '../ontology/index.mjs';
import { V3_MACHINERY } from '../ontology/machinery.mjs';
import { V3_MULTI_CLOUD_ENDPOINTS, V3_SOURCE_TYPES } from '../resources/sources.mjs';

const model = new Ontology(document);
const roles = JSON.parse(readFileSync(new URL('../policies/roles.json', import.meta.url), 'utf8'));
const builtPkg = JSON.parse(readFileSync(new URL('../package/mondayv3.package.json', import.meta.url), 'utf8'));
const builtImplBytes = readFileSync(new URL('../package/implementation.mjs', import.meta.url), 'utf8');

test('MondayV3 3.20.3 compiles cleanly with 37 orthogonal business objects (+ Scenario + 5 ProcessLogs) across 7 domains and Chinese metadata', () => {
  ontologySchema.parse(document);
  assert.deepEqual([model.document.id, model.document.version], ['MondayV3', '3.20.3']);
  assert.equal(builtPkg.digest, model.digest, 'Built mondayv3.package.json matches live model digest');
  assert.equal(DOMAINS.map((d) => d.apiName).join(','), 'Market,Opportunity,Strategy,Trading,Risk,Research,Operations');

  // Verify Palantir Pattern-A domain isolation: Market stays pure (7 objects), Operations holds exchange API surfaces & notices (2 objects)
  const marketGroup = model.document.typeGroups.find((g) => g.apiName === 'Market');
  const opsGroup = model.document.typeGroups.find((g) => g.apiName === 'Operations');
  assert.deepEqual(
    marketGroup?.objectTypes,
    ['Underlying', 'SettlementUnit', 'TransferCorridor', 'Instrument', 'ExecutionVenue', 'Market', 'MarketRegime'],
  );
  assert.deepEqual(opsGroup?.objectTypes, ['VenueApiSurface', 'VenueApiChangeNotice']);
  assert.equal(roles.principals['research-agent'].reads.includes('Operations'), false, 'Research agent stays isolated from Operations');
  assert.equal(roles.principals['independent-evaluator'].reads.includes('Operations'), false, 'Independent evaluator stays isolated from Operations');
  assert.equal(roles.principals['trading-operations-agent'].reads.includes('Operations'), true);

  // 37 core business objects (+ ResearchRun + HistoricalDataSource + TransferCorridor + VenueApiSurface + VenueApiChangeNotice + Factor + FactorVersion + FactorFactoryRun + ResearcherVersion + ResearchTrajectory + ResearchEfficiency + ImprovementDecision) + 1 OntologyScenario + 5 Machinery ProcessLogs = 43 total objectTypes
  assert.equal(model.document.objectTypes.length, 43);
  assert.equal(model.document.linkTypes.length, 88);
  assert.ok(model.links.has('StudyParentStudy'));
  const trial = model.object('ResearchRun');
  assert.ok(model.implements('ResearchRun', 'EvidenceBacked'));
  assert.ok(model.navigation('Study', 'researchRuns'));
  assert.equal(model.links.get('ResearchRunStudy').from.cardinality, 'one');
  assert.equal(trial.properties.studyRef.required, true);
  for (const key of ['arm', 'variable', 'engineSha256', 'requestSha256', 'studyRevision', 'maxTrials']) {
    assert.equal(trial.properties[key].required, true);
  }
  for (const key of ['computeEndpoint', 'command', 'workerId', 'retryCount', 'jobId']) {
    assert.equal(trial.properties[key], undefined);
  }
  assert.equal(roles.principals['research-agent'].actions.includes('ApproveResearchRun'), false);
  assert.equal(model.links.get('StudyParentStudy')?.from.cardinality, 'one', 'StudyParentStudy must stay bounded one-parent per Study');
  assert.ok(model.objects.has('HistoricalDataSource'));
  assert.ok(model.links.has('OperationalReviewHistoricalDataSource'));
  assert.ok(model.objects.has('Factor'));
  assert.ok(model.objects.has('FactorVersion'));
  assert.ok(model.objects.has('FactorFactoryRun'));
  assert.ok(model.links.has('FactorFactoryRunStudy'));
  assert.equal(model.links.has('FactorFactoryRunTrainSplit'), false, 'FactorFactoryRun.trainSplitRef must stay a scalar history key');
  assert.equal(model.links.has('FactorFactoryRunInnerDevSplit'), false, 'FactorFactoryRun.innerDevSplitRef must stay a scalar history key');
  assert.ok(model.links.has('FactorLatestVersion'));
  assert.equal(model.links.get('FactorLatestVersion')?.from.cardinality, 'one', 'FactorLatestVersion must stay O(1) one-cardinality');
  assert.equal(model.links.has('FactorVersionFactor'), false, 'FactorVersion must use scalar key factorRef and never add unbounded reverse versions relation on Factor');
  assert.equal(model.object('FactorVersion').properties.factorRef?.required, true, 'FactorVersion.factorRef must remain a required scalar key');
  for (const link of model.links.values()) {
    assert.equal(
      link.to.type === 'Factor' && link.to.name === 'versions',
      false,
      `Unbounded Factor.versions reverse navigation must not exist (found ${link.apiName})`,
    );
  }
  assert.deepEqual([...model.links.values()].filter(link => link.from.type === 'FactorVersion'), []);
  for (const [type, nav] of [
    ['Market', 'regimes'], ['Market', 'opportunityLegs'], ['TradingMandate', 'discoveredOpportunities'],
    ['PlaybookProgram', 'matchedOpportunities'], ['ValidationSplit', 'factorVersions'], ['Study', 'factorVersions'],
    ['EvaluationReport', 'evaluatedFactorVersions'], ['LearningDirective', 'falsifiedFactorVersions'],
    ['PlaybookProgram', 'consumedFactorVersions'],
  ]) assert.throws(() => model.navigation(type, nav), undefined, type + '.' + nav);
  assert.equal(model.links.get('MarketLastRegime').from.cardinality, 'one');
  assert.equal(model.navigation('Market', 'lastRegime').target, 'MarketRegime');
  assert.equal(model.navigation('Opportunity', 'legs').target, 'OpportunityLeg');
  for (const [type, field] of [['MarketRegime', 'marketRef'], ['OpportunityLeg', 'marketRef'], ['FactorVersion', 'splitRef']]) {
    assert.equal(model.object(type).properties[field].required, true);
  }
  for (const key of ['evaluationReportRefs', 'consumedByProgramRefs']) {
    const { schema } = model.object('FactorVersion').properties[key];
    assert.equal(schema.type, 'array');
    assert.equal(schema.uniqueItems, true);
    assert.equal(schema.items.type, 'string');
  }
  assert.ok(model.objects.has('TransferCorridor'));
  assert.ok(model.objects.has('VenueApiSurface'));
  assert.ok(model.objects.has('VenueApiChangeNotice'));
  assert.ok(model.links.has('TransferCorridorFromUnit'));
  assert.ok(model.links.has('TransferCorridorToUnit'));
  assert.ok(model.links.has('VenueApiSurfaceVenue'));
  assert.ok(model.links.has('VenueApiChangeNoticeVenue'));
  assert.ok(model.links.has('VenueApiChangeNoticeSurface'));
  assert.ok(model.links.has('OperationalReviewVenueApiSurface'));
  assert.ok(model.links.has('OperationalReviewVenueApiChangeNotice'));
  assert.ok(model.objects.has('ResearcherVersion'));
  assert.ok(model.objects.has('ResearchTrajectory'));
  assert.ok(model.objects.has('ResearchEfficiency'));
  assert.ok(model.objects.has('ImprovementDecision'));
  assert.equal(model.object('ResearcherVersion').bitemporal, true, 'ResearcherVersion must use engine-native bitemporal history');
  assert.equal(model.object('ResearcherVersion').properties.statusLedgerJson, undefined, 'ResearcherVersion must not embed statusLedgerJson array');
  assert.equal(model.links.has('ResearcherVersionParent'), false, 'ResearcherVersion.parentVersionRef must stay a scalar history key (zero unbounded fan-out link)');

  // Every typeGroup and objectType has Chinese displayName
  for (const g of model.document.typeGroups) {
    assert.match(g.displayName, /[\u4e00-\u9fff]/, `typeGroup ${g.apiName} must have Chinese displayName`);
  }
  for (const o of model.document.objectTypes) {
    if (o.apiName === 'OntologyScenario') continue;
    assert.match(o.displayName, /[\u4e00-\u9fff]/, `objectType ${o.apiName} must have Chinese displayName`);
  }
});

test('Orthogonal Market/Instrument separation & Platform Resource eviction invariants hold', () => {
  // Instrument must NEVER carry venueRef (venue lives strictly on Market = Venue × Instrument × SettlementUnit)
  const instrument = model.object('Instrument');
  assert.equal(instrument.properties.venueRef, undefined, 'Instrument must be strictly venue-free');
  assert.ok(model.links.has('InstrumentUnderlying'));
  assert.ok(model.links.has('InstrumentComponent'), 'Recursive synthetic composition link must exist');
  assert.ok(model.links.has('InstrumentParity'), 'Cross-instrument parity link must exist');

  // Underlying supports prediction-market logical constraint edges
  assert.ok(model.links.has('UnderlyingMutuallyExclusive'));
  assert.ok(model.links.has('UnderlyingImplies'));

  // Infrastructure/Data/Compute plumbing tables are evicted to native Foundry Resources
  const evictedTypes = [
    'RuntimeDeployment', 'DataSource', 'Dataset', 'DatasetVersion', 'DataQualityIncident',
    'Budget', 'ComputeLease', 'ComputeJob', 'TrainingRun', 'Artifact', 'MarketObservation', 'PortfolioSnapshot',
    'Order', 'Fill', 'RiskLimit', 'Strategy', 'StrategyVersion', 'StrategyValidation',
  ];
  for (const retired of evictedTypes) {
    assert.equal(model.objects.has(retired), false, `${retired} must be evicted from Ontology business graph`);
  }
  assert.equal(model.links.has('ExecutionTelemetryMandate'), false, 'Time-windowed ExecutionTelemetry must not fan out standing-object relations');
  assert.equal(model.links.has('ExecutionTelemetryPortfolio'), false);
  assert.equal(model.links.has('ExecutionTelemetryMarket'), false);
  assert.equal(model.links.has('ExecutionReceiptMandate'), false, 'High-frequency ExecutionReceipt must use key-only mandateRef and never fan out unbounded mandate links');
  assert.ok(model.object('ExecutionReceipt').properties.mandateRef, 'ExecutionReceipt must expose key-only mandateRef provenance field');
  assert.equal(V3_MULTI_CLOUD_ENDPOINTS.length, 1, 'Only real verified reachable ComputeEndpoints are declared (zero fake cloud placeholders)');
  for (const ep of V3_MULTI_CLOUD_ENDPOINTS) {
    assert.doesNotMatch(ep.endpointUrl, /colab\.research\.google\.com|aiplatform\.googleapis\.com|aliyuncs\.com|amazonaws\.com/, 'No placeholder cloud URLs permitted');
  }
});

test('Zero hardcoded ETH/WETH/USDT currency property names exist anywhere in MondayV3 3.1.0', () => {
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
  assert.equal(document.structTypes.length, 19);
  assert.equal(document.sharedProperties.length, 12);

  const bitemporal = document.objectTypes.filter((o) => o.bitemporal).map((o) => o.apiName);
  for (const name of ['Instrument', 'ExecutionVenue', 'VenueApiSurface', 'Market', 'PlaybookProgram', 'TradingMandate', 'RiskPolicy']) {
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
  const pricingSurface = document.structTypes.find((s) => s.apiName === 'PricingSurfaceSpec');
  assert.equal(pricingSurface.fields.fundingRateBps8h, undefined, 'Legacy hardcoded 8h funding field must be removed');
  for (const fieldName of ['fundingRateBps', 'fundingIntervalHours', 'nextFundingAt', 'fundingRateBpsPerHour', 'fundingAprPct', 'basisBps', 'volume24hUsd']) {
    assert.ok(pricingSurface.fields[fieldName], `PricingSurfaceSpec must declare ${fieldName}`);
  }
  assert.ok(tsProps.includes('Market.fundingSeriesRef'), 'Market must declare fundingSeriesRef native TimeSeries');
  assert.ok(tsProps.length >= 7, `expected >= 7 TimeSeries properties, got ${tsProps.length}`);
  assert.ok(derivedProps.length >= 7, `expected >= 7 Derived properties, got ${derivedProps.length}`);
  assert.deepEqual(classifiedTypes.sort(), ['EvaluationReport', 'LearningDirective', 'ValidationSplit']);
});

test('Every Domain Interface has >= 2 concrete implementors, inheritance expands cleanly, and consumers exist', () => {
  const domainIfaces = ['ExecutionSurface', 'Observable', 'EvidenceBacked', 'PointInTimeObservation', 'Reconcilable', 'RiskBearing', 'Reviewable'];
  for (const iface of domainIfaces) {
    const impls = model.concreteTypes(iface);
    assert.ok(impls.length >= 2, `Interface ${iface} must have >= 2 implementors, got ${impls}`);
  }
  for (const type of ['MarketRegime', 'ExecutionTelemetry']) {
    assert.ok(model.implements(type, 'PointInTimeObservation'));
    assert.ok(model.implements(type, 'Observable'));
    assert.ok(model.implements(type, 'EvidenceBacked'));
  }
  for (const type of ['ExecutionVenue', 'Market']) {
    assert.ok(model.implements(type, 'ExecutionSurface'));
  }
  for (const type of ['Portfolio', 'PositionGroup', 'Position', 'TradingMandate', 'Opportunity']) {
    assert.ok(model.implements(type, 'RiskBearing'));
  }
  const reviewable = model.interfaces.get('Reviewable');
  assert.equal(reviewable.links.reviews.target, 'OperationalReview');
  assert.equal(reviewable.actions.openReview.objectParameters.target, 'Reviewable');

  assert.equal(document.agentProfiles.length, 6);
  for (const profile of document.agentProfiles) {
    assert.ok((profile.interfaces?.length ?? 0) >= 3, `${profile.apiName} must declare interfaces`);
  }
});

test('Declarative ontology_sql Functions compile cleanly, quote camelCase identifiers for DataFusion, and target Interfaces', () => {
  const sqlFns = document.functionTypes.filter((f) => f.implementation?.kind === 'ontology_sql');
  assert.equal(sqlFns.length, 11);
  assert.ok(sqlFns.some((f) => f.apiName === 'QueryCrossVenueFundingSurface'));
  assert.ok(sqlFns.some((f) => f.apiName === 'QueryPredictionParityOpportunities'));
  assert.ok(sqlFns.some((f) => f.apiName === 'QueryOpenVenueApiChanges'));
  assert.ok(sqlFns.some((f) => f.apiName === 'QueryActiveLearningDirectives'));
  const researchProfile = document.agentProfiles.find((p) => p.apiName === 'ResearchAgent');
  const evaluatorProfile = document.agentProfiles.find((p) => p.apiName === 'IndependentEvaluatorAgent');
  assert.ok(researchProfile?.functions?.includes('QueryActiveLearningDirectives'));
  assert.ok(researchProfile?.functions?.includes('InspectPredictionResearchDirectives'));
  assert.ok(evaluatorProfile?.functions?.includes('QueryActiveLearningDirectives'));
  assert.ok(evaluatorProfile?.functions?.includes('InspectPredictionResearchDirectives'));
  const queriedInterfaces = new Set();
  for (const fn of sqlFns) {
    const parsed = parseOntologySql(fn.implementation.sql, model);
    assert.match(fn.implementation.sql, new RegExp(' LIMIT ' + fn.implementation.maxRows + '$'), fn.apiName);
    assert.ok(fn.implementation.maxRows > 0 && fn.implementation.maxRows <= 1000);
    const unquoted = fn.implementation.sql.replace(/"[^"]*"|'[^']*'/g, ' ');
    assert.doesNotMatch(
      unquoted,
      /\b[a-z]+[A-Z][A-Za-z0-9]*\b/,
      `${fn.apiName} must double-quote every camelCase identifier for DataFusion case sensitivity`,
    );
    for (const iface of parsed.interfaces) queriedInterfaces.add(iface);
  }
  for (const required of ['Observable', 'EvidenceBacked', 'Reconcilable', 'ExecutionSurface', 'ProcessLog']) {
    assert.ok(queriedInterfaces.has(required), `ontology_sql Functions should query Interface ${required}`);
  }
});

test('All declarative SQL queries execute in SQLite against their declared model columns and respect maxRows', () => {
  const db = new DatabaseSync(':memory:');
  try {
    for (const fn of document.functionTypes.filter(f => f.implementation?.kind === 'ontology_sql')) {
      const { sql, maxRows } = fn.implementation;
      const [, table] = sql.match(/FROM "([^"]+)"/);
      const iface = model.interfaces.get(table);
      const fields = Object.keys((iface ?? model.object(table)).properties);
      // The DataFusion kernel appends this discriminator to interface views.
      if (iface) fields.push('$objectType');
      const pk = iface ? (table === 'ProcessLog' ? 'id' : 'objectKey') : model.object(table).primaryKey;
      if (iface) {
        for (const type of model.concreteTypes(table)) {
          assert.equal(model.propertyName(type, table, pk), model.object(type).primaryKey, table + '/' + type);
        }
      }
      const examples = {
        status: 'active', desiredState: 'active', paradigm: 'prediction_parity', executable: 0,
        reconciliationStatus: 'mismatch', mitigationStatus: 'open', fundingRateBpsPerHour: 1,
      };
      db.exec(`DROP TABLE IF EXISTS "${table}"; CREATE TABLE "${table}" (${fields.map(f => '"' + f + '"').join(',')})`);
      const insert = db.prepare(`INSERT INTO "${table}" VALUES (${fields.map(() => '?').join(',')})`);
      const run = reverse => {
        db.exec('DELETE FROM "' + table + '"');
        const rows = Array.from({ length: maxRows + 4 }, (_, n) => ({
          ...examples, [pk]: 'k' + String(iface ? n >> 1 : n).padStart(4, '0'),
          $objectType: n % 2 ? 'TypeB' : 'TypeA',
        }));
        for (const row of reverse ? rows.reverse() : rows) insert.run(...fields.map(field => row[field] ?? null));
        assert.equal(db.prepare(sql).all().length, maxRows, fn.apiName);
        // Read ordering keys without changing the public columns of the query.
        const keys = (iface ? '"$objectType", ' : '') + '"' + pk + '"';
        return db.prepare(sql.replace(/^SELECT /, 'SELECT ' + keys + ', ')).all();
      };
      assert.deepEqual(run(false), run(true), fn.apiName + ' tie membership changed');
      assert.ok(sql.endsWith('"' + pk + '" ASC LIMIT ' + maxRows), fn.apiName);
    }
  } finally {
    db.close();
  }
});

test('Scenarios, DecisionPolicies, Machinery SLAs, Automate rules, and Algebraic Object Sets validate against engine schemas', () => {
  assert.ok(model.objects.has('OntologyScenario'));
  assert.ok(model.interfaces.has('Scenario'));
  for (const name of ['SubmitScenarioReview', 'ApproveScenarioReview', 'RejectScenarioReview', 'ApplyMandateScenario', 'ApplyRiskPolicyScenario']) {
    assert.ok(model.actions.has(name), `missing Scenario action ${name}`);
  }

  assert.equal(document.decisionPolicies.length, 3);
  assert.ok(model.implements('DecisionLog', 'DecisionRecord'));
  assert.ok(model.implements('DecisionObservation', 'DecisionOutcomeObservation'));

  const compiled = compileMachineryExecution(model);
  assert.equal(compiled.byType.size, V3_MACHINERY.length);
  const mandateLog = model.object('TradingMandateStateLog');
  assert.ok(mandateLog.machinery.states.some((s) => s.name === 'AwaitingApproval' && s.dwellSeconds === 86_400));
  const reviewLog = model.object('OperationalReviewStatusLog');
  assert.ok(reviewLog.machinery.states.some((s) => s.name === 'pending_review' && s.dwellSeconds === 3600));

  assert.equal(V3_AUTOMATE_RULES.length, 13);
  let hasInterfaceRule = false;
  let hasOnModifiedRule = false;
  for (const entry of V3_AUTOMATE_RULES) {
    workflowSchema.parse(entry.workflow);
    saveRuleSchema.parse({ ...entry.rule, workflow: '00000000-0000-4000-8000-000000000001' });
    if (model.interfaces.has(entry.rule.query.type)) hasInterfaceRule = true;
    if (entry.rule.onModified) hasOnModifiedRule = true;
  }
  assert.ok(hasInterfaceRule, 'At least one Automate rule must query an Interface directly');
  assert.ok(hasOnModifiedRule, 'At least one Automate rule must exercise 5s onModified field-change trigger');

  const ops = buildV3OperationsSpec();
  assert.equal(ops.savedObjectSets.length, 15);
  const fundingSet = ops.savedObjectSets.find((s) => s.name.includes('Funding Arb Bounded Net > 0'));
  assert.deepEqual(fundingSet?.expression?.query?.filter, { op: 'gt', property: 'netEdgeBps', value: 0 });
  const predSet = ops.savedObjectSets.find((s) => s.name.includes('Prediction Parity Bounded Net > 0'));
  assert.deepEqual(predSet?.expression?.query?.filter, { op: 'gt', property: 'netEdgeBps', value: 0 });
  const opsUsed = new Set();
  for (const saved of ops.savedObjectSets) {
    assert.equal(saved.mode, 'dynamic', `Saved Object Set ${saved.name} must be dynamic`);
    const parsed = setExpressionSchema.parse(saved.expression);
    opsUsed.add(parsed.op);
  }
  for (const expectedOp of ['difference', 'intersection', 'union', 'traverse', 'query']) {
    assert.ok(opsUsed.has(expectedOp), `Algebraic Object Sets must exercise ${expectedOp}`);
  }

  // Every ObjectView validates against objectViewSchema, covers all 37 core business objects, and excludes raw *Ref backing columns
  assert.equal(ops.objectViews.length, 37);
  const coreBusinessTypes = DOMAINS.flatMap((d) => d.types.map((t) => t.apiName));
  assert.deepEqual(ops.objectViews.map((v) => v.type).sort(), [...coreBusinessTypes].sort());
  for (const view of ops.objectViews) {
    const parsed = objectViewSchema.parse({ ...view, revision: 0 });
    const objDef = model.object(parsed.type);
    for (const field of parsed.properties) {
      model.propertyName(parsed.type, parsed.type, field);
      assert.notEqual(field, objDef.primaryKey, `${parsed.type} ObjectView must not duplicate primaryKey in properties`);
      assert.notEqual(field, objDef.titleProperty, `${parsed.type} ObjectView must not duplicate titleProperty in properties`);
      assert.notEqual(
        objDef.properties[field]?.renderHints?.hidden,
        true,
        `${parsed.type}.${field} is a hidden relation backing key and must be exposed via links instead of properties`,
      );
    }
    for (const link of parsed.links) model.navigation(parsed.type, link);
    for (const action of parsed.actions) model.action(action);
  }

  // Declarative EditPolicies preserve fail-closed user_wins on Opportunity.executable while letting
  // the FundingArbScreeningGraph source stream refresh diagnostic & cost fields via latest_value.
  assert.ok(Array.isArray(ops.editPolicies) && ops.editPolicies.length >= 1);
  const oppPolicy = ops.editPolicies.find((ep) => ep.type === 'Opportunity');
  assert.ok(oppPolicy, 'Opportunity editPolicy must be declared in buildV3OperationsSpec()');
  assert.equal(oppPolicy.policy, 'user_wins');
  assert.deepEqual(oppPolicy.propertyPolicies, {
    rejectionReason: 'latest_value',
    riskState: 'latest_value',
    costBreakdown: 'latest_value',
  });
  for (const prop of Object.keys(oppPolicy.propertyPolicies)) {
    model.propertyName('Opportunity', 'Opportunity', prop);
  }
  assert.equal(Object.hasOwn(oppPolicy.propertyPolicies, 'executable'), false, 'Opportunity.executable must remain user_wins');

  // Every declared DataHealthCheck validates against @mdn-foundry/engine registerDataHealthCheckSchema
  assert.equal(ops.dataHealthChecks.length, 5);
  for (const check of ops.dataHealthChecks) {
    registerDataHealthCheckSchema.parse(check);
  }
});

test('§7.3 airgap invariant: zero external effects, zero hot-path ledger mutations, zero imports/IO in bundled implementation', async () => {
  const forbiddenTargets = new Set(['Position', 'Balance', 'MarginAccount']);
  for (const action of document.actionTypes) {
    assert.equal(action.effects, undefined, `${action.apiName} must not declare external dispatch effects`);
    for (const targetType of Object.values(action.objectParameters)) {
      if (action.apiName === 'OpenOperationalReview') continue; // polymorphic Reviewable target read-only reference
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

  // Verify loadInstallation + assembleRuntime().describe() binds every Function & Source cleanly!
  const inst = await loadInstallation(resolve(new URL('../package/manifest.json', import.meta.url).pathname));
  const cap = inst.assemble({ query: async () => ({ rows: [] }), schema: 'eigos_monday' });
  const described = cap.describe(inst.model);
  assert.equal(Object.keys(described.functions).length, inst.model.resolvedDocument.functionTypes.length);
  assert.equal(Object.keys(described.sources).length, V3_SOURCE_TYPES.length);

  const ops = buildV3OperationsSpec();
  assert.equal(ops.pipelineSyncSchedules.length, V3_SOURCE_TYPES.length);
  assert.ok(ops.pipelineSyncSchedules.every((s) => s.quarantineOnSchemaError === true));
  assert.equal(ops.timeSeriesSyncs.length, 4);
  assert.ok(ops.timeSeriesSyncs.some((s) => s.sync === 'market-funding-rate-bps-per-hour'));
  assert.equal(ops.semanticSearchIndexes.length, 5);
  for (const idx of ops.semanticSearchIndexes) {
    const cfg = semanticConfigureSchema.parse({
      name: idx.name,
      type: idx.type,
      property: idx.property,
      embeddingFunction: idx.embeddingFunction,
      dimensions: idx.dimensions,
    });
    const bound = semanticIndexBinding(inst.model, described, cfg);
    assert.equal(bound.modelVersion, '1.0.0');
  }

  assert.deepEqual(Object.keys(roles.markedTypes).sort(), ['EvaluationReport', 'LearningDirective', 'ValidationSplit']);
  assert.equal(new Set(KEYS.map((k) => k.link)).size, KEYS.length);
});

test('MondayV3 3.5.4 invariants: OperationalReview org scope, Scenario approval gate, attestation fields, and least-privilege role parity', () => {
  // OperationalReview inherits organization scope (not null)
  assert.notEqual(model.object('OperationalReview').objectScope, null);

  // PlaybookProgram carries unmarked sealed evaluation attestation properties
  const progProps = model.object('PlaybookProgram').properties;
  for (const prop of ['sealedEvaluationConclusion', 'sealedEvaluationHash', 'sealedEvaluationEvidenceDigest', 'sealedEvaluationAttestedBy', 'sealedEvaluationAttestedAt']) {
    assert.ok(progProps[prop], `PlaybookProgram must declare ${prop}`);
  }

  // All three Apply*Scenario merge actions enforce ScenarioIsApprovedForMerge submissionCriteria
  for (const mergeAction of ['ApplyMandateScenario', 'ApplyRiskPolicyScenario', 'ApplyOpportunityTriageScenario']) {
    const act = model.action(mergeAction);
    assert.ok(
      act.submissionCriteria.some((c) => c.function === 'ScenarioIsApprovedForMerge'),
      `${mergeAction} must require ScenarioIsApprovedForMerge`,
    );
  }
  const applyMandateRule = model.action('ApplyMandateScenario').rules.find((r) => r.op === 'applyScenario');
  for (const link of ['PlaybookProgramUnderlyings', 'PlaybookProgramDirectives', 'TradingMandateLastReceipt']) {
    assert.ok(applyMandateRule.linkTypes.includes(link), `ApplyMandateScenario must include ${link}`);
  }

  // Role permissions: research-agent can read Risk (for OpenOperationalReview), independent-evaluator can read Risk & Opportunity
  // and issue RecordProgramEvaluationAttestation without ever gaining Operations read or live execution rights.
  assert.equal(roles.principals['research-agent'].reads.includes('Risk'), true);
  assert.equal(roles.principals['independent-evaluator'].reads.includes('Risk'), true);
  assert.equal(roles.principals['independent-evaluator'].reads.includes('Opportunity'), true);
  assert.equal(roles.principals['independent-evaluator'].actions.includes('RecordProgramEvaluationAttestation'), true);
  assert.equal(roles.principals['strategy-deployment-agent'].actions.includes('RecordProgramEvaluationAttestation'), false);
  assert.equal(roles.principals['research-agent'].actions.includes('RecordProgramEvaluationAttestation'), false);
  assert.equal(roles.principals['portfolio-risk-agent'].actions.includes('UpdateRiskPolicy'), true);
  assert.equal(roles.principals['portfolio-risk-agent'].actions.includes('UpdateTradingMandateConfig'), true);
  assert.equal(roles.principals['strategy-deployment-agent'].actions.includes('UpdateTradingMandateConfig'), true);

  const ops = buildV3OperationsSpec();
  const toxicSet = ops.savedObjectSets.find(s => s.name.includes('异常体制波及作战令'));
  const toxicRule = V3_AUTOMATE_RULES.find(r => r.name === 'ReviewToxicFlowRegime').rule.query;
  assert.deepEqual(toxicSet.expression, { op: 'query', query: toxicRule });
  assert.equal(toxicRule.type, 'TradingMandate');
  assert.deepEqual(toxicRule.where, {}, 'bootstrap defaults must match the saved rule on replay');
  const marketSource = document.dataSources.find(s => s.apiName === 'MarketSource');
  for (const field of ['lastRegimeRef', 'lastRegimeEventAt', 'lastRegimeState']) {
    assert.ok(model.object('Market').properties[field]);
    assert.equal(Object.hasOwn(marketSource.properties, field), false, 'only reconciliation writes ' + field);
  }
  const count = model.object('TradingMandate').properties.blockingRegimeCount.derived;
  assert.deepEqual(count.path, [{ link: 'targetMarkets' }]);
  assert.equal(count.aggregate, 'count');
  assert.deepEqual(count.where, {
    op: 'in', field: 'lastRegimeState', values: ['toxic_flow_spike', 'chain_congested', 'pre_resolution_jump'],
  });
});

test('MondayV3 3.5.5 invariants: RejectMandate/Study four-eyes FSM, Automate coverage, Readiness schema, and 1:1 AgentProfile <-> roles parity', () => {
  // 1. TradingMandate AwaitingApproval can be rejected/withdrawn (Draft) or retired (RetirementRequested)
  assert.ok(model.actions.has('RejectMandate'));
  const mandateProc = V3_MACHINERY.find((p) => p.type === 'TradingMandate');
  assert.ok(mandateProc.transitions.some(([f, t, m]) => f === 'AwaitingApproval' && t === 'Draft' && m?.action === 'RejectMandate'));
  assert.ok(mandateProc.transitions.some(([f, t, m]) => f === 'AwaitingApproval' && t === 'RetirementRequested' && m?.action === 'RequestRetireMandate'));

  // 2. Study closes Planning -> RunningOnCloud bypass and supports direct -> Stopped from active states
  const studyProc = V3_MACHINERY.find((p) => p.type === 'Study');
  assert.equal(studyProc.transitions.some(([f, t]) => f === 'Planning' && t === 'RunningOnCloud'), false);
  for (const active of ['AwaitingPlanApproval', 'Executing', 'RunningOnCloud', 'AwaitingEvidence', 'Reviewing']) {
    assert.ok(studyProc.transitions.some(([f, t]) => f === active && t === 'Stopped'), `Study ${active} -> Stopped must exist`);
  }

  // 3. OperationalReview recovery edges exist
  const revProc = V3_MACHINERY.find((p) => p.type === 'OperationalReview');
  assert.ok(revProc.transitions.some(([f, t]) => f === 'investigating' && t === 'dismissed'));
  assert.ok(revProc.transitions.some(([f, t]) => f === 'mitigated' && t === 'investigating'));
  assert.ok(revProc.transitions.some(([f, t]) => f === 'mitigated' && t === 'hard_blocked'));

  // 4. Automate rules align with 3.5.4/3.5.5 runtime gates
  const toxicRule = V3_AUTOMATE_RULES.find((r) => r.name === 'ReviewToxicFlowRegime');
  const matchesAlert = (desiredState, observedState, blockingRegimeCount) =>
    matchesPredicate(toxicRule.rule.query.filter, { desiredState, observedState, blockingRegimeCount });
  assert.equal(matchesAlert('active', 'unknown', 1), true);
  assert.equal(matchesAlert('suspended', 'active', 1), true);
  assert.equal(matchesAlert('retired', 'retired', 1), false);
  assert.equal(matchesAlert('active', 'active', 0), false);
  const marginRule = V3_AUTOMATE_RULES.find((r) => r.name === 'ReviewMarginBufferDrop');
  assert.deepEqual(marginRule?.rule?.query?.filter?.values, ['margin_warning', 'restricted', 'closed', 'unknown']);

  // 5. InspectMandateReadiness return contract & dependencies cover all evaluated fields/objects
  const readinessFn = document.functionTypes.find((f) => f.apiName === 'InspectMandateReadiness');
  for (const field of ['syncDriftStatus', 'upstreamHealthy', 'driftFree', 'heartbeatStale', 'programBlockingReviewCount', 'missingMarketCount', 'toxicOrBlockedRegimeCount', 'pausedCorridorCount', 'imbalancedGroupCount']) {
    assert.ok(readinessFn?.returns?.properties?.[field], `InspectMandateReadiness returns must declare ${field}`);
  }
  for (const obj of ['Portfolio', 'Balance', 'Position', 'PositionGroup', 'MarketRegime', 'SettlementUnit', 'TransferCorridor']) {
    assert.ok(readinessFn?.dependencies?.objectTypes?.includes(obj), `InspectMandateReadiness dependencies must include ${obj}`);
  }

  // 6. Strict 1:1 AgentProfile <-> roles.json action parity (OAG least-privilege contract)
  const profileToPrincipal = {
    MarketIntelligenceAgent: 'market-intelligence-agent',
    ResearchAgent: 'research-agent',
    IndependentEvaluatorAgent: 'independent-evaluator',
    PortfolioRiskAgent: 'portfolio-risk-agent',
    StrategyDeploymentAgent: 'strategy-deployment-agent',
    TradingOperationsAgent: 'trading-operations-agent',
  };
  for (const profile of document.agentProfiles) {
    const principalKey = profileToPrincipal[profile.apiName];
    assert.ok(principalKey, `Unknown AgentProfile ${profile.apiName}`);
    const roleActions = [...roles.principals[principalKey].actions].sort();
    const profileActions = [...profile.actions].sort();
    assert.deepEqual(profileActions, roleActions, `AgentProfile ${profile.apiName} actions must match roles.json[${principalKey}]`);
  }

  // 7. RecordMandateHeartbeat exists with MandateHeartbeatIsValid guard and strict RBAC grants
  const hbAction = model.action('RecordMandateHeartbeat');
  assert.ok(hbAction.submissionCriteria.some((c) => c.function === 'MandateHeartbeatIsValid'));
  assert.equal(roles.principals['strategy-deployment-agent'].actions.includes('RecordMandateHeartbeat'), true);
  assert.equal(roles.principals['trading-operations-agent'].actions.includes('RecordMandateHeartbeat'), true);
  assert.equal(roles.principals['research-agent'].actions.includes('RecordMandateHeartbeat'), false);

  // 8. P3 + P4 least-privilege function execution grants (roles.restrictedFunctions)
  assert.deepEqual(roles.restrictedFunctions, {
    QueryFactorFactoryStatus: ['operator', 'research-agent', 'independent-evaluator'],
    CanRecordFactorFactoryRun: ['operator', 'research-agent'],
    CanReviewFactorCandidateAdmission: ['operator', 'independent-evaluator'],
    QueryResearcherImprovementStatus: ['operator', 'research-agent', 'independent-evaluator'],
    ResolveActiveResearcherVersion: ['operator', 'research-agent', 'independent-evaluator'],
    CanRegisterResearcherVersion: ['operator', 'independent-evaluator'],
    CanRecordResearchTrajectory: ['operator', 'research-agent'],
    CanRecordResearchEfficiency: ['operator', 'independent-evaluator'],
    CanRecordImprovementDecision: ['operator', 'independent-evaluator'],
  });
});

test('Cost reviews and risk sets exclude non-actionable predictions before materialization', () => {
  const { query } = V3_AUTOMATE_RULES.find(r => r.name === 'ReviewPartialCostOpportunity').rule;
  const matches = (q, p) => Object.entries(q.where ?? {}).every(([key, value]) => p[key] === value)
    && (!q.filter || matchesPredicate(q.filter, p));
  const candidate = { costCoverage: 'partial', executable: false, isBenchmark: false, riskState: 'bounded' };
  assert.equal(query.type, 'Opportunity');
  assert.ok(matches(query, candidate));
  assert.ok(matches(query, { ...candidate, rejectionReason: 'none' }));
  assert.ok(matches(query, { ...candidate, riskState: 'partial_cost_unverified' }));
  const funding = { costCoverage: 'partial', executable: false, isBenchmark: false, opportunityFamily: 'funding_arb' };
  assert.ok(matches(query, funding));
  assert.ok(matches(query, { ...funding, rejectionReason: 'none' }));
  assert.equal(matches(query, { ...funding, rejectionReason: 'stale_quote' }), false);
  assert.equal(matches(query, { ...candidate, riskState: 'partial_cost_unverified', rejectionReason: 'stale_quote' }), false);
  for (const riskState of [undefined, null, 'rule_basis_exposed']) assert.ok(matches(query, { ...funding, riskState }));
  for (const patch of [
    { isBenchmark: true }, { riskState: 'rejected' }, { executable: true }, { costCoverage: 'complete' },
  ]) assert.equal(matches(query, { ...candidate, ...patch }), false);
  const { expression } = buildV3OperationsSpec().savedObjectSets.find(s => s.name.includes('RiskBearing'));
  const risk = p => expression.sets.some(({ query: q }) => ['RiskBearing', 'Opportunity'].includes(q.type) && matches(q, p));
  for (const riskState of model.object('Opportunity').properties.riskState.schema.enum) {
    assert.equal(risk({ ...candidate, riskState }), false);
  }
  assert.equal(risk({ ...candidate, executable: true }), true);
  assert.equal(risk({ ...candidate, executable: true, isBenchmark: true }), false);
  assert.equal(risk({ ...candidate, executable: true, rejectionReason: 'no_gross_edge' }), false);
  assert.equal(risk({ riskState: 'LiveGuarded' }), true);
  assert.equal(risk({ riskState: 'LegImbalanced' }), true);
  assert.equal(risk({ riskState: 'Retired' }), false);
});

test('RiskBearing includes active positions and excludes historical flat reconciled ones', () => {
  const { expression } = buildV3OperationsSpec().savedObjectSets.find(s => s.name.includes('RiskBearing'));
  const inRisk = (position, reconciliationStatus = 'reconciled') => expression.sets.some(({ query }) => {
    if (!['Position', 'RiskBearing'].includes(query.type)) return false;
    const props = { ...position, reconciliationStatus, riskState: reconciliationStatus };
    return Object.entries(query.where ?? {}).every(([k, v]) => props[k] === v)
      && (!query.filter || matchesPredicate(query.filter, props));
  });
  assert.equal(inRisk({ side: 'flat', quantity: '0' }), false);
  assert.equal(inRisk({ side: 'flat', quantity: '0' }, 'mismatch'), true);
  assert.equal(inRisk({ quantity: '-2.5' }), true);
  for (const side of ['long', 'short', 'lp_range', undefined, null]) assert.equal(inRisk({ side, quantity: '1' }), true);
});

test('MondayV3 3.5.7 invariants: bounded TradingMandateLastTelemetry 1:1 link, explicit history:true refs, and governed V3_DOMAIN_RELATIONS', () => {
  // 1. Bounded O(1) 1:1 TradingMandate -> latest ExecutionTelemetry link exists and is wired into Scenario merge & ObjectView
  assert.ok(model.links.has('TradingMandateLastTelemetry'));
  assert.equal(model.links.get('TradingMandateLastTelemetry').from.cardinality, 'one');
  assert.equal(model.links.get('TradingMandateLastTelemetry').to.type, 'ExecutionTelemetry');
  const applyMandateRule = model.action('ApplyMandateScenario').rules.find((r) => r.op === 'applyScenario');
  assert.ok(applyMandateRule.linkTypes.includes('TradingMandateLastTelemetry'));
  const ops = buildV3OperationsSpec();
  const mandateView = ops.objectViews.find((v) => v.type === 'TradingMandate');
  assert.ok(mandateView.links.includes('lastTelemetry'));

  // 2. Append-only history references are explicitly declared with history:true in REFERENCES while keeping 0 fan-out LinkTypes
  const historyRefs = REFERENCES.filter((r) => r.history).map((r) => `${r.type}.${r.key}`).sort();
  assert.deepEqual(historyRefs, [
    'ExecutionReceipt.mandateRef',
    'ExecutionTelemetry.mandateRef',
    'ExecutionTelemetry.marketRef',
    'ExecutionTelemetry.portfolioRef',
    'FactorFactoryRun.innerDevSplitRef',
    'FactorFactoryRun.trainSplitRef',
    'FactorVersion.consumedByProgramRefs',
    'FactorVersion.evaluationReportRefs',
    'FactorVersion.factorRef',
    'FactorVersion.failureDirectiveRef',
    'FactorVersion.splitRef',
    'FactorVersion.studyRef',
    'ImprovementDecision.baselineVersionRef',
    'ImprovementDecision.candidateVersionRef',
    'MarketRegime.marketRef',
    'Opportunity.mandateRef',
    'Opportunity.programRef',
    'OpportunityLeg.marketRef',
    'ResearchEfficiency.baselineVersionRef',
    'ResearchEfficiency.researcherVersionRef',
    'ResearchTrajectory.factoryRunRef',
    'ResearchTrajectory.researcherVersionRef',
    'ResearcherVersion.parentVersionRef',
  ]);
  for (const fanOutLink of ['ExecutionReceiptMandate', 'ExecutionTelemetryMandate', 'ExecutionTelemetryPortfolio', 'ExecutionTelemetryMarket', 'FactorVersionFactor', 'FactorFactoryRunTrainSplit', 'FactorFactoryRunInnerDevSplit']) {
    assert.equal(model.links.has(fanOutLink), false, `${fanOutLink} must remain excluded from LinkTypes`);
  }

  // 3. V3_DOMAIN_RELATIONS covers both source-backed and governed types with explicit sourceBacked isolation flag
  const governedTypes = ['Study', 'LearningDirective', 'DecisionLog', 'OperationalReview'];
  for (const t of governedTypes) {
    const specs = V3_DOMAIN_RELATIONS.filter((r) => r.type === t);
    assert.ok(specs.length > 0, `V3_DOMAIN_RELATIONS must include governed type ${t}`);
    assert.ok(specs.every((r) => r.sourceBacked === false), `${t} must be flagged sourceBacked=false`);
  }
  const tmSpec = V3_DOMAIN_RELATIONS.find((r) => r.type === 'TradingMandate' && r.name === 'lastTelemetry');
  assert.ok(tmSpec && tmSpec.sourceBacked === true && tmSpec.many === false);

  // 4. QueryActiveMandates ontology_sql projects syncDriftStatus, heartbeatAgeSeconds, lastReceiptRef, and lastTelemetryRef
  const activeMandatesSql = document.functionTypes.find((f) => f.apiName === 'QueryActiveMandates');
  for (const col of ['"syncDriftStatus"', '"heartbeatAgeSeconds"', '"lastReceiptRef"', '"lastTelemetryRef"']) {
    assert.ok(activeMandatesSql?.implementation?.sql?.includes(col), `QueryActiveMandates SQL must select ${col}`);
  }
});

test('MondayV3 3.8.0 display contract & primitive hygiene: Chinese property/struct labels, hidden relation backing keys, MarketContractSpec, PlaybookProgram research lineage, and prediction/perp invariants', () => {
  const coreBusinessTypes = DOMAINS.flatMap((d) => d.types.map((t) => t.apiName));
  assert.equal(coreBusinessTypes.length, 37);

  // 1. Every property on all 28 core business objects has a Chinese renderHints.label, and every non-history relation key is hidden with navName
  const keyRelationSet = new Set(KEYS.map((r) => `${r.type}.${r.key}`));
  for (const typeName of coreBusinessTypes) {
    const obj = model.object(typeName);
    for (const [propName, prop] of Object.entries(obj.properties)) {
      const label = prop.renderHints?.label;
      assert.equal(typeof label, 'string', `${typeName}.${propName} must declare renderHints.label`);
      assert.match(label, /[\u4e00-\u9fffA-Za-z]/, `${typeName}.${propName} renderHints.label must be non-empty`);
      if (keyRelationSet.has(`${typeName}.${propName}`)) {
        assert.equal(prop.renderHints?.hidden, true, `${typeName}.${propName} relation backing key must set renderHints.hidden=true`);
        assert.equal(typeof prop.renderHints?.navName, 'string', `${typeName}.${propName} must expose renderHints.navName`);
        model.navigation(typeName, prop.renderHints.navName);
      }
    }
  }

  // 2. Every StructType declares Chinese subfield labels (label_<fieldName>) for structured Workbench rendering
  for (const st of document.structTypes) {
    for (const fieldName of Object.keys(st.fields)) {
      const subLabel = st.renderHints?.[`label_${fieldName}`];
      assert.equal(typeof subLabel, 'string', `StructType ${st.apiName}.${fieldName} must declare renderHints.label_${fieldName}`);
      assert.match(subLabel, /[\u4e00-\u9fff]/, `StructType ${st.apiName}.${fieldName} label must contain Chinese`);
    }
  }

  // 3. Discriminated subtype properties carry explicit visibleWhenField contracts
  const instProps = model.object('Instrument').properties;
  assert.equal(instProps.derivativeSpec.renderHints.visibleWhenField, 'productKind');
  assert.equal(instProps.derivativeSpec.renderHints.visibleWhenIn, 'perpetual,future,option');
  assert.equal(instProps.predictionSpec.renderHints.visibleWhenIn, 'event_contract,prediction_outcome');
  assert.equal(instProps.syntheticFormula.renderHints.visibleWhenIn, 'synthetic_composite');
  assert.equal(model.object('Underlying').properties.eventOutcomeSpace.renderHints.visibleWhenIn, 'world_event');
  assert.equal(model.object('ExecutionVenue').properties.chainId.renderHints.visibleWhenIn, 'dex,hybrid');
  assert.equal(model.object('OperationalReview').properties.targetId.renderHints.polymorphicTargetTypeField, 'targetType');

  // 4. Multiplier unwrapping canonicalizes 1000PEPE / kPEPE / 1000000MOG -> PEPE / MOG while preserving 1INCH
  assert.deepEqual(unwrapQuotedAssetMultiplier('1000PEPEUSDT', { stripQuote: true }), {
    rawToken: '1000PEPE',
    canonicalSymbol: 'PEPE',
    contractMultiplier: '1000',
    wrapped: true,
    detectedQuote: 'USDT',
  });
  assert.deepEqual(unwrapQuotedAssetMultiplier('kPEPE'), {
    rawToken: 'kPEPE',
    canonicalSymbol: 'PEPE',
    contractMultiplier: '1000',
    wrapped: true,
    detectedQuote: null,
  });
  assert.deepEqual(unwrapQuotedAssetMultiplier('1INCHUSDT', { stripQuote: true }), {
    rawToken: '1INCH',
    canonicalSymbol: '1INCH',
    contractMultiplier: '1',
    wrapped: false,
    detectedQuote: 'USDT',
  });

  // 5. Canonical linear perp builder emits Underlying(PEPE) + quote SettlementUnit + populated derivativeSpec (0 violations)
  const canonicalPepe = buildCanonicalLinearPerpRecords({
    venueId: 'src:market:bybit',
    venueCode: 'bybit',
    venueSymbol: '1000PEPEUSDT',
    quoteSymbol: 'USDT',
    canonicalQuoteAnchor: 'USD',
    fundingIntervalSeconds: 28_800,
    feePpm: 550,
  });
  assert.equal(canonicalPepe.underlying.key, 'src:underlying:PEPE');
  assert.equal(canonicalPepe.instrument.key, 'src:instrument:perpetual:1000PEPE-USDT');
  assert.equal(canonicalPepe.instrument.properties.underlyingRef, 'src:underlying:PEPE');
  assert.equal(canonicalPepe.instrument.properties.derivativeSpec.contractMultiplier, '1000');
  assert.equal(canonicalPepe.market.key, 'src:market:mkt:bybit:perp:1000PEPEUSDT');
  assert.deepEqual(canonicalPepe.market.properties.contractSpec, {
    contractMultiplier: '1000',
    settlementAssetId: 'USDT',
    quoteCurrency: 'USDT',
    marginMode: 'linear',
    fundingIntervalSeconds: 28_800,
  });
  assert.equal(canonicalPepe.quoteSettlementUnit.key, 'src:unit:USDT-BYBIT');

  // 5b. Cross-venue unifyInstrument=true converges 1000PEPEUSDT (8h USDT), PEPEUSDT (1x 8h USDT), and kPEPE (1000x 1h USDC)
  // onto one venue-agnostic Instrument(PEPE-USD) while keeping per-venue Market.contractSpec exact
  const binancePepe = buildCanonicalLinearPerpRecords({
    venueId: 'src:market:binance',
    venueCode: 'binance',
    venueSymbol: '1000PEPEUSDT',
    unifyInstrument: true,
    fundingIntervalSeconds: 28_800,
  });
  const bitgetPepe = buildCanonicalLinearPerpRecords({
    venueId: 'src:market:bitget',
    venueCode: 'bitget',
    venueSymbol: 'PEPEUSDT',
    unifyInstrument: true,
    fundingIntervalSeconds: 28_800,
  });
  const hlPepe = buildCanonicalLinearPerpRecords({
    venueId: 'src:market:hyperliquid',
    venueCode: 'hyperliquid',
    venueSymbol: 'kPEPE',
    quoteSymbol: 'USDC',
    unifyInstrument: true,
    fundingIntervalSeconds: 3_600,
  });
  assert.equal(binancePepe.instrument.key, 'src:instrument:perpetual:PEPE-USD');
  assert.equal(bitgetPepe.instrument.key, 'src:instrument:perpetual:PEPE-USD');
  assert.equal(hlPepe.instrument.key, 'src:instrument:perpetual:PEPE-USD');
  assert.equal(binancePepe.market.properties.contractSpec.contractMultiplier, '1000');
  assert.equal(bitgetPepe.market.properties.contractSpec.contractMultiplier, '1');
  assert.equal(hlPepe.market.properties.contractSpec.contractMultiplier, '1000');
  assert.equal(hlPepe.market.properties.contractSpec.settlementAssetId, 'USDC');
  assert.equal(hlPepe.market.properties.contractSpec.fundingIntervalSeconds, 3_600);

  // 5c. PlaybookProgram exposes Study & EvaluationReport lineage links
  assert.ok(model.links.has('PlaybookProgramStudy'));
  assert.ok(model.links.has('PlaybookProgramEvaluation'));
  assert.ok(model.navigation('PlaybookProgram', 'study'));
  assert.ok(model.navigation('PlaybookProgram', 'primaryEvaluation'));
  assert.ok(model.navigation('Study', 'programs'));
  assert.ok(model.navigation('EvaluationReport', 'promotedPrograms'));

  // 5d. Prediction event contract hygiene: rejects bare 77-digit ERC-1155 token IDs and settles expired Kalshi contracts
  const opaqueToken = '102473938818456761775592727536186264983015000249573672368808174108170962154994';
  assert.equal(isOpaquePredictionTokenId(opaqueToken), true);
  assert.equal(isOpaquePredictionTokenId('KXBTC15M-26DEC161715-15'), false);
  const rejectedPred = buildCanonicalPredictionEventContract({
    venueId: 'src:market:polymarket',
    venueCode: 'polymarket',
    rawSymbol: opaqueToken,
  });
  assert.equal(rejectedPred.rejected, true);
  assert.equal(rejectedPred.reason, 'opaque_unmapped_token_id');

  assert.equal(parseKalshiTickerExpiryIso('KXBTC15M-26DEC161715-15'), '2026-12-16T22:15:00.000Z');
  assert.equal(parseKalshiTickerExpiryIso('KXATPCHALLENGERMATCH-26DEC16MATPUR-MAT:no'), '2026-12-17T04:59:59.000Z');
  assert.equal(parseKalshiTickerExpiryIso('KXT20MATCH-26DEC170800MALGAMBI-GAMBI:yes'), '2026-12-17T13:00:00.000Z');
  assert.equal(parseKalshiTickerExpiryIso('KXGOOGLGUIDCAPEXA-FY27-T375B:no'), null);
  const settledKalshi = buildCanonicalPredictionEventContract({
    venueId: 'src:market:kalshi',
    venueCode: 'kalshi',
    rawSymbol: 'KXT20MATCH-26DEC170800MALGAMBI-GAMBI:no',
    nowMs: Date.parse('2026-12-23T12:00:00.000Z'),
  });
  assert.equal(settledKalshi.rejected, false);
  assert.equal(settledKalshi.isExpired, true);
  assert.equal(settledKalshi.instrument.properties.status, 'settled');
  assert.equal(settledKalshi.instrument.properties.predictionSpec.outcomeId, 'NO');
  assert.equal(settledKalshi.instrument.properties.predictionSpec.resolutionState, 'settled');
  assert.equal(settledKalshi.market.properties.status, 'delisted');

  // Mapped Polymarket 77-digit token ID with question (and no eventId) derives a readable slug and passes validateMarketDomainInvariants
  const mappedPoly = buildCanonicalPredictionEventContract({
    venueId: 'src:market:polymarket',
    venueCode: 'polymarket',
    rawSymbol: opaqueToken,
    question: 'Will BTC exceed $150k in 2026?',
    nowMs: Date.parse('2026-12-23T12:00:00.000Z'),
  });
  assert.equal(mappedPoly.rejected, false);
  assert.equal(mappedPoly.instrument.properties.predictionSpec.tokenId, opaqueToken);
  assert.equal(isOpaquePredictionTokenId(mappedPoly.underlying.key), false);
  assert.equal(isOpaquePredictionTokenId(mappedPoly.underlying.properties.symbol), false);

  // Calling buildCanonicalPredictionEventContract with YES vs NO on the same ticker produces distinct Instrument and Market identities
  const kalshiYes = buildCanonicalPredictionEventContract({
    venueId: 'src:market:kalshi',
    venueCode: 'kalshi',
    rawSymbol: 'KXGOOGLGUIDCAPEXA-FY27-T375B',
    outcomeId: 'YES',
    nowMs: Date.parse('2026-12-23T12:00:00.000Z'),
  });
  const kalshiNo = buildCanonicalPredictionEventContract({
    venueId: 'src:market:kalshi',
    venueCode: 'kalshi',
    rawSymbol: 'KXGOOGLGUIDCAPEXA-FY27-T375B',
    outcomeId: 'NO',
    nowMs: Date.parse('2026-12-23T12:00:00.000Z'),
  });
  assert.equal(kalshiYes.underlying.key, kalshiNo.underlying.key);
  assert.notEqual(kalshiYes.instrument.key, kalshiNo.instrument.key);
  assert.notEqual(kalshiYes.market.key, kalshiNo.market.key);

  // Mixed spot + perpetual markets sharing venueSymbol ('BTCUSDT') on the same venue pass validateMarketDomainInvariants without false collision
  const mixedProductCheck = validateMarketDomainInvariants({
    underlyings: [mappedPoly.underlying, kalshiYes.underlying],
    instruments: [mappedPoly.instrument, kalshiYes.instrument, kalshiNo.instrument],
    markets: [
      mappedPoly.market,
      kalshiYes.market,
      kalshiNo.market,
      { key: 'src:market:mkt:binance:spot:BTCUSDT', properties: { venueRef: 'src:market:binance', instrumentRef: 'src:instrument:spot:BTC-USD', venueSymbol: 'BTCUSDT' } },
      { key: 'src:market:mkt:binance:perp:BTCUSDT', properties: { venueRef: 'src:market:binance', instrumentRef: 'src:instrument:perpetual:BTC-USD', venueSymbol: 'BTCUSDT' } },
    ],
    nowMs: Date.parse('2026-12-23T12:00:00.000Z'),
  });
  assert.equal(mixedProductCheck.ok, true, JSON.stringify(mixedProductCheck.violations));

  assert.equal(canonicalPerpMarketId('Binance', 'BTCUSDT'), 'src:market:mkt:binance:perp:BTCUSDT');
  assert.equal(normalizePerpMarketKey('src:market:mkt:bybit:perpetual:ETHUSDT'), 'src:market:mkt:bybit:perp:ETHUSDT');

  // Detected USDC quote (without explicit quoteSymbol), USDT vs USDC instrument key disambiguation, and OKX -SWAP suffix stripping
  const ethUsdc = buildCanonicalLinearPerpRecords({
    venueId: 'src:market:binance',
    venueCode: 'binance',
    venueSymbol: 'ETHUSDC',
  });
  const ethUsdt = buildCanonicalLinearPerpRecords({
    venueId: 'src:market:binance',
    venueCode: 'binance',
    venueSymbol: 'ETHUSDT',
  });
  assert.equal(ethUsdc.quoteSettlementUnit.key, 'src:unit:USDC-BINANCE');
  assert.equal(ethUsdc.instrument.properties.derivativeSpec.settlementAssetId, 'USDC');
  assert.notEqual(ethUsdc.instrument.key, ethUsdt.instrument.key, 'USDT- vs USDC-settled perps must have distinct Instrument keys');
  const okxPepe = buildCanonicalLinearPerpRecords({
    venueId: 'src:market:okx',
    venueCode: 'okx',
    venueSymbol: 'PEPE-USDT-SWAP',
  });
  assert.equal(okxPepe.underlying.key, 'src:underlying:PEPE');
  assert.equal(okxPepe.instrument.properties.derivativeSpec.settlementAssetId, 'USDT');
  const cleanCheck = validateMarketDomainInvariants({
    underlyings: [canonicalPepe.underlying],
    settlementUnits: [canonicalPepe.quoteSettlementUnit],
    instruments: [canonicalPepe.instrument],
  });
  assert.equal(cleanCheck.ok, true, JSON.stringify(cleanCheck.violations));

  // 6. Dirty 1000PEPE Underlying + bogus 1000PEPE SettlementUnit + empty derivativeSpec + duplicate :perpetual: Market + opaque token fail closed
  const dirtyCheck = validateMarketDomainInvariants({
    underlyings: [
      { key: 'src:underlying:1000PEPE', properties: { symbol: '1000PEPE', kind: 'crypto_asset' } },
      { key: `src:underlying:event:${opaqueToken}`, properties: { symbol: opaqueToken, kind: 'world_event' } },
    ],
    settlementUnits: [{ key: 'src:unit:1000PEPE-BYBIT', properties: { custodyModel: 'cex_ledger' } }],
    instruments: [
      { key: 'src:instrument:perpetual:1000PEPE-USD', properties: { productKind: 'perpetual' } },
      { key: `src:instrument:event:${opaqueToken}`, properties: { productKind: 'event_contract', title: opaqueToken } },
    ],
    markets: [
      { key: 'src:market:mkt:bybit:perp:BTCUSDT', properties: { venueRef: 'src:market:bybit', venueSymbol: 'BTCUSDT' } },
      { key: 'src:market:mkt:bybit:perpetual:BTCUSDT', properties: { venueRef: 'src:market:bybit', venueSymbol: 'BTCUSDT' } },
    ],
  });
  assert.equal(dirtyCheck.ok, false);
  assert.deepEqual(
    dirtyCheck.violations.map((v) => v.code),
    [
      'multiplier_wrapped_underlying',
      'opaque_prediction_token_underlying',
      'bogus_multiplier_settlement_unit',
      'unscoped_cex_ledger_settlement_unit',
      'derivative_missing_spec',
      'opaque_prediction_token_instrument',
      'prediction_missing_spec',
      'non_canonical_perpetual_market_key',
      'duplicate_venue_symbol_market',
    ],
  );
});

test('MondayV3 3.8.0 ForecastAssessmentSpec contract, EvaluateSportsInPlayReversal dead-ball reasoning, shock veto, and ValidatePredictionOpportunityTriage gate', async (t) => {
  const { queries: queryHandlers, edits: editHandlers } = await import('../handlers/index.mjs');

  assert.ok(model.object('Underlying').properties.eventCheckpoint);
  assert.ok(model.object('Opportunity').properties.forecastAssessment);

  const asOf = '2026-12-23T02:05:00.000Z';
  const makeGraph = ({ windowRegime = 'quiescent_safe', awayStarShock = 0, polyBid = '0.35', polyAsk = '0.36', kalshiMid = '0.365' } = {}) => {
    const store = new Map([
      ['ExecutionVenue:src:market:polymarket', { ref: { type: 'ExecutionVenue', id: 'src:market:polymarket' }, revision: 1, properties: { venueId: 'src:market:polymarket', venueCode: 'polymarket', status: 'active' } }],
      ['ExecutionVenue:src:market:kalshi', { ref: { type: 'ExecutionVenue', id: 'src:market:kalshi' }, revision: 1, properties: { venueId: 'src:market:kalshi', venueCode: 'kalshi', status: 'active' } }],
      ['Underlying:src:underlying:nba:2026-12-23:BOS-NYK', {
        ref: { type: 'Underlying', id: 'src:underlying:nba:2026-12-23:BOS-NYK' },
        revision: 1,
        properties: {
          underlyingId: 'src:underlying:nba:2026-12-23:BOS-NYK',
          symbol: 'NBA-BOS-NYK-20261223',
          kind: 'world_event',
          assetClass: 'prediction_market',
          eventCheckpoint: {
            domainArchetype: 'sports_inplay',
            lifecycleStage: 'quiescent_intermission',
            windowRegime,
            checkpointCode: 'END_Q3',
            invalidationShock: false,
            domainContextJson: JSON.stringify({
              awayTeam: 'BOS',
              homeTeam: 'NYK',
              q3ScoreDiff: -5,
              pitQ4MarginDiff: 3.8,
              b2bFatigueDiff: 1.0,
              tacticalLateQ3RestDiff: 1.0,
              oppKeyFoul4PlusDiff: 1.0,
              awayStarShock,
              homeStarShock: 0,
            }),
            observedAt: '2026-12-23T02:04:30.000Z',
            knownAt: '2026-12-23T02:04:31.000Z',
          },
        },
      }],
      ['Instrument:src:inst:bos', {
        ref: { type: 'Instrument', id: 'src:inst:bos' },
        revision: 1,
        properties: {
          instrumentId: 'src:inst:bos',
          underlyingRef: 'src:underlying:nba:2026-12-23:BOS-NYK',
          productKind: 'prediction_outcome',
          status: 'trading',
          predictionSpec: { eventId: 'nba-bos-nyk', marketId: 'nba-bos-nyk:BOS', outcomeId: 'BOS', ruleBasisRiskLevel: 'low', resolutionState: 'open' },
        },
      }],
      ['Market:src:mkt:poly:bos', {
        ref: { type: 'Market', id: 'src:mkt:poly:bos' },
        revision: 1,
        properties: {
          marketId: 'src:mkt:poly:bos',
          venueRef: 'src:market:polymarket',
          instrumentRef: 'src:inst:bos',
          status: 'trading',
          precisionSpec: { tickSize: '0.01', lotSize: '1', minNotional: '5' },
        },
      }],
      ['Market:src:mkt:kalshi:bos', {
        ref: { type: 'Market', id: 'src:mkt:kalshi:bos' },
        revision: 1,
        properties: {
          marketId: 'src:mkt:kalshi:bos',
          venueRef: 'src:market:kalshi',
          instrumentRef: 'src:inst:bos',
          status: 'trading',
        },
      }],
      ['MarketRegime:src:reg:poly:bos', {
        ref: { type: 'MarketRegime', id: 'src:reg:poly:bos' },
        revision: 1,
        properties: {
          regimeId: 'src:reg:poly:bos',
          marketRef: 'src:mkt:poly:bos',
          regimeState: 'normal',
          bidPrice: polyBid,
          askPrice: polyAsk,
          midPrice: '0.355',
          eventAt: '2026-12-23T02:04:40.000Z',
          knownAt: '2026-12-23T02:04:41.000Z',
        },
      }],
      ['MarketRegime:src:reg:kalshi:bos', {
        ref: { type: 'MarketRegime', id: 'src:reg:kalshi:bos' },
        revision: 1,
        properties: {
          regimeId: 'src:reg:kalshi:bos',
          marketRef: 'src:mkt:kalshi:bos',
          regimeState: 'normal',
          midPrice: kalshiMid,
          eventAt: '2026-12-23T02:04:40.000Z',
          knownAt: '2026-12-23T02:04:41.000Z',
        },
      }],
      ['Opportunity:src:opp:bos', {
        ref: { type: 'Opportunity', id: 'src:opp:bos' },
        revision: 1,
        properties: {
          opportunityId: 'src:opp:bos',
          paradigm: 'prediction_parity',
          opportunityFamily: 'market_making',
          estimatedEdgeBps: 210,
          estimatedCostBps: 0,
          costCoverage: 'complete',
          costBreakdown: { totalCostBps: 0, coverage: 'complete' },
          riskState: 'rejected',
          rejectionReason: 'cost_exceeds_edge',
          executable: false,
        },
      }],
      ['OpportunityLeg:src:leg:bos:0', {
        ref: { type: 'OpportunityLeg', id: 'src:leg:bos:0' },
        revision: 1,
        properties: { legId: 'src:leg:bos:0', opportunityRef: 'src:opp:bos', marketRef: 'src:mkt:poly:bos', legIndex: 0, side: 'buy' },
      }],
    ]);

    const objects = {
      async read(ref) {
        const hit = store.get(`${ref.type}:${ref.id}`);
        if (!hit) throw new Error(`Not found: ${ref.type}:${ref.id}`);
        return hit;
      },
      async query({ type }) {
        return { items: [...store.entries()].filter(([k]) => k.startsWith(`${type}:`)).map(([, v]) => v) };
      },
      async follow(ref, linkName) {
        if (ref.type === 'Opportunity' && linkName === 'legs') return [store.get('OpportunityLeg:src:leg:bos:0')];
        if (ref.type === 'Opportunity' && linkName === 'reviews') return [];
        return [];
      },
      async edit(ref, _rev, patch) {
        const cur = store.get(`${ref.type}:${ref.id}`);
        cur.revision += 1;
        cur.properties = { ...cur.properties, ...patch };
      },
    };
    return { store, objects };
  };

  await t.test('NBA reads keep only the legs observed in the parent frame', async (t) => {
    t.mock.method(Date, 'now', () => Date.parse(asOf));
    const { store, objects } = makeGraph();
    const opportunity = { type: 'Opportunity', id: 'src:opp:bos' };
    const parent = store.get('Opportunity:src:opp:bos').properties;
    const frame = '2026-12-23T02:04:41.000Z';
    const previous = '2026-12-23T02:03:41.000Z';
    const future = '2026-12-23T02:05:01.000Z';
    Object.assign(parent, {
      sourceSystem: 'monday:rust-nba-cross-market', detectedAt: frame, knownAt: frame,
      riskState: 'bounded', rejectionReason: 'none',
    });
    const buy = { ...store.get('OpportunityLeg:src:leg:bos:0').properties, entryAt: frame };
    const anchor = {
      ...buy, legId: 'src:leg:bos:1', legIndex: 1, side: 'sell', marketRef: 'src:mkt:kalshi:bos',
    };
    let links;
    objects.follow = async (_, link) => link === 'legs' ? links.map(properties => ({ properties })) : [];
    const query = objects.query;
    objects.query = async (spec) => {
      const { items } = await query(spec);
      const filter = spec.filter;
      return { items: filter ? items.filter(row => matchesPredicate(filter, row.properties)) : items };
    };
    const sensitivity = () => queryHandlers.SimulateOpportunitySensitivity({ opportunity, costMultiplier: 1 }, { objects });
    const evaluate = () => queryHandlers.EvaluateSportsInPlayReversal({ opportunity, asOf }, { objects });
    const validate = () => queryHandlers.ValidatePredictionOpportunityTriage({ opportunity, asOf }, { objects });

    links = [buy, anchor];
    assert.equal((await sensitivity()).legCount, 2);
    assert.equal((await evaluate()).evaluatedCount, 1);
    assert.equal((await validate()).valid, true);

    // The old anchor still points at a market with fresh prices for the same instrument.
    links = [buy, { ...anchor, entryAt: previous }];
    assert.equal((await sensitivity()).legCount, 1);
    assert.equal((await evaluate()).actionableCount, 0);
    const mixed = await validate();
    assert.equal(mixed.legCount, 1);
    assert.equal(mixed.valid, false);
    assert.equal(mixed.recommendedDisposition, 'reject_validation_gate');

    links = [buy];
    const single = await evaluate();
    assert.equal(single.assessments[0].forecastAssessment.marketAnchorProb, 0.355);
    assert.equal((await validate()).valid, true);

    links = [{ ...anchor, legIndex: 0 }];
    assert.equal((await sensitivity()).legCount, 1);
    assert.equal((await evaluate()).evaluatedCount, 0);
    assert.equal((await validate()).valid, false);

    for (const invalid of [[], ...[previous, future, undefined, 'bad'].map(entryAt => [{ ...buy, entryAt }])]) {
      links = invalid;
      assert.equal((await sensitivity()).legCount, 0);
      assert.equal((await evaluate()).evaluatedCount, 0);
      assert.equal((await validate()).valid, false);
    }

    for (const [detectedAt, knownAt] of [[frame, undefined], [frame, previous], [future, future]]) {
      Object.assign(parent, { detectedAt, knownAt });
      links = [{ ...buy, entryAt: detectedAt }];
      assert.equal((await sensitivity()).legCount, 0);
      assert.equal((await evaluate()).evaluatedCount, 0);
      assert.equal((await validate()).valid, false);
    }

    Object.assign(parent, { sourceSystem: 'other', detectedAt: frame, knownAt: frame });
    links = [{ ...buy, entryAt: previous }];
    assert.equal((await sensitivity()).legCount, 1);
    assert.equal((await evaluate()).evaluatedCount, 1);
    assert.equal((await validate()).valid, true);
  });

  // 1. Quiescent END_Q3 dead-ball with positive Q4 team margin + B2B + tactical rest + opponent 4+ fouls -> maker_zero_fee_bid
  const g1 = makeGraph();
  const res1 = await queryHandlers.EvaluateSportsInPlayReversal({ opportunity: { type: 'Opportunity', id: 'src:opp:bos' }, asOf }, { objects: g1.objects });
  assert.equal(res1.evaluatedCount, 1);
  assert.equal(res1.actionableCount, 1);
  const a1 = res1.assessments[0];
  assert.equal(a1.forecastAssessment.recommendedExecutionTier, 'maker_zero_fee_bid');
  assert.equal(a1.forecastAssessment.cancelBeforeLiveResume, true);
  assert.ok(a1.forecastAssessment.posteriorProb > a1.forecastAssessment.marketAnchorProb);

  // Stamp via RecordOpportunityTriage and pass ValidatePredictionOpportunityTriage
  await editHandlers.RecordOpportunityTriage({
    opportunity: { type: 'Opportunity', id: 'src:opp:bos' },
    riskState: a1.riskState,
    rejectionReason: a1.rejectionReason,
    triageNotes: a1.forecastAssessment.causalSummary,
    forecastAssessment: a1.forecastAssessment,
  }, {
    edit: (_ref, fn) => fn(g1.objects),
  });
  const val1 = await queryHandlers.ValidatePredictionOpportunityTriage({ opportunity: { type: 'Opportunity', id: 'src:opp:bos' }, asOf }, { objects: g1.objects });
  assert.equal(val1.valid, true, JSON.stringify(val1.issues));

  // Validation expires fail-closed when validation time advances by 1 day without checkpoint refresh, or when market becomes halted
  const val1Expired = await queryHandlers.ValidatePredictionOpportunityTriage({
    opportunity: { type: 'Opportunity', id: 'src:opp:bos' },
    asOf: '2026-12-24T02:05:00.000Z',
  }, { objects: g1.objects });
  assert.equal(val1Expired.valid, false);
  assert.ok(val1Expired.issues.includes('bounded_blocked_by_stale_or_future_event_checkpoint'));

  g1.store.get('Market:src:mkt:poly:bos').properties.status = 'halted';
  const val1Halted = await queryHandlers.ValidatePredictionOpportunityTriage({ opportunity: { type: 'Opportunity', id: 'src:opp:bos' }, asOf }, { objects: g1.objects });
  assert.equal(val1Halted.valid, false);
  assert.ok(val1Halted.issues.includes('bounded_blocked_by_non_trading_market:halted'));

  // 2. Live running-clock window (`live_latency_exposed`) is fail-closed blocked
  const g2 = makeGraph({ windowRegime: 'live_latency_exposed' });
  const res2 = await queryHandlers.EvaluateSportsInPlayReversal({ opportunity: { type: 'Opportunity', id: 'src:opp:bos' }, asOf }, { objects: g2.objects });
  assert.equal(res2.actionableCount, 0);
  assert.equal(res2.assessments[0].forecastAssessment.recommendedExecutionTier, 'blocked_by_gate');

  // 3. Star disappearance / injury shock (`awayStarShock = 1`) vetoes positive Q4 model lift
  const g3 = makeGraph({ awayStarShock: 1 });
  const res3 = await queryHandlers.EvaluateSportsInPlayReversal({ opportunity: { type: 'Opportunity', id: 'src:opp:bos' }, asOf }, { objects: g3.objects });
  assert.equal(res3.actionableCount, 0);
  assert.equal(res3.assessments[0].forecastAssessment.invalidationShockVeto, true);
  assert.equal(res3.assessments[0].forecastAssessment.recommendedExecutionTier, 'blocked_by_gate');

  // 4. Toxic flow regime blocks taker even with wide Kalshi anchor; non-object domainContextJson ("null") fails closed without throwing; rule_basis_exposed yields reject_rule_basis_mismatch
  const g4 = makeGraph({ kalshiMid: '0.50' });
  g4.store.get('MarketRegime:src:reg:poly:bos').properties.regimeState = 'toxic_flow_spike';
  const res4 = await queryHandlers.EvaluateSportsInPlayReversal({ opportunity: { type: 'Opportunity', id: 'src:opp:bos' }, asOf }, { objects: g4.objects });
  assert.equal(res4.actionableCount, 0);
  assert.equal(res4.assessments[0].forecastAssessment.recommendedExecutionTier, 'blocked_by_gate');

  const g5 = makeGraph();
  g5.store.get('Underlying:src:underlying:nba:2026-12-23:BOS-NYK').properties.eventCheckpoint.domainContextJson = 'null';
  const res5 = await queryHandlers.EvaluateSportsInPlayReversal({ asOf }, { objects: g5.objects });
  assert.equal(res5.evaluatedCount, 0);

  const g6 = makeGraph();
  g6.store.get('Instrument:src:inst:bos').properties.predictionSpec.ruleBasisRiskLevel = 'high';
  const res6 = await queryHandlers.EvaluateSportsInPlayReversal({ opportunity: { type: 'Opportunity', id: 'src:opp:bos' }, asOf }, { objects: g6.objects });
  const a6 = res6.assessments[0];
  assert.equal(a6.riskState, 'rule_basis_exposed');
  await editHandlers.RecordOpportunityTriage({
    opportunity: { type: 'Opportunity', id: 'src:opp:bos' },
    riskState: a6.riskState,
    rejectionReason: a6.rejectionReason,
    forecastAssessment: a6.forecastAssessment,
  }, { edit: (_ref, fn) => fn(g6.objects) });
  const val6 = await queryHandlers.ValidatePredictionOpportunityTriage({ opportunity: { type: 'Opportunity', id: 'src:opp:bos' } }, { objects: g6.objects });
  assert.equal(val6.valid, true);
  assert.equal(val6.recommendedDisposition, 'reject_rule_basis_mismatch');

  // 7. Stale checkpoint window (> maxCheckpointAgeSeconds) expires fail-closed
  const g7 = makeGraph();
  g7.store.get('Underlying:src:underlying:nba:2026-12-23:BOS-NYK').properties.eventCheckpoint.observedAt = '2026-12-22T02:04:30.000Z';
  const res7 = await queryHandlers.EvaluateSportsInPlayReversal({ opportunity: { type: 'Opportunity', id: 'src:opp:bos' }, asOf }, { objects: g7.objects });
  assert.equal(res7.actionableCount, 0);
  assert.equal(res7.assessments[0].riskState, 'rejected');

  // 8. Newly observed side-specific injury shock after assessment fails ValidatePredictionOpportunityTriage
  const g8 = makeGraph();
  const res8 = await queryHandlers.EvaluateSportsInPlayReversal({ opportunity: { type: 'Opportunity', id: 'src:opp:bos' }, asOf }, { objects: g8.objects });
  const a8 = res8.assessments[0];
  await editHandlers.RecordOpportunityTriage({
    opportunity: { type: 'Opportunity', id: 'src:opp:bos' },
    riskState: a8.riskState,
    rejectionReason: a8.rejectionReason,
    forecastAssessment: a8.forecastAssessment,
  }, { edit: (_ref, fn) => fn(g8.objects) });
  const cp8 = g8.store.get('Underlying:src:underlying:nba:2026-12-23:BOS-NYK').properties.eventCheckpoint;
  cp8.domainContextJson = JSON.stringify({ ...JSON.parse(cp8.domainContextJson), awayStarShock: 1 });
  const val8 = await queryHandlers.ValidatePredictionOpportunityTriage({ opportunity: { type: 'Opportunity', id: 'src:opp:bos' }, asOf }, { objects: g8.objects });
  assert.equal(val8.valid, false);
  assert.ok(val8.issues.some((i) => i.startsWith('bounded_blocked_by_side_star_shock')));

  // 9. Inactive/closed execution venue is excluded
  const g9 = makeGraph();
  g9.store.get('ExecutionVenue:src:market:polymarket').properties.status = 'closed';
  const res9 = await queryHandlers.EvaluateSportsInPlayReversal({ opportunity: { type: 'Opportunity', id: 'src:opp:bos' }, asOf }, { objects: g9.objects });
  assert.equal(res9.actionableCount, 0);

  // 10. Recommended execution tier governs 180bps taker floor, and zero-rounded tiny Kelly allocation is rejected below minNotional
  const g10 = makeGraph();
  g10.store.get('Opportunity:src:opp:bos').properties.opportunityFamily = 'prediction_arb';
  g10.store.get('Opportunity:src:opp:bos').properties.estimatedEdgeBps = 170;
  await editHandlers.RecordOpportunityTriage({
    opportunity: { type: 'Opportunity', id: 'src:opp:bos' },
    riskState: 'bounded',
    rejectionReason: 'none',
    forecastAssessment: a1.forecastAssessment,
  }, { edit: (_ref, fn) => fn(g10.objects) });
  const val10Maker = await queryHandlers.ValidatePredictionOpportunityTriage({ opportunity: { type: 'Opportunity', id: 'src:opp:bos' }, asOf }, { objects: g10.objects });
  assert.equal(val10Maker.valid, true, JSON.stringify(val10Maker.issues));

  const g11 = makeGraph();
  g11.store.get('Opportunity:src:opp:bos').properties.opportunityFamily = 'market_making';
  g11.store.get('Opportunity:src:opp:bos').properties.estimatedEdgeBps = 100;
  g11.store.get('Opportunity:src:opp:bos').properties.riskState = 'bounded';
  g11.store.get('Opportunity:src:opp:bos').properties.rejectionReason = 'none';
  g11.store.get('Opportunity:src:opp:bos').properties.forecastAssessment = {
    ...a1.forecastAssessment,
    recommendedExecutionTier: 'taker_shock_snipe',
  };
  const val11Taker = await queryHandlers.ValidatePredictionOpportunityTriage({ opportunity: { type: 'Opportunity', id: 'src:opp:bos' }, asOf }, { objects: g11.objects });
  assert.equal(val11Taker.valid, false);
  assert.ok(val11Taker.issues.includes('prediction_taker_below_directive_min_net_edge_180bps'));

  const g12 = makeGraph();
  const res12 = await queryHandlers.EvaluateSportsInPlayReversal({
    opportunity: { type: 'Opportunity', id: 'src:opp:bos' },
    asOf,
    fractionalKelly: 0.000001,
  }, { objects: g12.objects });
  assert.equal(res12.actionableCount, 0);
  assert.equal(res12.assessments[0].recommendedUsd, 0);
  assert.equal(res12.assessments[0].riskState, 'rejected');

  // 11. Unsupported checkpointCode (END_Q1) is blocked for Q4 model; minOrderQty > minNotional floor is enforced; missing/stale MarketRegime fails validation
  const g13 = makeGraph();
  g13.store.get('Underlying:src:underlying:nba:2026-12-23:BOS-NYK').properties.eventCheckpoint.checkpointCode = 'END_Q1';
  const res13 = await queryHandlers.EvaluateSportsInPlayReversal({ opportunity: { type: 'Opportunity', id: 'src:opp:bos' }, asOf }, { objects: g13.objects });
  assert.equal(res13.actionableCount, 0);
  assert.equal(res13.assessments[0].forecastAssessment.recommendedExecutionTier, 'blocked_by_gate');

  const g14 = makeGraph();
  g14.store.get('Market:src:mkt:poly:bos').properties.precisionSpec = { tickSize: '0.01', lotSize: '1', minOrderQty: '5', minNotional: '1' };
  const res14 = await queryHandlers.EvaluateSportsInPlayReversal({
    opportunity: { type: 'Opportunity', id: 'src:opp:bos' },
    asOf,
    bankrollUsd: 30,
  }, { objects: g14.objects });
  assert.equal(res14.actionableCount, 0);
  assert.equal(res14.assessments[0].recommendedUsd, 0);
  assert.equal(res14.assessments[0].rejectionReason, 'thin_liquidity');

  const g15 = makeGraph();
  await editHandlers.RecordOpportunityTriage({
    opportunity: { type: 'Opportunity', id: 'src:opp:bos' },
    riskState: 'bounded',
    rejectionReason: 'none',
    forecastAssessment: a1.forecastAssessment,
  }, { edit: (_ref, fn) => fn(g15.objects) });
  g15.store.get('MarketRegime:src:reg:poly:bos').properties.eventAt = '2025-12-23T02:04:40.000Z';
  const val15 = await queryHandlers.ValidatePredictionOpportunityTriage({ opportunity: { type: 'Opportunity', id: 'src:opp:bos' }, asOf }, { objects: g15.objects });
  assert.equal(val15.valid, false);
  assert.ok(val15.issues.includes('bounded_blocked_by_missing_or_stale_market_regime'));

  const g16 = makeGraph();
  await editHandlers.RecordOpportunityTriage({
    opportunity: { type: 'Opportunity', id: 'src:opp:bos' },
    riskState: 'bounded',
    rejectionReason: 'none',
    forecastAssessment: a1.forecastAssessment,
  }, { edit: (_ref, fn) => fn(g16.objects) });
  delete g16.store.get('Underlying:src:underlying:nba:2026-12-23:BOS-NYK').properties.eventCheckpoint.domainContextJson;
  const val16 = await queryHandlers.ValidatePredictionOpportunityTriage({ opportunity: { type: 'Opportunity', id: 'src:opp:bos' }, asOf }, { objects: g16.objects });
  assert.equal(val16.valid, false);
  assert.ok(val16.issues.includes('bounded_blocked_by_missing_sports_checkpoint_context'));

  const g17 = makeGraph();
  const cp17 = g17.store.get('Underlying:src:underlying:nba:2026-12-23:BOS-NYK').properties.eventCheckpoint;
  cp17.domainContextJson = JSON.stringify({ ...JSON.parse(cp17.domainContextJson), q3ScoreDiff: 'unknown' });
  const res17 = await queryHandlers.EvaluateSportsInPlayReversal({ opportunity: { type: 'Opportunity', id: 'src:opp:bos' }, asOf }, { objects: g17.objects });
  assert.equal(res17.actionableCount, 0);
  assert.equal(res17.assessments[0].riskState, 'rejected');

  // 12. Delayed checkpoint arrival (knownAt > asOf) is excluded fail-closed; minNetTakerEdgeBps clamps to >= 180bps directive floor
  const g18 = makeGraph();
  g18.store.get('Underlying:src:underlying:nba:2026-12-23:BOS-NYK').properties.eventCheckpoint.knownAt = '2026-12-23T02:06:00.000Z';
  const res18 = await queryHandlers.EvaluateSportsInPlayReversal({ opportunity: { type: 'Opportunity', id: 'src:opp:bos' }, asOf }, { objects: g18.objects });
  assert.equal(res18.evaluatedCount, 0);

  const g19 = makeGraph({ kalshiMid: '0.38' });
  const cp19 = g19.store.get('Underlying:src:underlying:nba:2026-12-23:BOS-NYK').properties.eventCheckpoint;
  cp19.domainContextJson = JSON.stringify({
    ...JSON.parse(cp19.domainContextJson),
    pitQ4MarginDiff: 0.8,
    b2bFatigueDiff: 0,
    tacticalLateQ3RestDiff: 0,
    oppKeyFoul4PlusDiff: 0,
  });
  const res19 = await queryHandlers.EvaluateSportsInPlayReversal({
    opportunity: { type: 'Opportunity', id: 'src:opp:bos' },
    asOf,
    minNetTakerEdgeBps: 100,
  }, { objects: g19.objects });
  assert.notEqual(res19.assessments[0].forecastAssessment.recommendedExecutionTier, 'taker_shock_snipe');
});

test('MondayV3 3.9.0 OAG Research Governance Loop schema, AgentProfile bindings, bounded Champion link, and guard contracts', () => {
  // 1. Bounded Champion/Challenger self-relation on PlaybookProgram + Scenario & ObjectView wiring
  assert.ok(model.links.has('PlaybookProgramBaseline'));
  assert.equal(model.links.get('PlaybookProgramBaseline').from.cardinality, 'one');
  assert.equal(model.links.get('PlaybookProgramBaseline').to.type, 'PlaybookProgram');
  const applyMandateRule = model.action('ApplyMandateScenario').rules.find((r) => r.op === 'applyScenario');
  assert.ok(applyMandateRule.linkTypes.includes('PlaybookProgramBaseline'));
  const ops = buildV3OperationsSpec();
  const progView = ops.objectViews.find((v) => v.type === 'PlaybookProgram');
  assert.ok(progView.links.includes('baselineProgram'));
  assert.ok(progView.links.includes('challengers'));

  // 2. Study outer-loop scheduling properties + RiskPolicy Coach Lock properties + OperationalReview trigger category
  const studyObj = model.object('Study');
  for (const prop of ['paradigm', 'hypothesisAxis', 'researchAllocationMode']) {
    assert.ok(studyObj.properties[prop], `Study must declare ${prop}`);
  }
  const riskObj = model.object('RiskPolicy');
  for (const prop of ['maxPromotionsPerWindow', 'promotionWindowDays']) {
    assert.ok(riskObj.properties[prop], `RiskPolicy must declare ${prop}`);
  }
  const opRevObj = model.object('OperationalReview');
  assert.ok(opRevObj.properties.triggerCategory.schema.enum.includes('promotion_velocity_lock'));

  // 3. PerformanceMetrics struct carries DSR/luck_bar & Champion/Challenger paired fields
  const perfStruct = document.structTypes.find((s) => s.apiName === 'PerformanceMetrics');
  for (const f of [
    'tStat', 'effectiveTrialCount', 'luckBarThreshold', 'deflatedSharpe',
    'pairedExcessTStatVsBaseline', 'maxDrawdownRatioVsBaseline',
  ]) {
    assert.ok(perfStruct?.fields?.[f], `PerformanceMetrics must declare ${f}`);
  }

  // 4. All 4 OAG functions exist and are wired to least-privilege AgentProfiles
  for (const fnName of [
    'EvaluateMultipleTestingGate',
    'RecommendNextResearchAxis',
    'InspectPromotionVelocity',
    'SimulateMandateCapacityImpact',
  ]) {
    assert.ok(document.functionTypes.some((f) => f.apiName === fnName), `Missing OAG function ${fnName}`);
  }
  const researchProfile = document.agentProfiles.find((p) => p.apiName === 'ResearchAgent');
  const evalProfile = document.agentProfiles.find((p) => p.apiName === 'IndependentEvaluatorAgent');
  const riskProfile = document.agentProfiles.find((p) => p.apiName === 'PortfolioRiskAgent');
  const deployProfile = document.agentProfiles.find((p) => p.apiName === 'StrategyDeploymentAgent');
  assert.ok(researchProfile.functions.includes('RecommendNextResearchAxis'));
  assert.ok(researchProfile.functions.includes('EvaluateMultipleTestingGate'));
  assert.ok(evalProfile.functions.includes('EvaluateMultipleTestingGate'));
  assert.ok(riskProfile.functions.includes('InspectPromotionVelocity'));
  assert.ok(riskProfile.functions.includes('SimulateMandateCapacityImpact'));
  assert.ok(deployProfile.functions.includes('InspectPromotionVelocity'));
  assert.ok(deployProfile.functions.includes('SimulateMandateCapacityImpact'));

  // 5. Guards & InspectMandateReadiness expose Coach Lock & RegisterPlaybookProgram lineage guards
  const regAction = model.action('RegisterPlaybookProgram');
  assert.ok(regAction.submissionCriteria.some((c) => c.function === 'CanRegisterPlaybookProgram'));
  const readinessFn = document.functionTypes.find((f) => f.apiName === 'InspectMandateReadiness');
  assert.ok(readinessFn?.returns?.properties?.promotionVelocityLocked);
  assert.ok(readinessFn?.returns?.properties?.recentPromotionCount);
  assert.ok(readinessFn?.dependencies?.interfaceTypes?.includes('ProcessLog'));
});

test('MondayV3 3.10.0 custody isolation, trailing multiplier, canonical series/precision, spot-perp parity, and retirement/lineage hygiene', () => {
  // 1. Trailing multiplier unwrapping (Bybit SHIB1000USDT -> SHIB, 1000x)
  const shib = unwrapQuotedAssetMultiplier('SHIB1000USDT', { stripQuote: true });
  assert.equal(shib.canonicalSymbol, 'SHIB');
  assert.equal(shib.contractMultiplier, '1000');
  assert.equal(shib.wrapped, true);
  assert.equal(shib.detectedQuote, 'USDT');

  // 2. Canonical per-venue custody SettlementUnit & unified TimeSeries IDs + derived precisionSpec
  assert.equal(canonicalVenueSettlementUnitId('bybit', 'usdt'), 'src:unit:USDT-BYBIT');
  assert.equal(canonicalPerpPriceSeriesId('BYBIT', '1000PEPEUSDT'), 'bybit-perp-1000pepeusdt-mid');
  assert.equal(canonicalPerpFundingSeriesId('BYBIT', '1000PEPEUSDT'), 'bybit-perp-1000pepeusdt-funding-bps-h');
  const btcPrec = derivePerpPrecisionSpec({ midPrice: 68_500 });
  assert.deepEqual(btcPrec, { tickSize: '0.1', lotSize: '0.001', minOrderQty: '0.001', minNotional: '5' });
  const tinyPrec = derivePerpPrecisionSpec({ explicitPrecision: { tickSize: 1e-12, lotSize: 1000 } });
  assert.equal(tinyPrec.tickSize, '0.000000000001');
  assert.equal(tinyPrec.lotSize, '1000');

  const built = buildCanonicalLinearPerpRecords({
    venueId: 'src:market:bybit',
    venueCode: 'bybit',
    venueSymbol: 'SHIB1000USDT',
    unifyInstrument: true,
    midPrice: 0.025,
  });
  assert.equal(built.underlying.key, 'src:underlying:SHIB');
  assert.equal(built.quoteSettlementUnit.key, 'src:unit:USDT-BYBIT');
  assert.equal(built.quoteSettlementUnit.properties.custodyVenueRef, 'src:market:bybit');
  assert.equal(built.market.properties.contractSpec.contractMultiplier, '1000');
  assert.ok(built.market.properties.precisionSpec?.tickSize);
  assert.equal(built.market.properties.priceSeriesRef.seriesId, 'bybit-perp-shib1000usdt-mid');
  assert.equal(built.market.properties.fundingSeriesRef.seriesId, 'bybit-perp-shib1000usdt-funding-bps-h');

  // 3. Custody isolation invariants reject shared unscoped USDT-CEX and cross-venue custody leaks
  const badCustody = validateMarketDomainInvariants({
    settlementUnits: [
      { key: 'src:unit:USDT-CEX', properties: { custodyModel: 'cex_ledger', underlyingRef: 'src:underlying:USDT' } },
      { key: 'src:unit:USDC-HYPERLIQUID', properties: { custodyModel: 'cex_ledger', underlyingRef: 'src:underlying:USDC', custodyVenueRef: 'src:market:hyperliquid' } },
    ],
    markets: [
      { key: 'src:market:mkt:lighter:perp:BTC-USDC', properties: { venueRef: 'src:market:lighter', quoteUnitRef: 'src:unit:USDC-HYPERLIQUID', venueSymbol: 'BTC-USDC' } },
    ],
  });
  assert.equal(badCustody.ok, false);
  assert.ok(badCustody.violations.some((v) => v.code === 'unscoped_cex_ledger_settlement_unit'));
  assert.ok(badCustody.violations.some((v) => v.code === 'cross_venue_custody_unit_leak'));

  // 4. Automatic Spot <-> Perp InstrumentParity wiring across underlyings
  const insts = [
    { key: 'src:instrument:spot:SOL-USD', properties: { underlyingRef: 'src:underlying:SOL', productKind: 'spot' } },
    { key: 'src:instrument:perpetual:SOL-USD', properties: { underlyingRef: 'src:underlying:SOL', productKind: 'perpetual' } },
  ];
  assert.equal(wireSpotPerpInstrumentParity(insts), 2);
  assert.deepEqual(insts[0].properties.parityPeerRefs, ['src:instrument:perpetual:SOL-USD']);
  assert.deepEqual(insts[1].properties.parityPeerRefs, ['src:instrument:spot:SOL-USD']);

  // 5. Scenario/Action lineage completeness, TradingMandate.retiredAt, shadow markout visibility, and active Mandate saved set
  const applyMandateRule = model.action('ApplyMandateScenario').rules.find((r) => r.op === 'applyScenario');
  assert.ok(applyMandateRule.linkTypes.includes('PlaybookProgramEvaluation'));
  assert.ok(model.action('RegisterPlaybookProgram').parameters.properties.primaryEvaluationRef);
  assert.ok(model.object('TradingMandate').properties.retiredAt);
  assert.equal(model.object('ExecutionTelemetry').properties.markouts.renderHints.visibleWhenNotIn, 'shadow');
  const ops = buildV3OperationsSpec();
  assert.ok(ops.savedObjectSets.some((s) => s.name.includes('在役前线驻场作战令总览动态集')));
});

test('MondayV3 P1 Research Knowledge Network & HistoricalDataSource catalog schema & agent bindings', () => {
  // 37 core business objects (33 + ResearcherVersion + ResearchTrajectory + ResearchEfficiency + ImprovementDecision) + OntologyScenario + 5 Machinery ProcessLogs = 43
  assert.equal(model.document.objectTypes.length, 43);
  assert.ok(model.object('Study').properties.knownAt, 'Study must expose optional PIT knownAt');
  assert.ok(model.object('EvaluationReport').properties.knownAt, 'EvaluationReport must expose optional PIT knownAt');
  assert.ok(model.action('CreateStudy').parameters.properties.knownAt, 'CreateStudy must accept optional knownAt');
  assert.ok(model.action('RegisterPlaybookProgram').parameters.properties.knownAt, 'RegisterPlaybookProgram must accept optional knownAt');

  const knFn = document.functionTypes.find((f) => f.apiName === 'QueryResearchKnowledgeNetwork');
  assert.ok(knFn, 'QueryResearchKnowledgeNetwork FunctionType must be declared');
  assert.deepEqual(knFn.parameters.required, ['asOf'], 'QueryResearchKnowledgeNetwork must require explicit PIT asOf');
  for (const dep of ['Study', 'ValidationSplit', 'PlaybookProgram', 'EvaluationReport', 'DecisionLog', 'DecisionObservation', 'LearningDirective']) {
    assert.ok(knFn.dependencies.objectTypes.includes(dep), `QueryResearchKnowledgeNetwork must declare dependency on ${dep}`);
  }
  const histFn = document.functionTypes.find((f) => f.apiName === 'QueryHistoricalDataSources');
  assert.ok(histFn, 'QueryHistoricalDataSources FunctionType must be declared');
  assert.deepEqual(histFn.parameters.required, ['asOf'], 'QueryHistoricalDataSources must require explicit PIT asOf');
  assert.deepEqual(histFn.dependencies.objectTypes, ['HistoricalDataSource', 'ValidationSplit']);

  // Single-writer RBAC contract: RegisterHistoricalDataSource is operator-only; RecordHistoricalBackfillReceipt is research-agent + operator only
  for (const [roleKey, roleSpec] of Object.entries(roles.principals)) {
    if (roleKey === 'operator') {
      assert.equal(roleSpec.actions, 'all');
    } else {
      assert.equal(
        roleSpec.actions.includes('RegisterHistoricalDataSource'),
        false,
        `${roleKey} must NOT hold RegisterHistoricalDataSource (single-writer operator steward only)`,
      );
      assert.equal(
        roleSpec.actions.includes('RecordHistoricalBackfillReceipt'),
        roleKey === 'research-agent',
        `RecordHistoricalBackfillReceipt grant mismatch for ${roleKey}`,
      );
    }
  }

  const researchProfile = document.agentProfiles.find((p) => p.apiName === 'ResearchAgent');
  const evalProfile = document.agentProfiles.find((p) => p.apiName === 'IndependentEvaluatorAgent');
  assert.ok(researchProfile.functions.includes('QueryResearchKnowledgeNetwork'));
  assert.ok(researchProfile.functions.includes('QueryHistoricalDataSources'));
  assert.ok(researchProfile.actions.includes('RecordHistoricalBackfillReceipt'));
  assert.equal(researchProfile.actions.includes('RegisterHistoricalDataSource'), false);

  // P4 Researcher Self-Improvement schema invariants:
  // - ResearcherVersion has bitemporal: true and ZERO statusLedgerJson embedded history array
  // - Bounded links ONLY (ResearcherVersionParent one-cardinality, Study-bounded trajectories/efficiencies/decisions, O(1) eff links)
  // - Zero unbounded reverse fan-out relations from ResearcherVersion
  const rvObj = model.object('ResearcherVersion');
  assert.equal(rvObj.bitemporal, true, 'ResearcherVersion must use engine-native bitemporal history');
  assert.equal(rvObj.properties.statusLedgerJson, undefined, 'ResearcherVersion must NOT embed statusLedgerJson array');
  assert.ok(model.implements('ResearcherVersion', 'EvidenceBacked'));
  assert.ok(model.implements('ResearchTrajectory', 'EvidenceBacked'));
  assert.ok(model.implements('ResearchEfficiency', 'EvidenceBacked'));
  assert.ok(model.implements('ImprovementDecision', 'EvidenceBacked'));
  assert.ok(model.implements('ImprovementDecision', 'Reviewable'));
  assert.equal(model.links.has('ResearcherVersionParent'), false, 'P1-1: ResearcherVersion.parentVersionRef must stay scalar history key with zero unbounded childVersions reverse fan-out');
  assert.ok(model.links.has('ResearchTrajectoryStudy'));
  assert.ok(model.links.has('ResearchEfficiencyStudy'));
  assert.ok(model.links.has('ImprovementDecisionStudy'));
  assert.ok(model.links.has('ImprovementDecisionBaseEff'));
  assert.ok(model.links.has('ImprovementDecisionCandEff'));
  assert.ok(model.links.has('OperationalReviewImprovementDecision'));
  for (const forbiddenLink of [
    'ResearcherVersionParent',
    'ResearchTrajectoryVersion',
    'ResearchTrajectoryFactoryRun',
    'ResearchEfficiencyVersion',
    'ResearchEfficiencyBaselineVersion',
    'ImprovementDecisionBaselineVersion',
    'ImprovementDecisionCandidateVersion',
  ]) {
    assert.equal(model.links.has(forbiddenLink), false, `Unbounded fan-out link ${forbiddenLink} must not exist`);
  }
  assert.ok(researchProfile.functions.includes('QueryResearcherImprovementStatus'));
  assert.ok(researchProfile.functions.includes('ResolveActiveResearcherVersion'));
  assert.ok(researchProfile.actions.includes('RecordResearchTrajectory'));
  assert.equal(researchProfile.actions.includes('RegisterResearcherVersion'), false);
  assert.equal(researchProfile.actions.includes('RecordResearchEfficiency'), false);
  assert.equal(researchProfile.actions.includes('RecordImprovementDecision'), false);
  assert.ok(evalProfile.actions.includes('RegisterResearcherVersion'));
  assert.ok(evalProfile.actions.includes('RecordResearchEfficiency'));
  assert.ok(evalProfile.actions.includes('RecordImprovementDecision'));
  assert.equal(evalProfile.actions.includes('RecordResearchTrajectory'), false);
  assert.ok(evalProfile.functions.includes('QueryResearchKnowledgeNetwork'));
  assert.ok(evalProfile.functions.includes('QueryHistoricalDataSources'));
  assert.equal(evalProfile.actions.includes('RecordHistoricalBackfillReceipt'), false);
});

test('MondayV3 P3 Automated Factor Factory schema, strict single-writer RBAC, bounded links, and hard no-auto-promotion contract', () => {
  const ffrObj = model.object('FactorFactoryRun');
  assert.ok(ffrObj, 'FactorFactoryRun objectType must exist in Research domain');
  assert.equal(ffrObj.primaryKey, 'factoryRunId');
  for (const prop of [
    'studyRef', 'trainSplitRef', 'innerDevSplitRef', 'datasetFamily', 'factorFamily',
    'frozenRulesDigest', 'sourceShardDigest', 'stopReason',
    'maxCandidatesGenerated', 'maxInnerDevEvaluations', 'maxCpuSeconds', 'consumedCpuSeconds',
    'generatedCount', 'pitCoverageRejectedCount', 'exprDedupRejectedCount', 'corrDedupRejectedCount',
    'innerDevEvaluatedCount', 'budgetSkippedCount', 'pendingIndependentReviewCount', 'falsifiedRetainedCount',
    'priorCumulativeTrials', 'newEvaluatedTrials', 'cumulativeTrialsDenominator',
    'candidateLedgerJson', 'runDigest', 'knownAt', 'startedAt', 'completedAt',
  ]) {
    assert.ok(ffrObj.properties[prop], `FactorFactoryRun must declare ${prop}`);
  }
  const fvLifecycleEnum = model.object('FactorVersion').properties.lifecycleState.schema.enum;
  assert.ok(fvLifecycleEnum.includes('pending_independent_review'), 'FactorVersion.lifecycleState must support pending_independent_review');
  assert.equal(fvLifecycleEnum.includes('approved_for_production'), false, 'FactorVersion.lifecycleState must never expose auto-promoted production state');

  // Strict RBAC ownership matrix: research-agent writes RecordFactorFactoryRun (denied ReviewFactorCandidateAdmission);
  // independent-evaluator writes ReviewFactorCandidateAdmission (denied RecordFactorFactoryRun)
  assert.equal(roles.principals['research-agent'].actions.includes('RecordFactorFactoryRun'), true);
  assert.equal(roles.principals['research-agent'].actions.includes('ReviewFactorCandidateAdmission'), false);
  assert.equal(roles.principals['independent-evaluator'].actions.includes('ReviewFactorCandidateAdmission'), true);
  assert.equal(roles.principals['independent-evaluator'].actions.includes('RecordFactorFactoryRun'), false);
  for (const deniedRole of ['market-intelligence-agent', 'portfolio-risk-agent', 'strategy-deployment-agent', 'trading-operations-agent']) {
    assert.equal(roles.principals[deniedRole].actions.includes('RecordFactorFactoryRun'), false);
    assert.equal(roles.principals[deniedRole].actions.includes('ReviewFactorCandidateAdmission'), false);
  }

  const recordRunAction = model.action('RecordFactorFactoryRun');
  assert.ok(recordRunAction.submissionCriteria.some((c) => c.function === 'CanRecordFactorFactoryRun'));
  const reviewAction = model.action('ReviewFactorCandidateAdmission');
  assert.ok(reviewAction.submissionCriteria.some((c) => c.function === 'CanReviewFactorCandidateAdmission'));
  assert.match(reviewAction.submissionCriteria[0].message, /independent_validation_required_for_promotion/);

  const statusFn = document.functionTypes.find((f) => f.apiName === 'QueryFactorFactoryStatus');
  assert.ok(statusFn);
  assert.deepEqual(statusFn.parameters.required, ['asOf']);
});

test('MondayV3 InspectPreGameShockOpportunities: PIT enforcement, actionable vs overshoot classification, DecayWindow markout aggregation, and AgentProfile bindings', async () => {
  const { queries: queryHandlers } = await import('../handlers/index.mjs');

  const fnDef = document.functionTypes.find((f) => f.apiName === 'InspectPreGameShockOpportunities');
  assert.ok(fnDef, 'InspectPreGameShockOpportunities FunctionType must be declared');
  assert.deepEqual(fnDef.dependencies.objectTypes, ['Underlying', 'Market', 'Opportunity', 'OpportunityLeg']);
  for (const agentName of ['MarketIntelligenceAgent', 'ResearchAgent', 'IndependentEvaluatorAgent']) {
    const prof = document.agentProfiles.find((p) => p.apiName === agentName);
    assert.ok(prof?.functions.includes('InspectPreGameShockOpportunities'), `${agentName} must bind InspectPreGameShockOpportunities`);
  }

  const asOf = '2026-12-26T22:00:00.000Z';
  const store = new Map([
    ['Underlying:src:underlying:nba:2026-12-26:DAL-LAL', {
      ref: { type: 'Underlying', id: 'src:underlying:nba:2026-12-26:DAL-LAL' },
      properties: {
        underlyingId: 'src:underlying:nba:2026-12-26:DAL-LAL',
        symbol: 'NBA-20261226-DAL-LAL',
        eventCheckpoint: {
          domainArchetype: 'catalyst_actor',
          checkpointCode: 'PREGAME_BREAKING_INJURY_SHOCK',
          windowRegime: 'quiescent_safe',
          invalidationShock: false,
          shockSummary: 'Luka Doncic (DAL) Out | LAL fair=0.620 vs ask=0.550',
          observedAt: '2026-12-26T21:45:00.000Z',
          knownAt: '2026-12-26T21:45:01.000Z',
        },
      },
    }],
    ['Underlying:src:underlying:nba:2026-12-26:FUTURE-GAME', {
      ref: { type: 'Underlying', id: 'src:underlying:nba:2026-12-26:FUTURE-GAME' },
      properties: {
        underlyingId: 'src:underlying:nba:2026-12-26:FUTURE-GAME',
        symbol: 'NBA-20261226-FUT-GME',
        eventCheckpoint: {
          domainArchetype: 'catalyst_actor',
          checkpointCode: 'PREGAME_BREAKING_INJURY_SHOCK',
          windowRegime: 'quiescent_safe',
          invalidationShock: false,
          observedAt: '2026-12-26T22:05:00.000Z',
          knownAt: '2026-12-26T22:05:01.000Z',
        },
      },
    }],
    ['Market:src:market:polymarket:2026-12-26:DAL-LAL:LAL', {
      ref: { type: 'Market', id: 'src:market:polymarket:2026-12-26:DAL-LAL:LAL' },
      properties: { marketId: 'src:market:polymarket:2026-12-26:DAL-LAL:LAL', status: 'trading' },
    }],
    ['Opportunity:src:opp:nba-shock:act', {
      ref: { type: 'Opportunity', id: 'src:opp:nba-shock:act' },
      properties: {
        opportunityId: 'src:opp:nba-shock:act',
        title: 'NBA Shock DAL@LAL [LAL] Luka Out',
        programRef: 'src:program:nba-pregame-shock-rapm-v1:2026-12',
        paradigm: 'prediction_parity',
        horizonKind: 'sub_second',
        detectedAt: '2026-12-26T21:45:00.000Z',
        knownAt: '2026-12-26T21:45:01.000Z',
        estimatedEdgeBps: 700,
        estimatedCostBps: 148,
        riskState: 'bounded',
        rejectionReason: 'none',
        executable: false,
        evidenceDigest: 'a'.repeat(64),
        forecastAssessment: {
          domainArchetype: 'catalyst_actor',
          modelId: 'nba_cross_season_ridge_rapm_v1',
          modelArtifactDigest: 'b'.repeat(64),
          marketAnchorProb: 0.54,
          posteriorProb: 0.62,
          posteriorShiftBps: 800,
          windowRegime: 'quiescent_safe',
          invalidationShockVeto: false,
          recommendedExecutionTier: 'taker_shock_snipe',
          cancelBeforeLiveResume: true,
        },
        decayWindow: {
          openedAt: '2026-12-26T21:45:00.000Z',
          closedAt: '2026-12-26T21:48:00.000Z',
          durationMs: 180_000,
          peakNetBps: 420,
          closeReason: 'confirmed_closed',
        },
      },
    }],
    ['Opportunity:src:opp:nba-shock:ovr', {
      ref: { type: 'Opportunity', id: 'src:opp:nba-shock:ovr' },
      properties: {
        opportunityId: 'src:opp:nba-shock:ovr',
        title: 'NBA Shock BOS@NYK [NYK] Overshoot',
        programRef: 'src:program:nba-pregame-shock-rapm-v1:2026-12',
        paradigm: 'prediction_parity',
        horizonKind: 'sub_second',
        detectedAt: '2026-12-26T21:50:00.000Z',
        knownAt: '2026-12-26T21:50:01.000Z',
        estimatedEdgeBps: -120,
        estimatedCostBps: 145,
        riskState: 'rejected',
        rejectionReason: 'cost_exceeds_edge',
        executable: false,
        forecastAssessment: {
          domainArchetype: 'catalyst_actor',
          modelId: 'nba_cross_season_ridge_rapm_v1',
          modelArtifactDigest: 'b'.repeat(64),
          invalidationShockVeto: true,
          recommendedExecutionTier: 'blocked_by_gate',
        },
        decayWindow: {
          openedAt: '2026-12-26T21:50:00.000Z',
          peakNetBps: -80,
          closeReason: 'active',
        },
      },
    }],
    ['Opportunity:src:opp:nba-shock:future-leak', {
      ref: { type: 'Opportunity', id: 'src:opp:nba-shock:future-leak' },
      properties: {
        opportunityId: 'src:opp:nba-shock:future-leak',
        paradigm: 'prediction_parity',
        horizonKind: 'sub_second',
        detectedAt: '2026-12-26T21:55:00.000Z',
        knownAt: '2026-12-26T22:05:00.000Z',
        riskState: 'bounded',
        executable: false,
      },
    }],
    ['Opportunity:src:opp:non-shock', {
      ref: { type: 'Opportunity', id: 'src:opp:non-shock' },
      properties: {
        opportunityId: 'src:opp:non-shock',
        paradigm: 'prediction_parity',
        horizonKind: 'intraday',
        detectedAt: '2026-12-26T21:40:00.000Z',
        knownAt: '2026-12-26T21:40:00.000Z',
        riskState: 'bounded',
        executable: false,
      },
    }],
    ['OpportunityLeg:src:opp:nba-shock:act:0', {
      ref: { type: 'OpportunityLeg', id: 'src:opp:nba-shock:act:0' },
      properties: {
        legId: 'src:opp:nba-shock:act:0',
        opportunityRef: 'src:opp:nba-shock:act',
        marketRef: 'src:market:polymarket:2026-12-26:DAL-LAL:LAL',
        side: 'buy',
        role: 'aggressive',
        entryPrice: '0.5500',
        size: '250.00',
        entryAt: '2026-12-26T21:45:01.000Z',
      },
    }],
    ['OpportunityLeg:src:opp:nba-shock:act:future', {
      ref: { type: 'OpportunityLeg', id: 'src:opp:nba-shock:act:future' },
      properties: {
        legId: 'src:opp:nba-shock:act:future',
        opportunityRef: 'src:opp:nba-shock:act',
        marketRef: 'src:market:polymarket:2026-12-26:DAL-LAL:LAL',
        side: 'buy',
        role: 'aggressive',
        entryPrice: '0.7000',
        size: '999.00',
        entryAt: '2026-12-26T23:00:00.000Z',
      },
    }],
  ]);

  const objects = {
    async query({ type }) {
      return { items: [...store.entries()].filter(([k]) => k.startsWith(`${type}:`)).map(([, v]) => v) };
    },
  };

  const full = await queryHandlers.InspectPreGameShockOpportunities({ asOf, includeRejected: true }, { objects });
  assert.equal(full.schema, 'monday.v3.pregame_shock_discovery.v1');
  assert.equal(full.governanceAirgapExecutable, false);
  assert.equal(full.summary.totalShockOpportunities, 2);
  assert.equal(full.summary.actionableShadowSnipeCount, 1);
  assert.equal(full.summary.overshootBlockedCount, 1);
  assert.equal(full.summary.confirmedClosedCount, 1);
  assert.equal(full.summary.activeCount, 1);
  assert.equal(full.summary.closedPeakSamplesCount, 1);
  assert.equal(full.summary.avgClosedPeakNetBps, 420);
  assert.equal(full.summary.positiveClosedPeakRate, 1);
  assert.deepEqual(full.summary.rapmArtifactDigests, ['b'.repeat(64)]);
  assert.equal(full.summary.recentCheckpointCount, 1);
  assert.equal(full.opportunities.length, 2);
  assert.equal(full.opportunities.every((o) => o.executable === false), true);
  const actOpp = full.opportunities.find((o) => o.opportunityId === 'src:opp:nba-shock:act');
  assert.equal(actOpp.netEdgeBps, 552);
  assert.equal(actOpp.legs.length, 1, 'future leg sampled after asOf must be excluded');
  assert.equal(actOpp.legs[0].legId, 'src:opp:nba-shock:act:0');
  assert.equal(actOpp.legs[0].marketPresentInGraph, true);

  const onlyActionable = await queryHandlers.InspectPreGameShockOpportunities({ asOf, includeRejected: false }, { objects });
  assert.equal(onlyActionable.opportunities.length, 1);
  assert.equal(onlyActionable.opportunities[0].opportunityId, 'src:opp:nba-shock:act');
});

test('MondayV3 P4 Canonical Frozen Protocol Spec & Digest: 100% verbatim parity with p4-equal-budget-protocol.v1.json and restored unrelaxed thresholds', async () => {
  const {
    CANONICAL_P4_PROTOCOL_DIGEST,
    CANONICAL_P4_PROTOCOL_SPEC,
    P4_ADOPTION_THRESHOLDS,
    canonicalJsonBoundary,
    resolveRegisteredP4Protocol,
    sha256HexBoundary,
  } = await import('../handlers/index.mjs');

  const protoPath = new URL('../../research-pipeline/v3-rsi/p4-equal-budget-protocol.v1.json', import.meta.url);
  const fileSpec = JSON.parse(readFileSync(protoPath, 'utf8'));
  const fileCanon = canonicalJsonBoundary(fileSpec);
  const validatorCanon = canonicalJsonBoundary(CANONICAL_P4_PROTOCOL_SPEC);
  const fileDigest = sha256HexBoundary(fileCanon);

  assert.equal(fileCanon, validatorCanon, 'Compiled Ontology canonical P4 protocol spec must match p4-equal-budget-protocol.v1.json 100% verbatim');
  assert.equal(fileDigest, CANONICAL_P4_PROTOCOL_DIGEST, 'Compiled Ontology CANONICAL_P4_PROTOCOL_DIGEST must match p4-equal-budget-protocol.v1.json SHA-256');
  assert.ok(resolveRegisteredP4Protocol(CANONICAL_P4_PROTOCOL_DIGEST), 'Canonical protocol digest must resolve in registry');
  assert.equal(resolveRegisteredP4Protocol('e'.repeat(64)), null, 'Unregistered/forged 64-hex digest must fail closed');

  // Verify exact restored unrelaxed thresholds (zero unapproved relaxation!)
  assert.deepEqual(fileSpec.equalBudgetCaps.seeds, [
    'p4-synth-seed-101',
    'p4-synth-seed-202',
    'p4-synth-seed-303',
  ]);
  assert.equal(fileSpec.equalBudgetCaps.maxCandidatesPerSeed, 12);
  assert.equal(fileSpec.equalBudgetCaps.trialsPlannedPerSeed, 8);
  assert.equal(fileSpec.equalBudgetCaps.cpuSecondsCapPerSeed, 30);
  assert.equal(fileSpec.equalBudgetCaps.wallClockSecondsCapPerSeed, 45);
  assert.equal(P4_ADOPTION_THRESHOLDS.minAbsoluteNetReturnBps, 0);
  assert.equal(P4_ADOPTION_THRESHOLDS.minAbsoluteNetReturnBpsStrictPositive, true);
  assert.equal(P4_ADOPTION_THRESHOLDS.minNetLiftBps, 5);
  assert.equal(P4_ADOPTION_THRESHOLDS.maxRepeatedFailureRateAbs, 0.1);
  assert.equal(P4_ADOPTION_THRESHOLDS.maxRepeatedFailureRateRatioVsBaseline, 0.5);
  assert.equal(P4_ADOPTION_THRESHOLDS.maxWallClockRatio, 1.1);
  assert.equal(P4_ADOPTION_THRESHOLDS.minValidYieldLiftFallback, undefined, 'Fallback bypass must remain removed');
});

test('MondayV3 3.12.0 Polymarket ontology extensions: ForecastAssessmentSpec PIT social intel & Red-Team critique, PredictionMetricsSpec on EvaluationReport, AgentProfile discipline, and event/L2 granularities', async () => {
  const { queries: queryHandlers, edits: editHandlers, guards: guardHandlers } = await import('../handlers/index.mjs');

  // 1. ForecastAssessmentSpec carries optional backward-compatible PIT social intel & red-team critique fields
  const faStruct = document.structTypes.find((s) => s.apiName === 'ForecastAssessmentSpec');
  assert.ok(faStruct, 'ForecastAssessmentSpec must exist');
  for (const fieldName of ['pitForwardOnly', 'sourceCitationsJson', 'riskCritiqueJson']) {
    assert.ok(faStruct.fields[fieldName], `ForecastAssessmentSpec must declare ${fieldName}`);
    assert.equal(faStruct.required.includes(fieldName), false, `${fieldName} must remain optional for backward compatibility`);
    assert.match(faStruct.renderHints[`label_${fieldName}`], /[\u4e00-\u9fff]/);
  }

  // 2. PredictionMetricsSpec & EvaluationReport optional predictionMetrics / predictionMetricsJson
  const pmStruct = document.structTypes.find((s) => s.apiName === 'PredictionMetricsSpec');
  assert.ok(pmStruct, 'PredictionMetricsSpec must exist');
  for (const fieldName of [
    'brierScore', 'marketBrierScore', 'cumulativeBrierAdvantage',
    'logLoss', 'logLossAdvantage', 'ece',
    'annualizedExcessReturnBps', 'riskFreeRatePct',
    'negRiskSimplexDrift', 'makerQueueSensitivityBps', 'sampleCount',
  ]) {
    assert.ok(pmStruct.fields[fieldName], `PredictionMetricsSpec must declare ${fieldName}`);
    assert.match(pmStruct.renderHints[`label_${fieldName}`], /[\u4e00-\u9fff]/);
  }
  const evalObj = model.object('EvaluationReport');
  assert.ok(evalObj.properties.predictionMetrics, 'EvaluationReport must expose optional predictionMetrics struct');
  assert.equal(evalObj.properties.predictionMetrics.required, false);
  assert.ok(evalObj.properties.predictionMetricsJson, 'EvaluationReport must expose optional predictionMetricsJson');
  assert.equal(evalObj.properties.predictionMetricsJson.required, false);

  // 3. AgentProfile instructions cover Polymarket data sources, calibration/NegRisk/Maker discipline, and PIT social intel rules
  const mktAgent = document.agentProfiles.find((p) => p.apiName === 'MarketIntelligenceAgent');
  const resAgent = document.agentProfiles.find((p) => p.apiName === 'ResearchAgent');
  const evalAgent = document.agentProfiles.find((p) => p.apiName === 'IndependentEvaluatorAgent');
  const mktInstrText = mktAgent.instructions.map((i) => i.text).join('\n');
  const resInstrText = resAgent.instructions.map((i) => i.text).join('\n');
  const evalInstrText = evalAgent.instructions.map((i) => i.text).join('\n');
  assert.match(mktInstrText, /pitForwardOnly=true/);
  assert.match(mktInstrText, /sourceCitationsJson/);
  assert.match(mktInstrText, /riskCritiqueJson/);
  assert.match(mktInstrText, /Intrade/);
  assert.match(mktInstrText, /NegRisk/);
  assert.match(resInstrText, /sii-polymarket-data/);
  assert.match(resInstrText, /pmxt-telonex-l2/);
  assert.match(resInstrText, /Brier Advantage/);
  assert.match(resInstrText, /NegRisk/);
  assert.match(resInstrText, /Intrade/);
  assert.match(resInstrText, /pitForwardOnly=true/);
  assert.match(evalInstrText, /sii-polymarket-data/);
  assert.match(evalInstrText, /pmxt-telonex-l2/);
  assert.match(evalInstrText, /EvaluationReport\.predictionMetrics/);
  assert.match(evalInstrText, /Intrade/);

  // 4. RecordOpportunityTriage & ValidatePredictionOpportunityTriage enforce PIT forward-only social intel & Red-Team veto fail-closed
  const asOf = '2026-12-27T12:00:00.000Z';
  const validCitationsJson = JSON.stringify([
    {
      sourceId: 'src:social:reddit:1',
      platform: 'reddit',
      url: 'https://www.reddit.com/r/polymarket/comments/abc123',
      publishedAtUtc: '2026-12-27T11:30:00.000Z',
      observedAtUtc: '2026-12-27T11:55:00.000Z',
      engagementMetric: 142,
      excerptDigest: 'a'.repeat(64),
    },
  ]);
  const cleanCritiqueJson = JSON.stringify({
    counterThesis: 'Late ballot batch could swing undecided counties against consensus',
    earlyFalsificationSignals: ['Kalshi anchor drops below 0.55', 'Spread widens above 400bps'],
    adverseSelectionRisk: 'medium',
    liquidityTrapRisk: 'low',
    vetoTriggered: false,
  });
  const vetoCritiqueJson = JSON.stringify({
    counterThesis: 'Unverified single-source rumor contradicts official docket schedule',
    earlyFalsificationSignals: ['Primary court docket remains unscheduled'],
    adverseSelectionRisk: 'high',
    liquidityTrapRisk: 'high',
    vetoTriggered: true,
  });

  const makePitStore = () => {
    const store = new Map([
      ['ExecutionVenue:src:market:polymarket', { ref: { type: 'ExecutionVenue', id: 'src:market:polymarket' }, revision: 1, properties: { venueId: 'src:market:polymarket', venueCode: 'polymarket', status: 'active' } }],
      ['Underlying:src:underlying:pm:event1', { ref: { type: 'Underlying', id: 'src:underlying:pm:event1' }, revision: 1, properties: { underlyingId: 'src:underlying:pm:event1', symbol: 'PM-EVENT1', kind: 'world_event', assetClass: 'prediction_market' } }],
      ['Instrument:src:inst:pm:event1:yes', { ref: { type: 'Instrument', id: 'src:inst:pm:event1:yes' }, revision: 1, properties: { instrumentId: 'src:inst:pm:event1:yes', underlyingRef: 'src:underlying:pm:event1', productKind: 'prediction_outcome', status: 'trading', predictionSpec: { eventId: 'event1', marketId: 'm1', outcomeId: 'YES', ruleBasisRiskLevel: 'low', resolutionState: 'open' } } }],
      ['Market:src:mkt:poly:event1:yes', { ref: { type: 'Market', id: 'src:mkt:poly:event1:yes' }, revision: 1, properties: { marketId: 'src:mkt:poly:event1:yes', venueRef: 'src:market:polymarket', instrumentRef: 'src:inst:pm:event1:yes', status: 'trading' } }],
      ['MarketRegime:src:reg:poly:event1', { ref: { type: 'MarketRegime', id: 'src:reg:poly:event1' }, revision: 1, properties: { regimeId: 'src:reg:poly:event1', marketRef: 'src:mkt:poly:event1:yes', regimeState: 'normal', eventAt: '2026-12-27T11:59:00.000Z', knownAt: '2026-12-27T11:59:05.000Z' } }],
      ['Opportunity:src:opp:pm:pit1', {
        ref: { type: 'Opportunity', id: 'src:opp:pm:pit1' },
        revision: 1,
        properties: {
          opportunityId: 'src:opp:pm:pit1',
          paradigm: 'prediction_parity',
          opportunityFamily: 'market_making',
          horizonKind: 'multi_day',
          estimatedEdgeBps: 240,
          estimatedCostBps: 20,
          costCoverage: 'complete',
          costBreakdown: { totalCostBps: 20, coverage: 'complete' },
          riskState: 'rejected',
          rejectionReason: 'no_gross_edge',
          executable: false,
        },
      }],
      ['OpportunityLeg:src:leg:pm:pit1:0', { ref: { type: 'OpportunityLeg', id: 'src:leg:pm:pit1:0' }, revision: 1, properties: { legId: 'src:leg:pm:pit1:0', opportunityRef: 'src:opp:pm:pit1', marketRef: 'src:mkt:poly:event1:yes', legIndex: 0, side: 'buy' } }],
    ]);
    const objects = {
      async read(ref) {
        const hit = store.get(`${ref.type}:${ref.id}`);
        if (!hit) throw new Error(`Not found: ${ref.type}:${ref.id}`);
        return hit;
      },
      async query({ type }) {
        return { items: [...store.entries()].filter(([k]) => k.startsWith(`${type}:`)).map(([, v]) => v) };
      },
      async follow(ref, linkName) {
        if (ref.type === 'Opportunity' && linkName === 'legs') return [store.get('OpportunityLeg:src:leg:pm:pit1:0')];
        return [];
      },
      async edit(ref, _rev, patch) {
        const cur = store.get(`${ref.type}:${ref.id}`);
        cur.revision += 1;
        cur.properties = { ...cur.properties, ...patch };
      },
    };
    return { store, objects };
  };

  const baseFa = {
    domainArchetype: 'catalyst_actor',
    modelId: 'monday.polymarket_pit_social_intel.v1',
    marketAnchorProb: 0.58,
    posteriorProb: 0.64,
    uncertaintyProb: 0.05,
    posteriorShiftBps: 600,
    windowRegime: 'quiescent_safe',
    invalidationShockVeto: false,
    recommendedExecutionTier: 'maker_zero_fee_bid',
    causalSummary: 'Multi-source active-market PIT social shift aligned with zero-fee maker bid',
    pitForwardOnly: true,
    sourceCitationsJson: validCitationsJson,
    riskCritiqueJson: cleanCritiqueJson,
    assessedAt: '2026-12-27T11:58:00.000Z',
  };

  const triage = model.action('RecordOpportunityTriage');
  assert.equal(triage.submissionCriteria[0].function, 'CanRecordOpportunityTriage');
  const forward = { opportunity: { type: 'Opportunity', id: 'src:opp:pm:pit1' }, riskState: 'bounded',
    rejectionReason: 'none', forecastAssessment: baseFa };
  assert.equal(await guardHandlers.CanRecordOpportunityTriage(forward, makePitStore()), true);
  const rejectPit = async (fixture, override = {}) => {
    const input = { ...forward, forecastAssessment: { ...baseFa, ...override } };
    assert.equal(await guardHandlers.CanRecordOpportunityTriage(input, fixture), false);
    await assert.rejects(editHandlers.RecordOpportunityTriage(input, { edit: (_ref, fn) => fn(fixture.objects) }));
    assert.equal((await fixture.objects.read(input.opportunity)).revision, 1);
  };
  for (const sourceCitationsJson of [undefined, '[]', '[{}]', 'bad', JSON.stringify([
    { ...JSON.parse(validCitationsJson)[0], observedAtUtc: '2026-12-27T11:58:01.000Z' },
  ])]) await rejectPit(makePitStore(), { sourceCitationsJson });
  for (const riskCritiqueJson of [undefined, '{}', 'bad', vetoCritiqueJson]) await rejectPit(makePitStore(), { riskCritiqueJson });
  for (const [key, status] of [
    ['Market:src:mkt:poly:event1:yes', 'delisted'], ['Market:src:mkt:poly:event1:yes', 'halted'],
    ['Instrument:src:inst:pm:event1:yes', 'settled'], ['Instrument:src:inst:pm:event1:yes', 'delisted'],
  ]) {
    const fixture = makePitStore();
    fixture.store.get(key).properties.status = status;
    await rejectPit(fixture);
  }

  // Valid forward-only PIT social intel passes RecordOpportunityTriage + ValidatePredictionOpportunityTriage with executable=false
  const gOk = makePitStore();
  await editHandlers.RecordOpportunityTriage({
    opportunity: { type: 'Opportunity', id: 'src:opp:pm:pit1' },
    riskState: 'bounded',
    rejectionReason: 'none',
    forecastAssessment: baseFa,
  }, { edit: (_ref, fn) => fn(gOk.objects) });
  assert.equal(gOk.store.get('Opportunity:src:opp:pm:pit1').properties.executable, false);
  const vOk = await queryHandlers.ValidatePredictionOpportunityTriage({
    opportunity: { type: 'Opportunity', id: 'src:opp:pm:pit1' },
    asOf,
  }, { objects: gOk.objects });
  assert.equal(vOk.valid, true, JSON.stringify(vOk.issues));
  assert.equal(vOk.executable, false);

  // Reject pitForwardOnly=false (historical backfill attempt) in RecordOpportunityTriage
  const gBackfill = makePitStore();
  await assert.rejects(
    editHandlers.RecordOpportunityTriage({
      opportunity: { type: 'Opportunity', id: 'src:opp:pm:pit1' },
      riskState: 'bounded',
      rejectionReason: 'none',
      forecastAssessment: { ...baseFa, pitForwardOnly: false },
    }, { edit: (_ref, fn) => fn(gBackfill.objects) }),
    /pitForwardOnly=true/,
  );

  // Reject vetoTriggered=true with riskState=bounded in RecordOpportunityTriage, but allow recording as rejected
  const gVeto = makePitStore();
  await assert.rejects(
    editHandlers.RecordOpportunityTriage({
      opportunity: { type: 'Opportunity', id: 'src:opp:pm:pit1' },
      riskState: 'bounded',
      rejectionReason: 'none',
      forecastAssessment: { ...baseFa, riskCritiqueJson: vetoCritiqueJson },
    }, { edit: (_ref, fn) => fn(gVeto.objects) }),
    /vetoTriggered=true blocks riskState=bounded/,
  );
  await editHandlers.RecordOpportunityTriage({
    opportunity: { type: 'Opportunity', id: 'src:opp:pm:pit1' },
    riskState: 'rejected',
    rejectionReason: 'rule_basis_mismatch',
    forecastAssessment: { ...baseFa, invalidationShockVeto: true, recommendedExecutionTier: 'blocked_by_gate', riskCritiqueJson: vetoCritiqueJson },
  }, { edit: (_ref, fn) => fn(gVeto.objects) });
  const vVetoRejected = await queryHandlers.ValidatePredictionOpportunityTriage({
    opportunity: { type: 'Opportunity', id: 'src:opp:pm:pit1' },
    asOf,
  }, { objects: gVeto.objects });
  assert.equal(vVetoRejected.valid, true, JSON.stringify(vVetoRejected.issues));

  // ValidatePredictionOpportunityTriage blocks future citation lookahead and missing critique
  const gFuture = makePitStore();
  gFuture.store.get('Opportunity:src:opp:pm:pit1').properties.riskState = 'bounded';
  gFuture.store.get('Opportunity:src:opp:pm:pit1').properties.rejectionReason = 'none';
  gFuture.store.get('Opportunity:src:opp:pm:pit1').properties.forecastAssessment = {
    ...baseFa,
    sourceCitationsJson: JSON.stringify([
      {
        sourceId: 'src:social:future:1',
        platform: 'x',
        url: 'https://x.com/status/123',
        publishedAtUtc: '2026-12-27T12:15:00.000Z',
        observedAtUtc: '2026-12-27T12:16:00.000Z',
        excerptDigest: 'b'.repeat(64),
      },
    ]),
  };
  const vFuture = await queryHandlers.ValidatePredictionOpportunityTriage({
    opportunity: { type: 'Opportunity', id: 'src:opp:pm:pit1' },
    asOf,
  }, { objects: gFuture.objects });
  assert.equal(vFuture.valid, false);
  assert.ok(vFuture.issues.includes('pit_social_intel_future_citation_lookahead'));

  // 5. CanRegisterHistoricalDataSource accepts canonical event/L2 granularities (tick, event, l2_delta) and rejects bogus ones
  const baseHistInput = {
    sourceId: 'gov:hist-src:pm-gran-test',
    title: 'Polymarket L2 Test Source',
    sourceSlug: 'pmxt-telonex-l2',
    providerName: 'PMXT / Telonex',
    status: 'active',
    indexUrl: 'https://data.pmxt.dev/index.json',
    indexSha256: 'c'.repeat(64),
    changelogRevision: '2026-12-27',
    datasetFamily: 'monday.polymarket_l2_book.v1',
    supportedVenues: ['polymarket'],
    excludedVenues: ['bybit'],
    supportedGranularities: ['l2_delta', 'tick', 'event'],
    supportedSeriesJson: JSON.stringify([
      {
        seriesPath: 'l2/polymarket/book_deltas',
        seriesKind: 'l2_book',
        venue: 'polymarket',
        marketKind: 'PREDICTION_CLOB',
        quote: 'USDC',
        granularity: 'l2_delta',
        partitionUnit: 'month',
        periods: ['2026-07'],
        urlTemplate: 'https://data.pmxt.dev/l2/polymarket/book_deltas/{period}.parquet',
        columns: ['ts_ms', 'market_id', 'side', 'price', 'size'],
        physicalUnits: {
          ts_ms: 'utc_epoch_ms',
          market_id: 'polymarket_condition_id',
          side: 'bid_or_ask',
          price: 'probability_0_to_1',
          size: 'shares_usdc_notional',
        },
        coverageStartUtc: '2025-01-01T00:00:00.000Z',
        coverageEndUtc: '2026-12-20T00:00:00.000Z',
        syncedUntilUtc: '2026-12-20T00:00:00.000Z',
      },
    ]),
    partitioningSpecJson: JSON.stringify({
      partitionedUrlTemplate: 'https://data.pmxt.dev/{seriesPath}/{period}.parquet',
      forbidMixedProtectedBundle: true,
      crossMarketSubstitutionAllowed: false,
      minPurgeGapSeconds: 86400,
    }),
    coverageStartUtc: '2025-01-01T00:00:00.000Z',
    coverageEndUtc: '2026-12-20T00:00:00.000Z',
    upstreamUpdatedAt: '2026-12-24T00:00:00.000Z',
    licenseSpdx: 'MIT',
    attributionTerms: 'Vendor catalog schema only; zero LGPL code imported.',
    knownIssuesJson: JSON.stringify([
      {
        issueId: 'UPSTREAM-LGPL-CODE-EXCLUDED',
        scope: 'global',
        severity: 'high',
        summary: 'Data schema catalog only; zero LGPL-3.0 runtime code imported.',
        caveatRule: 'Consume Parquet layouts via clean-room Python/Rust readers only.',
      },
    ]),
    createdAt: '2026-12-27T00:00:00.000Z',
    knownAt: '2026-12-27T00:00:00.000Z',
    sourceSystem: 'monday-polymarket-catalog-sync',
  };
  const emptyObjects = {
    async read() { throw new Error('not found'); },
    async query() { return { items: [] }; },
  };
  assert.equal(
    await guardHandlers.CanRegisterHistoricalDataSource(baseHistInput, { objects: emptyObjects, principal: { role: 'operator' } }),
    true,
    'CanRegisterHistoricalDataSource must accept canonical Polymarket event/L2 granularities',
  );
  assert.equal(
    await guardHandlers.CanRegisterHistoricalDataSource(
      { ...baseHistInput, supportedGranularities: ['invalid_granularity_xyz'] },
      { objects: emptyObjects, principal: { role: 'operator' } },
    ),
    false,
    'CanRegisterHistoricalDataSource must still reject unknown granularities',
  );
});

test('MondayV3 3.13.0 Research Lab Workflow: unified Study lineage, ApplyStudyPlanScenario four-eyes gate, P0 OperationalReview blocker, ReviewBlockedStudy Automate, and QueryResearchLabIndex', async (t) => {
  // OpenOperationalReview stamps openedAt from the clock. Keep both reviews between the two asOf snapshots.
  t.mock.timers.enable({ apis: ['Date'], now: Date.parse('2026-12-28T12:00:00.000Z') });

  // 1. Schema, RBAC four-eyes separation, and Automate rule verification
  const studyType = model.object('Study');
  for (const prop of [
    'parentStudyRef', 'studySlug', 'stageKey', 'branchRole',
    'falsifiableHypothesis', 'acceptanceCriteria', 'screeningSpecDigest', 'budgetCapJson',
    'gitBranch', 'gitCommitSha', 'externalIssueOrPrRef', 'reportArtifactUri', 'reportArtifactDigest',
  ]) {
    assert.ok(studyType.properties[prop], `Study must expose ${prop}`);
  }
  const reviewType = model.object('OperationalReview');
  for (const prop of ['priority', 'studyStage', 'impactedDecision', 'verificationCondition', 'externalRef']) {
    assert.ok(reviewType.properties[prop], `OperationalReview must expose ${prop}`);
  }
  for (const cat of ['research_hypothesis_review', 'screening_design_review', 'exploratory_recheck', 'workflow_convergence']) {
    assert.ok(reviewType.properties.triggerCategory.schema.enum.includes(cat), `OperationalReview.triggerCategory must include ${cat}`);
  }

  const applyStudyPlanAction = model.document.actionTypes.find((a) => a.apiName === 'ApplyStudyPlanScenario');
  assert.ok(applyStudyPlanAction, 'ApplyStudyPlanScenario action must exist');
  assert.equal(applyStudyPlanAction.submissionCriteria[0].function, 'ScenarioIsApprovedForMerge');
  assert.deepEqual(applyStudyPlanAction.rules[0].objectTypes, ['Study', 'OperationalReview']);
  assert.deepEqual(applyStudyPlanAction.rules[0].linkTypes, ['StudyParentStudy', 'StudyAddressedDirectives', 'OperationalReviewStudy']);

  const blockedRule = V3_AUTOMATE_RULES.find((r) => r.name === 'ReviewBlockedStudy');
  assert.ok(blockedRule, 'ReviewBlockedStudy Automate rule must exist');
  assert.deepEqual(blockedRule.rule.query, { type: 'Study', where: { state: 'Blocked' } });

  // Strict four-eyes RBAC: research-agent drafts/opens reviews but cannot apply merged plans or close reviews;
  // independent-evaluator approves/merges plans and opens/closes reviews but cannot create/update studies directly.
  assert.equal(roles.principals['research-agent'].actions.includes('UpdateStudyPlan'), true);
  assert.equal(roles.principals['research-agent'].actions.includes('ApplyStudyPlanScenario'), false);
  assert.equal(roles.principals['research-agent'].actions.includes('AdvanceOperationalReview'), false);
  assert.equal(roles.principals['independent-evaluator'].actions.includes('ApplyStudyPlanScenario'), true);
  assert.equal(roles.principals['independent-evaluator'].actions.includes('OpenOperationalReview'), true);
  assert.equal(roles.principals['independent-evaluator'].actions.includes('AdvanceOperationalReview'), true);
  assert.equal(roles.principals['independent-evaluator'].actions.includes('CreateStudy'), false);
  assert.equal(roles.principals['independent-evaluator'].actions.includes('UpdateStudyPlan'), false);
  assert.deepEqual(roles.principals['independent-evaluator'].submits, []);

  // 2. Runtime guard, edit, and QueryResearchLabIndex execution against compiled zero-import bundle
  const bundled = await import('../package/implementation.mjs');
  const { guards, edits, queries } = bundled;
  const store = new Map();
  const links = [];
  const recordedQueries = [];
  const keyOf = (ref) => `${ref.type}:${ref.id}`;
  const putObj = (type, id, properties) => {
    const k = `${type}:${id}`;
    const prev = store.get(k);
    store.set(k, { ref: { type, id }, revision: (prev?.revision ?? 0) + 1, properties: { ...properties } });
  };
  const objects = {
    async read(ref) {
      const hit = store.get(keyOf(ref));
      if (!hit) throw new Error(`Missing ${keyOf(ref)}`);
      return hit;
    },
    async query(q) {
      recordedQueries.push(q);
      const { type, where = {}, filter } = q;
      const items = [];
      for (const item of store.values()) {
        if (item.ref.type !== type) continue;
        let ok = true;
        for (const [k, v] of Object.entries(where)) {
          if (item.properties[k] !== v) { ok = false; break; }
        }
        if (!ok) continue;
        if (filter?.op === 'all' && Array.isArray(filter.predicates)) {
          for (const pred of filter.predicates) {
            if (pred.op === 'not' && pred.predicate?.op === 'contains') {
              const arr = item.properties[pred.predicate.property] ?? [];
              if (Array.isArray(arr) && arr.includes(pred.predicate.value)) { ok = false; break; }
            }
          }
        }
        if (ok) items.push(item);
      }
      return { items };
    },
    async follow(fromRef, navName) {
      const navToLink = { parentStudy: 'StudyParentStudy', addressedDirectives: 'StudyAddressedDirectives' };
      const linkType = navToLink[navName];
      return links
        .filter((l) => l.type === linkType && l.from.type === fromRef.type && l.from.id === fromRef.id)
        .map((l) => store.get(keyOf(l.to)))
        .filter(Boolean);
    },
  };
  const makeContext = (actorOwner = 'research-agent') => ({
    objects,
    principal: { actorOwner, owner: actorOwner },
    async edit(targetRef, fn) {
      const graph = {
        ...objects,
        async create(ref, props) { putObj(ref.type, ref.id, props); },
        async edit(ref, _rev, patch) {
          const cur = await objects.read(ref);
          putObj(ref.type, ref.id, { ...cur.properties, ...patch });
        },
        async link(edge) { links.push(edge); },
        async unlink(edge) {
          for (let i = links.length - 1; i >= 0; i -= 1) {
            const l = links[i];
            if (l.type === edge.type && l.from.id === edge.from.id && l.to.id === edge.to.id) links.splice(i, 1);
          }
        },
      };
      await fn(graph);
      return targetRef;
    },
  });

  // Seed one active unmarked directive + one SEALED_HOLDOUT directive (must NEVER leak into QueryResearchLabIndex)
  putObj('LearningDirective', 'gov:dir:pm-maker-fee', {
    directiveId: 'gov:dir:pm-maker-fee',
    title: 'Polymarket V2 maker fee rule',
    status: 'active',
    scope: 'prediction_parity',
    summary: 'Account for p(1-p) taker fees and adverse selection.',
    falsifiedClaim: 'Naive taker copy-trading clears fees.',
    recordedBy: 'operator',
    recordedAt: '2026-12-20T00:00:00.000Z',
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    markings: [],
  });
  putObj('LearningDirective', 'gov:dir:sealed-only', {
    directiveId: 'gov:dir:sealed-only',
    title: 'Sealed holdout directive',
    status: 'active',
    scope: 'prediction_parity',
    summary: 'Confidential holdout observation.',
    falsifiedClaim: 'Hidden.',
    recordedBy: 'independent-evaluator',
    recordedAt: '2026-12-20T00:00:00.000Z',
    dataClassification: { sensitivity: 'RESTRICTED', compartments: ['SEALED_HOLDOUT'] },
    markings: ['SEALED_HOLDOUT'],
  });
  // Seed historically quarantined unmarked directive (must be excluded by containment checks!)
  putObj('LearningDirective', 'gov:dir:funding-outerloop-20261223t063011z', {
    directiveId: 'gov:dir:funding-outerloop-20261223t063011z',
    title: 'Historical quarantined unmarked directive',
    status: 'active',
    scope: 'cross_arb_carry',
    summary: 'Quarantined unmarked sealed holdout leak.',
    falsifiedClaim: 'Quarantined.',
    recordedBy: 'operator',
    recordedAt: '2026-12-23T06:30:11.000Z',
    dataClassification: { sensitivity: 'INTERNAL', compartments: [] },
    markings: [],
  });
  // Seed valid non-expired boundary projection for prediction_parity datasetFamily so StudyTransitionIsValid holdout check passes
  const { buildProtectedWindowBoundaryPayload } = await import('../handlers/protected-window-boundary.mjs');
  const boundaryBuilt = buildProtectedWindowBoundaryPayload({
    boundaryId: 'gov:boundary:pm-test',
    datasetFamily: 'monday.polymarket_onchain.v1',
    boundaryAuthorityProducer: 'independent-evaluator',
    boundaryGeneratedAt: '2026-12-28T00:00:00.000Z',
    boundaryExpiresAt: '2027-12-28T00:00:00.000Z',
    protectedWindows: [],
    restrictedRefDigests: [],
  });
  putObj('ValidationSplit', 'gov:boundary:pm-test', boundaryBuilt.validationSplitProperties);

  // CanCreateStudy guard checks: reject self-parent, missing parent, invalid/negative budgetCapJson
  assert.equal(await guards.CanCreateStudy({
    studyId: 'gov:study:r007-root',
    parentStudyRef: 'gov:study:r007-root',
    paradigm: 'prediction_parity',
    hypothesisAxis: 'representation',
    researchAllocationMode: 'manual',
  }, { objects }), false, 'CanCreateStudy must reject self-parenting');
  assert.equal(await guards.CanCreateStudy({
    studyId: 'gov:study:r007-root',
    parentStudyRef: 'gov:study:does-not-exist',
    paradigm: 'prediction_parity',
    hypothesisAxis: 'representation',
    researchAllocationMode: 'manual',
  }, { objects }), false, 'CanCreateStudy must reject dangling parentStudyRef');
  assert.equal(await guards.CanCreateStudy({
    studyId: 'gov:study:r007-root',
    paradigm: 'prediction_parity',
    hypothesisAxis: 'representation',
    researchAllocationMode: 'manual',
    budgetCapJson: '{"maxTokens":-500}',
  }, { objects }), false, 'CanCreateStudy must reject negative budget caps');
  assert.equal(await guards.CanCreateStudy({
    studyId: 'gov:study:r007-root',
    paradigm: 'prediction_parity',
    hypothesisAxis: 'representation',
    researchAllocationMode: 'manual',
    budgetCapJson: '{"maxTokens":250000,"maxTrials":20}',
  }, { objects }), true);

  // Create root study + stage child study with unified studySlug/stageKey & gitBranch
  await edits.CreateStudy({
    studyId: 'gov:study:r007-root',
    title: 'Fed / Warsh Informed Wallets Research',
    owner: 'research-agent',
    studySlug: 'r007-fed-warsh-wallets',
    stageKey: '01-theory',
    branchRole: 'mainline',
    paradigm: 'prediction_parity',
    hypothesisAxis: 'representation',
    researchAllocationMode: 'manual',
    problem: 'Identify wallets with statistically persistent positive EV on Fed/Warsh markets.',
    targetMetric: 'net_brier_skill_after_fees',
    targetThreshold: 0.03,
    datasetFamily: 'monday.polymarket_onchain.v1',
    addressedDirectiveRefs: ['gov:dir:pm-maker-fee'],
    gitBranch: 'r007-fed-warsh-wallets/01-theory',
    knownAt: '2026-12-28T01:00:00.000Z',
  }, makeContext('research-agent'));

  await edits.CreateStudy({
    studyId: 'gov:study:r007-screening',
    title: 'Fed / Warsh Wallet Screening Design',
    owner: 'research-agent',
    parentStudyRef: 'gov:study:r007-root',
    studySlug: 'r007-fed-warsh-wallets',
    stageKey: '02-screening',
    branchRole: 'stage',
    paradigm: 'prediction_parity',
    hypothesisAxis: 'data_readiness',
    researchAllocationMode: 'manual',
    problem: 'Screen wallets with >=15 resolved markets and positive post-fee markout.',
    targetMetric: 'oos_net_ev_bps',
    targetThreshold: 50,
    datasetFamily: 'monday.polymarket_onchain.v1',
    budgetCapJson: '{"maxTokens":150000,"maxCpuMinutes":30}',
    gitBranch: 'r007-fed-warsh-wallets/02-screening',
    gitCommitSha: 'abcdef1234567',
    externalIssueOrPrRef: '#3',
    knownAt: '2026-12-28T02:00:00.000Z',
  }, makeContext('research-agent'));
  assert.ok(
    links.some((l) => l.type === 'StudyParentStudy' && l.from.id === 'gov:study:r007-screening' && l.to.id === 'gov:study:r007-root'),
    'CreateStudy must emit StudyParentStudy link',
  );

  // CanUpdateStudyPlan must reject cycle (setting root parent -> child)
  assert.equal(await guards.CanUpdateStudyPlan({
    study: { type: 'Study', id: 'gov:study:r007-root' },
    parentStudyRef: 'gov:study:r007-screening',
  }, { objects }), false, 'CanUpdateStudyPlan must reject parent cycle');

  // Move screening study to AwaitingPlanApproval -> MUST be rejected without falsifiableHypothesis + acceptanceCriteria!
  putObj('Study', 'gov:study:r007-screening', {
    ...store.get('Study:gov:study:r007-screening').properties,
    state: 'AwaitingPlanApproval',
  });
  assert.equal(
    await guards.StudyTransitionIsValid(
      { study: { type: 'Study', id: 'gov:study:r007-screening' }, toState: 'Executing' },
      { objects, principal: { actorOwner: 'independent-evaluator' } },
    ),
    false,
    'Structured lab study must fail closed when falsifiableHypothesis/acceptanceCriteria are missing',
  );

  // Post-submission immutability (Codex P1): cannot mutate execution-critical fields while in AwaitingPlanApproval / Executing,
  // but provenance-only updates (reportArtifactUri/Digest, gitCommitSha) remain allowed!
  assert.equal(
    await guards.CanUpdateStudyPlan(
      {
        study: { type: 'Study', id: 'gov:study:r007-screening' },
        budgetCapJson: '{"maxTokens":9999999}',
      },
      { objects },
    ),
    false,
    'CanUpdateStudyPlan must reject mutating execution-critical fields while in AwaitingPlanApproval',
  );
  assert.equal(
    await guards.CanUpdateStudyPlan(
      { study: { type: 'Study', id: 'gov:study:r007-screening' } },
      { objects },
    ),
    true,
    'CanUpdateStudyPlan must still permit provenance-only updates (git/report refs) post-submission',
  );

  // Return to Planning, populate falsifiableHypothesis + acceptanceCriteria + screeningSpecDigest via UpdateStudyPlan, then re-submit to AwaitingPlanApproval
  putObj('Study', 'gov:study:r007-screening', {
    ...store.get('Study:gov:study:r007-screening').properties,
    state: 'Planning',
  });
  assert.equal(
    await guards.CanUpdateStudyPlan(
      {
        study: { type: 'Study', id: 'gov:study:r007-screening' },
        falsifiableHypothesis: 'Top-decile historical Fed wallets fail to beat random baseline by >50bps OOS after V2 fees.',
        acceptanceCriteria: 'Purged OOS net EV > +50bps with t-stat > 2.0 across >=25 unseen markets.',
        screeningSpecDigest: 'b'.repeat(64),
      },
      { objects },
    ),
    true,
  );
  await edits.UpdateStudyPlan({
    study: { type: 'Study', id: 'gov:study:r007-screening' },
    falsifiableHypothesis: 'Top-decile historical Fed wallets fail to beat random baseline by >50bps OOS after V2 fees.',
    acceptanceCriteria: 'Purged OOS net EV > +50bps with t-stat > 2.0 across >=25 unseen markets.',
    screeningSpecDigest: 'b'.repeat(64),
    addressedDirectiveRefs: ['gov:dir:pm-maker-fee'],
  }, makeContext('research-agent'));
  putObj('Study', 'gov:study:r007-screening', {
    ...store.get('Study:gov:study:r007-screening').properties,
    state: 'AwaitingPlanApproval',
  });

  // Self-approval by owner still blocked; independent evaluator now passes when no P0 review is open
  assert.equal(
    await guards.StudyTransitionIsValid(
      { study: { type: 'Study', id: 'gov:study:r007-screening' }, toState: 'Executing' },
      { objects, principal: { actorOwner: 'research-agent' } },
    ),
    false,
    'Owner cannot self-approve AwaitingPlanApproval -> Executing',
  );
  assert.equal(
    await guards.StudyTransitionIsValid(
      { study: { type: 'Study', id: 'gov:study:r007-screening' }, toState: 'Executing' },
      { objects, principal: { actorOwner: 'independent-evaluator' } },
    ),
    true,
  );

  // Open a P1 review -> does NOT block Executing; open a P0 review -> MUST hard-block Executing & Concluded!
  await edits.OpenOperationalReview({
    reviewId: 'gov:review:r007-p1-exploratory',
    target: { type: 'Study', id: 'gov:study:r007-screening' },
    reason: 'Check sensitivity to minimum trade size threshold.',
    priority: 'P1',
    triggerCategory: 'exploratory_recheck',
    impactedDecision: 'Wallet sample size vs noise tradeoff',
    verificationCondition: 'Sensitivity table across $50/$200/$500 cutoffs attached.',
    externalRef: '#4',
  }, makeContext('independent-evaluator'));
  assert.equal(
    await guards.StudyTransitionIsValid(
      { study: { type: 'Study', id: 'gov:study:r007-screening' }, toState: 'Executing' },
      { objects, principal: { actorOwner: 'independent-evaluator' } },
    ),
    true,
    'Open P1 review should track without blocking Executing',
  );

  await edits.OpenOperationalReview({
    reviewId: 'gov:review:r007-p0-screening',
    target: { type: 'Study', id: 'gov:study:r007-screening' },
    reason: 'Potential survivorship bias in wallet selection window.',
    priority: 'P0',
    triggerCategory: 'screening_design_review',
    impactedDecision: 'Whether 02-screening enters compute execution',
    verificationCondition: 'Confirm wallet universe is selected strictly before OOS start timestamp.',
    externalRef: '#2',
  }, makeContext('independent-evaluator'));
  assert.equal(
    await guards.StudyTransitionIsValid(
      { study: { type: 'Study', id: 'gov:study:r007-screening' }, toState: 'Executing' },
      { objects, principal: { actorOwner: 'independent-evaluator' } },
    ),
    false,
    'Open P0 OperationalReview must fail-closed block Study Executing transition',
  );

  // QueryResearchLabIndex enforces strict PIT asOf (earlier asOf excludes later reviews),
  // returns unified canonical paths, parent-child tree, P0-first queue, and excludes SEALED_HOLDOUT directives
  const earlierIndex = await queries.QueryResearchLabIndex(
    { asOf: '2026-12-28T02:30:00.000Z', studySlug: 'r007-fed-warsh-wallets' },
    { objects },
  );
  assert.equal(earlierIndex.summary.openP0Reviews, 0, 'Earlier PIT asOf must not leak reviews opened later');

  const labIndex = await queries.QueryResearchLabIndex(
    { asOf: '2026-12-29T00:00:00.000Z', studySlug: 'r007-fed-warsh-wallets' },
    { objects },
  );
  // Reconstruct every mutable input at the same knowledge cutoff under current permissions.
  for (const type of ['Study', 'OperationalReview', 'ValidationSplit', 'EvaluationReport',
    'DecisionLog', 'DecisionObservation', 'LearningDirective']) {
    const reads = recordedQueries.filter(q => q.type === type && q.asOf?.knowledgeAt === labIndex.asOf);
    assert.equal(reads.length, 1, type);
    assert.equal(reads[0].asOf.validAt, undefined);
  }
  await assert.rejects(queries.QueryResearchLabIndex({ asOf: labIndex.asOf }, {
    objects: { ...objects, model: { scenario: {} } },
  }), /historical.*unavailable/i);
  assert.equal(labIndex.schema, 'monday.v3.research_lab_index.v1');
  assert.equal(labIndex.summary.totalStudies, 2);
  assert.equal(labIndex.summary.totalChildBranches, 1);
  assert.equal(labIndex.summary.openP0Reviews, 1);
  assert.equal(labIndex.summary.openP1Reviews, 1);
  assert.equal(labIndex.summary.activeUnmarkedDirectives, 1, 'SEALED_HOLDOUT and quarantined historical directives must never leak into lab index');
  assert.deepEqual(labIndex.activeDirectives.map((d) => d.directiveId), ['gov:dir:pm-maker-fee']);
  assert.deepEqual(labIndex.studies[1].missingActiveDirectiveIds, [], 'Quarantined directives must not appear in missingActiveDirectiveIds');
  assert.deepEqual(
    labIndex.studies.map((s) => s.canonicalPath),
    ['r007-fed-warsh-wallets/01-theory', 'r007-fed-warsh-wallets/02-screening'],
  );
  assert.deepEqual(labIndex.studies[0].childStudyIds, ['gov:study:r007-screening']);
  assert.equal(labIndex.studies[0].readyForExecution, false, 'Proposed study must never be marked readyForExecution');
  assert.equal(labIndex.studies[1].blockedByP0, true);
  assert.equal(labIndex.studies[1].readyForExecution, false);
  assert.deepEqual(
    labIndex.openReviewQueue.map((r) => `${r.priority}:${r.reviewId}`),
    ['P0:gov:review:r007-p0-screening', 'P1:gov:review:r007-p1-exploratory'],
  );

  // Closing a review can unblock plan review. It cannot grant execution.
  await edits.AdvanceOperationalReview(
    { review: { type: 'OperationalReview', id: 'gov:review:r007-p0-screening' }, toStatus: 'resolved' },
    makeContext('independent-evaluator'),
  );
  assert.equal(
    await guards.StudyTransitionIsValid(
      { study: { type: 'Study', id: 'gov:study:r007-screening' }, toState: 'Executing' },
      { objects, principal: { actorOwner: 'independent-evaluator' } },
    ),
    true,
    'Closing P0 OperationalReview must unblock Study transition',
  );
  const afterClose = await queries.QueryResearchLabIndex(
    { studySlug: 'r007-fed-warsh-wallets' },
    { objects },
  );
  assert.equal(afterClose.summary.openP0Reviews, 0);
  assert.equal(afterClose.studies[1].blockedByP0, false);
  assert.equal(afterClose.studies[1].readyForPlanReview, true);
  assert.equal(afterClose.studies[1].readyForExecution, false);
  assert.equal(afterClose.studies[1].boundaryProtectionVerified, true);
  const studyKey = 'Study:gov:study:r007-screening';
  const original = store.get(studyKey);
  assert.equal(afterClose.studies[1].revision, original.revision);
  putObj('Study', original.ref.id, { ...original.properties, datasetFamily: 'monday.bybit_l2_ofp.v1' });
  const otherFamily = await queries.QueryResearchLabIndex({ studySlug: 'r007-fed-warsh-wallets' }, { objects });
  assert.equal(otherFamily.studies[1].boundaryProtectionVerified, false);
  assert.equal(otherFamily.studies[1].readyForPlanReview, false);
  store.set(studyKey, original);
  const boundaryKey = 'ValidationSplit:gov:boundary:pm-test';
  const currentBoundary = store.get(boundaryKey);
  store.delete(boundaryKey);
  const noBoundary = await queries.QueryResearchLabIndex({ studySlug: 'r007-fed-warsh-wallets' }, { objects });
  assert.equal(noBoundary.studies[1].boundaryProtectionVerified, false);
  assert.equal(noBoundary.studies[1].readyForPlanReview, false);
  store.set(boundaryKey, currentBoundary);

  const reference = store.get('LearningDirective:gov:dir:pm-maker-fee').properties;
  for (const scope of ['monday.bybit_l2_ofp.v1', 'trend_alpha', 'prediction_parity_notes', 'unknown']) {
    const directiveId = 'gov:dir:' + scope;
    putObj('LearningDirective', directiveId, { ...reference, directiveId, scope });
  }
  const familyId = 'gov:dir:family';
  putObj('LearningDirective', familyId, { ...reference, directiveId: familyId, scope: 'monday.polymarket_onchain.v1' });
  const scoped = await queries.QueryResearchLabIndex({ studySlug: 'r007-fed-warsh-wallets' }, { objects });
  assert.deepEqual(scoped.studies[1].missingActiveDirectiveIds, [familyId]);
  assert.equal(scoped.studies[1].readyForPlanReview, false);
  assert.ok(scoped.activeDirectives.some(d => d.scope === 'unknown'));
  assert.equal(scoped.studies[1].datasetFamily, 'monday.polymarket_onchain.v1');

  // Executing study must block direct plan mutation via UpdateStudyPlan and report readyForExecution=false (already executing)
  putObj('Study', 'gov:study:r007-screening', {
    ...store.get('Study:gov:study:r007-screening').properties,
    state: 'Executing',
  });
  assert.equal(
    await guards.CanUpdateStudyPlan(
      { study: { type: 'Study', id: 'gov:study:r007-screening' }, falsifiableHypothesis: 'tampered post-approval' },
      { objects },
    ),
    false,
    'CanUpdateStudyPlan must block post-approval plan tampering in Executing state',
  );
  const whileExecuting = await queries.QueryResearchLabIndex(
    { asOf: '2026-12-29T00:00:00.000Z', studySlug: 'r007-fed-warsh-wallets' },
    { objects },
  );
  assert.equal(whileExecuting.studies[1].readyForExecution, false, 'Executing study is no longer in AwaitingPlanApproval');
});
