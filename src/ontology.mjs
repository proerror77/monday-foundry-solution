// Monday's Ontology: object types, the relations between them, and the few actions that may
// create them. Everything else (storage, history, permissions, process mining, the workbench)
// is MDN Foundry's.
import { addProcessLogs } from '@mdn-foundry/engine/packages/ontology/process-definition.js';

const text = { type: 'string', minLength: 1, maxLength: 4000 };
const slug = { type: 'string', pattern: '^[a-z0-9][a-z0-9-]{0,79}$' };
const day = { type: 'string', pattern: '^\\d{4}-\\d{2}-\\d{2}$' };
const instant = { type: 'string', format: 'date-time' };
const sha256 = { type: 'string', pattern: '^[a-f0-9]{64}$' };
const dayOfMonth = { type: 'integer', minimum: 1, maximum: 31 };
const oneOf = (...values) => ({ type: 'string', enum: values });
const ref = {
  type: 'object', required: ['type', 'id'], additionalProperties: false,
  properties: { type: { type: 'string' }, id: { type: 'string', minLength: 1 } },
};

export const ROLES = ['development', 'walk_forward_oos', 'out_of_sample', 'holdout_scored', 'diagnostic'];
export const STUDY_STATES = ['planned', 'running', 'reported', 'superseded'];
export const BASES = ['live_record', 'merged_report', 'pull_request_commit', 'uncommitted_report'];
export const CLAIM_STATES = ['accepted', 'scored', 'withdrawn', 'disputed', 'broken'];

const property = (description, schema, required = true) => ({ description, schema, required });
const objectType = (apiName, displayName, description, properties, idSchema = slug) => ({
  apiName, displayName, description, primaryKey: 'id', titleProperty: 'title', scope: 'organization', interfaces: {},
  properties: { id: property('Identity', idSchema), title: property('Title', text), ...properties },
});
const linkType = (apiName, description, from, to) => ({
  apiName, description,
  from: { type: from[0], name: from[1], cardinality: from[2] },
  to: { type: to[0], name: to[1], cardinality: to[2] },
});

const objectTypes = [
  objectType('Market', 'Market', 'A venue and product line whose data is looked at together', {
    venue: property('Venue', slug), product: property('Product line', slug),
  }),
  objectType('MarketMonth', 'Market Month', 'Where looks at one Market, and claims on it, meet: its days in one UTC calendar month', {
    marketId: property('Market', slug), month: property('UTC calendar month', { type: 'string', pattern: '^\\d{4}-\\d{2}$' }),
    exposedDays: property('Days some Study has looked at', { type: 'array', items: dayOfMonth, uniqueItems: true }),
    reservedDays: property('Days an accepted Holdout Claim holds', {
      type: 'array', items: { type: 'object', additionalProperties: false, required: ['day', 'study', 'claim'], properties: { day: dayOfMonth, study: slug, claim: slug } },
    }),
  }, { type: 'string', pattern: '^[a-z0-9][a-z0-9-]{0,79}:\\d{4}-\\d{2}$' }),
  objectType('Study', 'Study', 'One bounded research question whose outcome is written down', {
    question: property('Question', text),
    boundary: property('Where it ran', oneOf('canonical_campaign', 'out_of_boundary_diagnostic')),
    state: property('Progress', oneOf(...STUDY_STATES)),
    pullRequest: property('Pull request', text, false),
    commitSha: property('Merge commit', { type: 'string', pattern: '^[a-f0-9]{40}$' }, false),
  }),
  objectType('Exposure', 'Exposure', 'A Study looked at outcomes on a range of Market Days', {
    marketId: property('Market', slug), role: property('How the outcomes were used', oneOf(...ROLES)),
    firstDay: property('First UTC day', day), lastDay: property('Last UTC day', day),
    exposedSince: property('The days count as seen from this instant', instant),
    basis: property('What the record rests on', oneOf(...BASES)),
  }),
  objectType('HoldoutClaim', 'Holdout Claim', 'A statement that the days about to be scored had no earlier Exposure', {
    marketId: property('Market', slug), statement: property('Claim as published', text),
    firstDay: property('First UTC day', day), lastDay: property('Last UTC day', day),
    state: property('Standing', oneOf(...CLAIM_STATES)), claimedAt: property('When it was made', instant),
  }),
  objectType('Hypothesis', 'Hypothesis', 'A statement about the market that a Study tests', {
    statement: property('Statement', text), family: property('Family', slug),
  }),
  objectType('CostModel', 'Cost Model', 'The trading costs a Finding was measured under', {
    roundTripBps: property('Round-trip cost in basis points', { type: 'number', minimum: 0 }),
    includesFunding: property('Includes funding', { type: 'boolean' }),
  }),
  objectType('Finding', 'Finding', 'A result a Study reports about a Hypothesis', {
    statement: property('Result as reported', text),
    verdict: property('Direction of the evidence', oneOf('supports', 'contradicts', 'inconclusive')),
    netBps: property('Net basis points per trade', { type: 'number' }, false),
    sampleCount: property('Trades or sequences', { type: 'integer', minimum: 0 }, false),
    markings: property('Markings a reader must hold', { type: 'array', items: oneOf('FOLD_VALIDATION', 'SEALED_HOLDOUT'), uniqueItems: true }),
  }),
  objectType('Dataset', 'Dataset', 'A frozen, content-addressed input', {
    universe: property('Instruments and how they were chosen', text),
    firstDay: property('First UTC day', day), lastDay: property('Last UTC day', day),
  }, sha256),
  objectType('Evidence', 'Evidence', 'A content-addressed artifact that backs a Study', {
    kind: property('Kind', oneOf('report', 'manifest', 'model_bundle', 'verification')),
    location: property('Where it is kept', text), committed: property('Committed to the repository', { type: 'boolean' }),
  }, sha256),
];

const linkTypes = [
  linkType('MonthMarket', 'The Market a month belongs to', ['MarketMonth', 'market', 'one'], ['Market', 'months', 'many']),
  linkType('DatasetMarket', 'The Market a Dataset describes', ['Dataset', 'market', 'one'], ['Market', 'datasets', 'many']),
  linkType('StudyHypotheses', 'What a Study tests', ['Study', 'hypotheses', 'many'], ['Hypothesis', 'studies', 'many']),
  linkType('StudyDatasets', 'What a Study read', ['Study', 'datasets', 'many'], ['Dataset', 'studies', 'many']),
  linkType('StudyEvidence', 'What backs a Study', ['Study', 'evidence', 'many'], ['Evidence', 'studies', 'many']),
  linkType('StudyBuildsOn', 'Earlier work a Study reuses', ['Study', 'buildsOn', 'many'], ['Study', 'builtUponBy', 'many']),
  linkType('StudySupersedes', 'Earlier work a Study corrects', ['Study', 'supersedes', 'many'], ['Study', 'supersededBy', 'many']),
  linkType('ExposureStudy', 'Who looked', ['Exposure', 'study', 'one'], ['Study', 'exposures', 'many']),
  linkType('ExposureMonths', 'Where it looked', ['Exposure', 'months', 'many'], ['MarketMonth', 'exposures', 'many']),
  linkType('ClaimStudy', 'Who claims', ['HoldoutClaim', 'study', 'one'], ['Study', 'holdoutClaims', 'many']),
  linkType('ClaimMonths', 'Where it claims', ['HoldoutClaim', 'months', 'many'], ['MarketMonth', 'holdoutClaims', 'many']),
  linkType('ClaimScoring', 'The look that scored a claim', ['HoldoutClaim', 'scoredBy', 'one'], ['Exposure', 'scores', 'many']),
  linkType('ClaimContradictions', 'The looks that dispute or break a claim', ['HoldoutClaim', 'contradictedBy', 'many'], ['Exposure', 'contradicts', 'many']),
  linkType('FindingExposure', 'The look a Finding comes from', ['Finding', 'exposure', 'one'], ['Exposure', 'findings', 'many']),
  linkType('FindingHypothesis', 'What a Finding is about', ['Finding', 'hypothesis', 'one'], ['Hypothesis', 'findings', 'many']),
  linkType('FindingCostModel', 'The costs a Finding assumes', ['Finding', 'costModel', 'one'], ['CostModel', 'findings', 'many']),
];

const parameters = (required, optional = {}) => ({
  type: 'object', additionalProperties: false, required: Object.keys(required), properties: { ...required, ...optional },
});
const parameter = name => ({ parameter: name });
const idOf = name => ({ parameter: name, path: ['id'] });
const range = { market: ref, firstDay: day, lastDay: day };

const predicate = (apiName, description, input) => ({ apiName, description, parameters: parameters(input), returns: { type: 'boolean' } });
const functionTypes = [
  predicate('DayRangeIsValid', 'A bounded range of real calendar days', { firstDay: day, lastDay: day }),
  predicate('MarketDaysAreUntouched', 'No Study has looked at or reserved any day in the range', range),
  predicate('MarketDaysAreFreeFor', 'No day in the range is reserved by another Study', { ...range, study: ref }),
  predicate('HoldoutScoringIsClaimed', 'Scoring a holdout needs this Study\'s own accepted claim on every day', { ...range, study: ref, role: oneOf(...ROLES) }),
  predicate('ExposureContradictsClaim', 'An earlier look at some of the claimed days, other than this Study scoring them', { ...range, exposure: ref, study: ref, claimedAt: instant }),
  predicate('FindingKeepsMarkings', 'A Finding carries the marking its Exposure requires', { exposure: ref, markings: { type: 'array', items: { type: 'string' } } }),
  predicate('StudyMayMoveTo', 'Study states only move forward', { study: ref, state: oneOf(...STUDY_STATES) }),
  predicate('ClaimMayBeWithdrawn', 'A live claim with no exposed day', { claim: ref }),
  {
    apiName: 'MarketDayReport', description: 'Who has looked at, or reserved, a range of days',
    parameters: parameters(range),
    returns: {
      type: 'object', additionalProperties: false, required: ['untouched', 'days', 'exposures', 'claims'],
      properties: {
        untouched: { type: 'boolean' },
        days: { type: 'object', additionalProperties: false, required: ['untouched', 'reserved', 'exposed'], properties: { untouched: { type: 'integer' }, reserved: { type: 'integer' }, exposed: { type: 'integer' } } },
        exposures: { type: 'array', items: { type: 'object', additionalProperties: false, required: ['id', 'study', 'role', 'firstDay', 'lastDay', 'exposedSince'], properties: { id: { type: 'string' }, study: { type: 'string' }, role: { type: 'string' }, firstDay: { type: 'string' }, lastDay: { type: 'string' }, exposedSince: { type: 'string' } } } },
        claims: { type: 'array', items: { type: 'object', additionalProperties: false, required: ['id', 'study', 'state'], properties: { id: { type: 'string' }, study: { type: 'string' }, state: { type: 'string' } } } },
      },
    },
  },
];

const criterion = (fn, names, message) => ({ function: fn, arguments: Object.fromEntries(names.map(n => [n, parameter(n)])), message });
const VALID_RANGE = criterion('DayRangeIsValid', ['firstDay', 'lastDay'], 'Use ordered, real UTC calendar days within one year');

const actionTypes = [];
/** A declarative action: the engine writes it without any code of ours. */
const declare = (apiName, description, required, rules, result, options = {}) => actionTypes.push({
  apiName, description, parameters: parameters(required, options.optional), objectParameters: options.objects ?? {},
  submissionCriteria: options.criteria ?? [], rules, result,
});
/** An action whose edits span a range of days, so a Function computes them inside the same commit. */
const compute = (apiName, description, required, objects, criteria) => {
  const input = parameters(required);
  functionTypes.push({ apiName, description, parameters: input, returns: ref, edits: true });
  actionTypes.push({ apiName, description, parameters: input, objectParameters: objects, submissionCriteria: criteria, function: apiName });
};
/** Parameters reuse the object's own schemas, so a writer can never drift from what it writes. */
const register = (type, names, { optional = [], narrow = {} } = {}) => {
  const { properties } = objectTypes.find(object => object.apiName === type);
  const schemas = list => Object.fromEntries(list.map(name => [name, narrow[name] ?? properties[name].schema]));
  declare(`Register${type}`, `Record a ${type}`, schemas(['id', 'title', ...names]),
    [{ op: 'createObject', object: { type, id: parameter('id') }, properties: Object.fromEntries(['id', 'title', ...names, ...optional].map(name => [name, parameter(name)])) }],
    { type, id: parameter('id') }, { optional: schemas(optional) });
};
const relate = (apiName, description, link, from, to) => declare(apiName, description, { [from[0]]: ref, [to[0]]: ref },
  [{ op: 'addLink', link, from: { type: from[1], id: idOf(from[0]) }, to: { type: to[1], id: idOf(to[0]) } }],
  { type: from[1], id: idOf(from[0]) }, { objects: { [from[0]]: from[1], [to[0]]: to[1] } });

register('Market', ['venue', 'product']);
register('Hypothesis', ['statement', 'family']);
register('CostModel', ['roundTripBps', 'includesFunding']);
register('Evidence', ['kind', 'location', 'committed']);
register('Study', ['question', 'boundary', 'state'], { optional: ['pullRequest', 'commitSha'], narrow: { state: oneOf('planned', 'reported') } });
declare('RegisterDataset', 'Record a Dataset and the Market it describes',
  { id: sha256, title: text, universe: text, firstDay: day, lastDay: day, market: ref },
  [{ op: 'createObject', object: { type: 'Dataset', id: parameter('id') }, properties: Object.fromEntries(['id', 'title', 'universe', 'firstDay', 'lastDay'].map(n => [n, parameter(n)])) },
    { op: 'addLink', link: 'DatasetMarket', from: { type: 'Dataset', id: parameter('id') }, to: { type: 'Market', id: idOf('market') } }],
  { type: 'Dataset', id: parameter('id') }, { objects: { market: 'Market' }, criteria: [VALID_RANGE] });

relate('LinkStudyHypothesis', 'State what a Study tests', 'StudyHypotheses', ['study', 'Study'], ['hypothesis', 'Hypothesis']);
relate('LinkStudyDataset', 'State what a Study read', 'StudyDatasets', ['study', 'Study'], ['dataset', 'Dataset']);
relate('LinkStudyEvidence', 'Attach Evidence to a Study', 'StudyEvidence', ['study', 'Study'], ['evidence', 'Evidence']);
relate('LinkStudyBuildsOn', 'State earlier work a Study reuses', 'StudyBuildsOn', ['study', 'Study'], ['earlier', 'Study']);

declare('MoveStudy', 'Move a Study forward', { study: ref, revision: { type: 'integer', minimum: 1 }, state: oneOf('running', 'reported') },
  [{ op: 'editObject', object: parameter('study'), expectedRevision: parameter('revision'), properties: { state: parameter('state') } }],
  { type: 'Study', id: idOf('study') },
  { objects: { study: 'Study' }, criteria: [criterion('StudyMayMoveTo', ['study', 'state'], 'Study states only move forward')] });
declare('SupersedeStudy', 'Record that a later Study corrects an earlier one', { study: ref, revision: { type: 'integer', minimum: 1 }, by: ref },
  [{ op: 'editObject', object: parameter('study'), expectedRevision: parameter('revision'), properties: { state: { literal: 'superseded' } } },
    { op: 'addLink', link: 'StudySupersedes', from: { type: 'Study', id: idOf('by') }, to: { type: 'Study', id: idOf('study') } }],
  { type: 'Study', id: idOf('study') }, { objects: { study: 'Study', by: 'Study' } });

declare('RecordFinding', 'Record a result and the Exposure it came from',
  { id: slug, title: text, statement: text, verdict: oneOf('supports', 'contradicts', 'inconclusive'), markings: { type: 'array', items: oneOf('FOLD_VALIDATION', 'SEALED_HOLDOUT'), uniqueItems: true }, exposure: ref, hypothesis: ref, costModel: ref },
  [{ op: 'createObject', object: { type: 'Finding', id: parameter('id') }, properties: Object.fromEntries(['id', 'title', 'statement', 'verdict', 'markings', 'netBps', 'sampleCount'].map(n => [n, parameter(n)])) },
    ...[['FindingExposure', 'Exposure', 'exposure'], ['FindingHypothesis', 'Hypothesis', 'hypothesis'], ['FindingCostModel', 'CostModel', 'costModel']]
      .map(([link, type, name]) => ({ op: 'addLink', link, from: { type: 'Finding', id: parameter('id') }, to: { type, id: idOf(name) } }))],
  { type: 'Finding', id: parameter('id') },
  {
    optional: { netBps: { type: 'number' }, sampleCount: { type: 'integer', minimum: 0 } },
    objects: { exposure: 'Exposure', hypothesis: 'Hypothesis', costModel: 'CostModel' },
    criteria: [criterion('FindingKeepsMarkings', ['exposure', 'markings'], 'A Finding must carry the marking its Exposure requires')],
  });

const looking = { id: slug, title: text, study: ref, ...range, role: oneOf(...ROLES) };
const lookingObjects = { study: 'Study', market: 'Market' };
const FREE = criterion('MarketDaysAreFreeFor', ['market', 'firstDay', 'lastDay', 'study'], 'Another Study has reserved some of these days');
// Asked before looking, so a refusal prevents the look.
compute('RecordExposure', 'Declare, before looking, that a Study is about to look at outcomes', looking, lookingObjects,
  [VALID_RANGE, FREE, criterion('HoldoutScoringIsClaimed', ['market', 'firstDay', 'lastDay', 'study', 'role'], 'Claim every day of the holdout before scoring it, and score the whole claim')]);
// A look that already happened is a fact. It is never refused; it disputes or breaks the claims it touches.
compute('ImportExposure', 'Record a look that happened without being declared first',
  { ...looking, exposedSince: instant, basis: oneOf(...BASES.slice(1)) }, lookingObjects, [VALID_RANGE]);
compute('ClaimUntouchedHoldout', 'Reserve untouched days before scoring them',
  { id: slug, title: text, study: ref, ...range, statement: text }, lookingObjects,
  [VALID_RANGE, criterion('MarketDaysAreUntouched', ['market', 'firstDay', 'lastDay'], 'Some of these days were already exposed or are reserved; ask MarketDayReport who looked')]);
compute('RecordDisputedClaim', 'Record a published claim together with the earlier Exposure that contradicts it',
  { id: slug, title: text, study: ref, ...range, statement: text, claimedAt: instant, exposure: ref }, { ...lookingObjects, exposure: 'Exposure' },
  [VALID_RANGE, criterion('ExposureContradictsClaim', ['exposure', 'study', 'market', 'firstDay', 'lastDay', 'claimedAt'], 'That Exposure is not an earlier look at the claimed days, or it is this Study scoring them')]);
compute('WithdrawHoldoutClaim', 'Release days that were claimed but never scored', { claim: ref }, { claim: 'HoldoutClaim' },
  [criterion('ClaimMayBeWithdrawn', ['claim'], 'Only an accepted claim with no exposed day can be withdrawn')]);

export const document = {
  id: 'Monday', version: '0.2.0',
  objectTypes, linkTypes, interfaceTypes: [], functionTypes, actionTypes, dataSources: [],
};

// Process logs come from the engine's committed edit history; nothing here writes them.
addProcessLogs(document, [{ type: 'Study', property: 'state' }, { type: 'HoldoutClaim', property: 'state' }]);
const machinery = (log, model) => { objectTypes.find(o => o.apiName === log).machinery = model; };
machinery('StudyStateLog', {
  states: [{ name: 'planned' }, { name: 'running', dwellSeconds: 14 * 86400 }, { name: 'reported' }, { name: 'superseded', terminal: true }],
  transitions: [
    { from: null, to: 'planned', action: 'RegisterStudy' }, { from: null, to: 'reported', action: 'RegisterStudy' },
    { from: 'planned', to: 'running', action: 'MoveStudy' }, { from: 'running', to: 'reported', action: 'MoveStudy' },
    { from: 'reported', to: 'superseded', action: 'SupersedeStudy' },
  ],
});
machinery('HoldoutClaimStateLog', {
  states: [{ name: 'accepted', dwellSeconds: 30 * 86400 }, { name: 'scored' }, { name: 'withdrawn', terminal: true }, { name: 'disputed', terminal: true }, { name: 'broken', terminal: true }],
  transitions: [
    { from: null, to: 'accepted', action: 'ClaimUntouchedHoldout' }, { from: null, to: 'disputed', action: 'RecordDisputedClaim' },
    { from: 'accepted', to: 'withdrawn', action: 'WithdrawHoldoutClaim' },
    ...['RecordExposure', 'ImportExposure'].flatMap(action => ['scored', 'broken'].map(to => ({ from: 'accepted', to, action }))),
    ...['accepted', 'scored'].map(from => ({ from, to: 'disputed', action: 'ImportExposure' })),
    { from: 'scored', to: 'broken', action: 'ImportExposure' },
  ],
});
