// The trading system: what it trades and where, through which accounts, what it holds, and what is running it.
// Every object mirrors one row of a table that someone else owns. A relation is a key: one row naming another.
import { criterion, instant, linkType, objectType, oneOf, parameters, predicate, property, ref, slug, text } from './define.mjs';
import { KEYS, TABLES } from './implementation.mjs';

const usd = { type: 'number' }, size = { type: 'number', minimum: 0 }, rows = { type: 'integer', minimum: 0 };
const positionId = { type: 'string', pattern: '^[a-z0-9][a-z0-9-]{0,79}\\.[a-z0-9][a-z0-9-]{0,79}\\.(long|short)$' };

const objectTypes = [
  objectType('TradingSystem', 'Trading System', 'Everything one owner trades with', {}),
  objectType('AssetClass', 'Asset Class', 'A kind of thing the Trading System trades, such as Crypto', {
    systemId: property('Trading System', slug),
  }),
  objectType('Venue', 'Venue', 'An exchange or a chain where Asset Classes are traded', {
    kind: property('Kind', oneOf('exchange', 'chain')), assetClassIds: property('Asset Classes', { type: 'array', items: slug }),
  }),
  objectType('Instrument', 'Instrument', 'One thing that can be traded on a Venue, such as the BTCUSDT perpetual', {
    venueId: property('Venue', slug), assetClassId: property('Asset Class', slug),
    symbol: property('Symbol on the Venue', text), product: property('Product', oneOf('spot', 'perpetual', 'future', 'option', 'event')),
    underlying: property('What its price follows', text), quote: property('Currency it is priced in', text),
  }),
  objectType('TradingAccount', 'Trading Account', 'An account or a wallet that can hold Positions on a Venue', {
    venueId: property('Venue', slug), kind: property('Kind', oneOf('account', 'wallet')),
    environment: property('Real money, or test money', oneOf('real', 'test')),
    equityUsd: property('Equity in USD when last read', usd, false), readAt: property('Last read at', instant, false),
  }),
  objectType('Strategy', 'Strategy', 'A way of deciding what to hold', { summary: property('What it does', text) }),
  objectType('Host', 'Host', 'A machine that Strategy Runs run on', {
    location: property('Cloud and region', text), state: property('State', oneOf('running', 'stopped', 'changing', 'unknown')),
    lastBeatAt: property('Last heartbeat at', instant, false),
  }),
  objectType('StrategyRun', 'Strategy Run', 'One Strategy, run by one Host, on one Trading Account', {
    strategyId: property('Strategy', slug), hostId: property('Host', slug), accountId: property('Trading Account', slug),
    mode: property('What it may do', oneOf('paper', 'shadow', 'live')), state: property('State', oneOf('running', 'paused', 'stopped')),
    program: property('Program', text, false), version: property('Version of the program', text, false),
    startedAt: property('Started at', instant, false), lastBeatAt: property('Last heartbeat at', instant, false),
  }),
  objectType('Position', 'Position', 'What a Trading Account holds of one Instrument, on one side', {
    accountId: property('Trading Account', slug), instrumentId: property('Instrument', slug),
    runId: property('Strategy Run that opened it', slug, false),
    side: property('Side', oneOf('long', 'short')), quantity: property('Quantity', size), notionalUsd: property('Size in USD', size),
    entryPrice: property('Average entry price', size, false), markPrice: property('Mark price', size, false),
    unrealizedPnlUsd: property('Unrealized profit in USD', usd, false), liquidationPrice: property('Liquidation price', size, false),
  }, positionId),
];
// When each table was last read. A load claims the table first, so a delayed one is refused before it changes
// anything. The table counts as read when that load is closed, and from then on has as many rows as it had.
const tableReading = objectType('TableReading', 'Table Reading', 'When one table of the Trading System was last read', {
  systemId: property('Trading System', slug), claimedAt: property('The latest load is of this instant', instant), rows: property('How many rows the latest load has', rows),
  readAt: property('Last read at', instant, false),
}, oneOf(...TABLES));

const propertiesOf = type => [...objectTypes, tableReading].find(t => t.apiName === type).properties;
const DESCRIPTIONS = {
  SystemAssetClasses: 'What the Trading System trades', AssetClassVenues: 'Where an Asset Class is traded',
  VenueInstruments: 'What can be traded on a Venue', AssetClassInstruments: 'The Asset Class of an Instrument',
  VenueAccounts: 'The Venue an account is on', StrategyRuns: 'The Strategy a run runs', HostRuns: 'The Host a run runs on',
  AccountRuns: 'The account a run uses', AccountPositions: 'The account that holds a Position',
  InstrumentPositions: 'What a Position is in', RunPositions: 'The run a Position comes from', SystemReadings: 'The Trading System a table belongs to',
};
const linkTypes = KEYS.map(({ link, type, name, key, to, back }) =>
  linkType(link, DESCRIPTIONS[link], [type, name, propertiesOf(type)[key].schema.type === 'array' ? 'many' : 'one'], [to, back, 'many']));

const dataSources = objectTypes.map(({ apiName, properties }) => ({
  apiName: `${apiName}Table`, objectType: apiName, function: 'ReadTradingTables',
  properties: Object.fromEntries(Object.keys(properties).map(name => [name, name])),
}));

const shape = properties => ({ type: 'object', additionalProperties: false, required: Object.keys(properties), properties });
const list = items => ({ type: 'array', items });
const word = { type: 'string' }, count = { type: 'integer' };
const sums = { long: usd, short: usd, gross: usd, net: usd, positions: count };
const opening = {
  systemId: slug,
  tables: { type: 'object', additionalProperties: false, minProperties: 1, properties: Object.fromEntries(TABLES.map(type => [type, rows])) },
  readAt: instant,
};
const functionTypes = [
  { apiName: 'ReadTradingTables', description: 'Where the tables come from. They are submitted by their reader, not pulled', parameters: parameters({}), returns: { type: 'object' } },
  {
    apiName: 'TradingSafety', description: 'What the Trading System holds in all, what is running it, and what is not safe', parameters: parameters({}, { at: instant }),
    returns: shape({
      at: word, verdict: oneOf('safe', 'watch', 'unsafe', 'unknown'), atLeast: { type: 'boolean' }, equityUsd: { type: ['number', 'null'] }, total: shape(sums), test: shape(sums),
      venues: list(shape({ id: word, title: word, ...sums })), coins: list(shape({ id: word, ...sums })),
      runs: list(shape({ id: word, title: word, status: oneOf('running', 'paused', 'late', 'silent', 'hostDown', 'stopped'), silentSeconds: { type: ['integer', 'null'] }, positions: count, gross: usd })),
      reasons: list(shape({ kind: oneOf('unexplained', 'unattended', 'misplaced', 'unread', 'idle', 'late', 'noAccount', 'noRun', 'unseen', 'dangling', 'oldTable', 'changed', 'moving', 'noEquity'), subjects: list(shape({ id: word, title: word })) })),
    }),
  },
  predicate('LoadIsLater', 'No later load of these tables is on record, and this one is not from the future', { tables: opening.tables, readAt: instant }),
  { apiName: 'OpenLoad', description: 'Claim that these tables, as they were at one instant, are about to be loaded', parameters: parameters(opening), returns: ref, edits: true },
  predicate('LoadIsOpen', 'These tables are claimed by the load of this instant, and by no later one', { tables: opening.tables, readAt: instant }),
  predicate('LoadIsWhole', 'As many rows of each table are on record as the load has', { tables: opening.tables }),
  { apiName: 'CloseLoad', description: 'Make every relation what its keys say, and count these tables as read', parameters: parameters(opening), returns: ref, edits: true },
];
const actionTypes = [{
  apiName: 'OpenLoad', description: 'Claim that these tables, as they were at one instant, are about to be loaded', parameters: parameters(opening), objectParameters: {},
  submissionCriteria: [criterion('LoadIsLater', ['tables', 'readAt'], 'A later load of one of these tables is on record, or this one is from the future')], function: 'OpenLoad',
}, {
  apiName: 'CloseLoad', description: 'Make every relation what its keys say, and count these tables as read', parameters: parameters(opening), objectParameters: {},
  submissionCriteria: [
    criterion('LoadIsOpen', ['tables', 'readAt'], 'A later load has claimed one of these tables, or nobody has'),
    criterion('LoadIsWhole', ['tables'], 'One of these tables does not have as many rows on record as the load has'),
  ], function: 'CloseLoad',
}];

export const trading = { objectTypes: [...objectTypes, tableReading], linkTypes, dataSources, functionTypes, actionTypes };
