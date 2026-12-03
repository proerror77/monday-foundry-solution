// The only code Monday runs inside MDN Foundry: read-only guards and reports, the edits that span a
// range of days, and the relations that follow from keys. The engine checks each guard before an action
// and again under the commit's write lock, so a guard decides and the edit only carries the decision out.
//
// Loaded by the engine from its exact bytes, so this file imports nothing.

const MAX_DAYS = 366;
const DAY_MS = 86_400_000;

/** Every UTC day from first to last, or undefined when the range is not real, ordered and bounded. */
export function daysBetween(firstDay, lastDay) {
  const first = Date.parse(`${firstDay}T00:00:00Z`), last = Date.parse(`${lastDay}T00:00:00Z`);
  const real = (value, at) => Number.isFinite(at) && new Date(at).toISOString().slice(0, 10) === value;
  if (!real(firstDay, first) || !real(lastDay, last) || last < first || (last - first) / DAY_MS >= MAX_DAYS) return undefined;
  return Array.from({ length: (last - first) / DAY_MS + 1 }, (_, n) => new Date(first + n * DAY_MS).toISOString().slice(0, 10));
}

const overlaps = (p, { firstDay, lastDay }) => p.firstDay <= lastDay && p.lastDay >= firstDay;
const covers = (p, { firstDay, lastDay }) => p.firstDay <= firstDay && p.lastDay >= lastDay;

/**
 * The state a relied-upon claim takes after a look at some of its days, or undefined when it stands.
 * A look without `since` is declared live: commits are serialized, so it is after every claim on record.
 */
export function standingAfter(claim, { own, role, since, ...look }) {
  const beforehand = instant => since !== undefined && Date.parse(since) < Date.parse(instant);
  if (beforehand(claim.claimedAt)) return 'disputed';
  if (claim.state === 'scored') return beforehand(claim.scoredAt) ? 'broken' : undefined;
  return own && role === 'holdout_scored' && covers(look, claim) ? 'scored' : 'broken';
}

/**
 * The months a range touches, each with the days wanted from it and its stored record.
 * A month nobody has recorded has no record yet, and all its days are untouched.
 */
async function monthsOf({ market, firstDay, lastDay }, objects) {
  const days = daysBetween(firstDay, lastDay);
  if (!days) return undefined;
  const months = new Map();
  for (const day of days) {
    const id = `${market.id}:${day.slice(0, 7)}`;
    if (!months.has(id)) months.set(id, { ref: { type: 'MarketMonth', id }, wanted: [] });
    months.get(id).wanted.push(Number(day.slice(8)));
  }
  for (const record of await objects.readBatch([...months.values()].map(m => m.ref))) months.get(record.ref.id).record = record;
  return [...months.values()].map(month => {
    const { exposedDays = [], reservedDays = [] } = month.record?.properties ?? {};
    const exposed = new Set(exposedDays), reserved = new Map(reservedDays.map(r => [r.day, r]));
    return {
      ...month, exposedDays, reservedDays,
      days: month.wanted.map(day => ({ day, exposed: exposed.has(day), reservation: exposed.has(day) ? undefined : reserved.get(day) })),
    };
  });
}

const everyDay = async (input, objects, test) => {
  const months = await monthsOf(input, objects);
  return Boolean(months) && months.every(month => month.days.every(test));
};

const REQUIRED_MARKING = {
  walk_forward_oos: 'FOLD_VALIDATION', out_of_sample: 'FOLD_VALIDATION', diagnostic: 'FOLD_VALIDATION', holdout_scored: 'SEALED_HOLDOUT',
};
const NEXT_STUDY_STATE = { planned: 'running', running: 'reported' };

const guards = {
  async DayRangeIsValid({ firstDay, lastDay }) { return daysBetween(firstDay, lastDay) !== undefined; },

  async MarketDaysAreUntouched(input, { objects }) {
    return everyDay(input, objects, day => !day.exposed && !day.reservation);
  },

  async MarketDaysAreFreeFor(input, { objects }) {
    return everyDay(input, objects, day => !day.reservation || day.reservation.study === input.study.id);
  },

  async HoldoutScoringIsClaimed(input, { objects }) {
    if (input.role !== 'holdout_scored') return true;
    const days = (await monthsOf(input, objects))?.flatMap(month => month.days);
    if (!days?.every(day => day.reservation?.study === input.study.id)) return false;
    // A claim is scored whole, so no day is left reserved behind it.
    const claims = await Promise.all([...new Set(days.map(day => day.reservation.claim))].map(id => objects.read({ type: 'HoldoutClaim', id })));
    return claims.every(({ properties: p }) => p.firstDay >= input.firstDay && p.lastDay <= input.lastDay);
  },

  async ExposureContradictsClaim({ exposure, study, market, claimedAt, ...range }, { objects }) {
    const { properties: p } = await objects.read(exposure);
    const looked = await objects.follow(exposure, 'study');
    const ownScoring = looked[0]?.ref.id === study.id && p.role === 'holdout_scored';
    return looked.length === 1 && !ownScoring && p.marketId === market.id
      && overlaps(p, range) && Date.parse(p.exposedSince) < Date.parse(claimedAt);
  },

  async FindingKeepsMarkings({ exposure, markings }, { objects }) {
    const required = REQUIRED_MARKING[(await objects.read(exposure)).properties.role];
    return !required || markings.includes(required);
  },

  async StudyMayMoveTo({ study, state }, { objects }) {
    return NEXT_STUDY_STATE[(await objects.read(study)).properties.state] === state;
  },

  async ClaimMayBeWithdrawn({ claim }, { objects }) {
    const { properties: p } = await objects.read(claim);
    return p.state === 'accepted'
      && everyDay({ market: { id: p.marketId }, ...p }, objects, day => day.reservation?.claim === claim.id);
  },
};

async function MarketDayReport(input, { objects }) {
  const counts = { untouched: 0, reserved: 0, exposed: 0 };
  const months = await monthsOf(input, objects);
  if (!months) return { untouched: false, days: counts, exposures: [], claims: [] };
  for (const { days } of months) for (const day of days) counts[day.exposed ? 'exposed' : day.reservation ? 'reserved' : 'untouched'] += 1;
  const collect = async link => {
    const found = new Map();
    for (const month of months) if (month.record)
      for (const item of await objects.follow(month.ref, link)) if (overlaps(item.properties, input)) found.set(item.ref.id, item);
    return Promise.all([...found.values()].sort((a, b) => a.ref.id.localeCompare(b.ref.id))
      .map(async item => ({ item, study: (await objects.follow(item.ref, 'study'))[0]?.ref.id ?? '' })));
  };
  return {
    untouched: counts.reserved === 0 && counts.exposed === 0,
    days: counts,
    exposures: (await collect('exposures')).map(({ item: { ref, properties: p }, study }) =>
      ({ id: ref.id, study, role: p.role, firstDay: p.firstDay, lastDay: p.lastDay, exposedSince: p.exposedSince })),
    claims: (await collect('holdoutClaims')).map(({ item: { ref, properties: p }, study }) => ({ id: ref.id, study, state: p.state })),
  };
}

/** Rewrite the wanted days of every month in the range, creating months nobody has recorded yet. */
async function editMonths(graph, input, change) {
  const months = await monthsOf(input, graph);
  for (const month of months) {
    const next = change(month);
    if (month.record) {
      const before = JSON.stringify(Object.keys(next).map(name => month[name])), after = JSON.stringify(Object.values(next));
      if (before !== after) await graph.edit(month.ref, month.record.revision, next);
      continue;
    }
    const { id } = month.ref;
    await graph.create(month.ref, { id, title: id, marketId: input.market.id, month: id.slice(-7), exposedDays: [], reservedDays: [], ...next });
    await graph.link({ type: 'MonthMarket', from: month.ref, to: { type: 'Market', id: input.market.id } });
  }
  return months.map(month => month.ref);
}

/** Let go of every day a claim still holds. */
const release = (graph, { ref: { id }, properties: p }) =>
  editMonths(graph, { market: { id: p.marketId }, firstDay: p.firstDay, lastDay: p.lastDay }, ({ reservedDays }) => ({ reservedDays: reservedDays.filter(r => r.claim !== id) }));

/** Claims on overlapping days that are still relied upon. */
async function reliedUponClaims(graph, { market, firstDay, lastDay }) {
  const found = [];
  let cursor;
  do {
    const page = await graph.query({
      type: 'HoldoutClaim', where: { marketId: market.id }, limit: 100, cursor,
      filter: { op: 'all', predicates: [
        { op: 'lte', property: 'firstDay', value: lastDay }, { op: 'gte', property: 'lastDay', value: firstDay },
        { op: 'in', property: 'state', values: ['accepted', 'scored'] },
      ] },
    });
    found.push(...page.items);
    cursor = page.cursor;
  } while (cursor);
  return found;
}

const stageExposure = (input, context, { since, basis }) => {
  const result = { type: 'Exposure', id: input.id };
  const { role, firstDay, lastDay } = input;
  return context.edit(result, async graph => {
    const claims = await reliedUponClaims(graph, input);
    const months = await editMonths(graph, input, ({ wanted, exposedDays, reservedDays }) => ({
      exposedDays: [...new Set([...exposedDays, ...wanted])].sort((a, b) => a - b),
      reservedDays: reservedDays.filter(({ day }) => !wanted.includes(day)),
    }));
    await graph.create(result, {
      id: input.id, title: input.title, marketId: input.market.id, role, firstDay, lastDay, basis, exposedSince: since ?? new Date().toISOString(),
    });
    await graph.linkBatch([
      { type: 'ExposureStudy', from: result, to: input.study },
      ...months.map(month => ({ type: 'ExposureMonths', from: result, to: month })),
    ]);
    for (const claim of claims) {
      const own = (await graph.follow(claim.ref, 'study'))[0]?.ref.id === input.study.id;
      const scoredAt = (await graph.follow(claim.ref, 'scoredBy'))[0]?.properties.exposedSince;
      const state = standingAfter({ ...claim.properties, scoredAt }, { own, role, since, firstDay, lastDay });
      if (!state) continue;
      await graph.edit(claim.ref, claim.revision, { state });
      await graph.link({ type: state === 'scored' ? 'ClaimScoring' : 'ClaimContradictions', from: claim.ref, to: result });
      await release(graph, claim);
    }
  });
};

const stageClaim = (input, context, state, claimedAt) => {
  const result = { type: 'HoldoutClaim', id: input.id };
  const reserve = ({ wanted, reservedDays }) => ({
    reservedDays: [...reservedDays, ...wanted.map(day => ({ day, study: input.study.id, claim: input.id }))].sort((a, b) => a.day - b.day),
  });
  return context.edit(result, async graph => {
    const months = await editMonths(graph, input, state === 'accepted' ? reserve : () => ({}));
    await graph.create(result, {
      id: input.id, title: input.title, marketId: input.market.id, statement: input.statement,
      firstDay: input.firstDay, lastDay: input.lastDay, state, claimedAt,
    });
    await graph.linkBatch([
      { type: 'ClaimStudy', from: result, to: input.study },
      ...months.map(month => ({ type: 'ClaimMonths', from: result, to: month })),
      ...(input.exposure ? [{ type: 'ClaimContradictions', from: result, to: input.exposure }] : []),
    ]);
  });
};

// The trading system. A relation is a key: `type.key` names a `to`, and the relation is called `name` there and `back` here.
const key = (link, type, name, column, to, back) => ({ link, type, name, key: column, to, back });
export const KEYS = [
  key('SystemAssetClasses', 'AssetClass', 'system', 'systemId', 'TradingSystem', 'assetClasses'),
  key('AssetClassVenues', 'Venue', 'assetClasses', 'assetClassIds', 'AssetClass', 'venues'),
  key('VenueInstruments', 'Instrument', 'venue', 'venueId', 'Venue', 'instruments'),
  key('AssetClassInstruments', 'Instrument', 'assetClass', 'assetClassId', 'AssetClass', 'instruments'),
  key('VenueAccounts', 'TradingAccount', 'venue', 'venueId', 'Venue', 'accounts'),
  key('StrategyRuns', 'StrategyRun', 'strategy', 'strategyId', 'Strategy', 'runs'),
  key('HostRuns', 'StrategyRun', 'host', 'hostId', 'Host', 'runs'),
  key('AccountRuns', 'StrategyRun', 'account', 'accountId', 'TradingAccount', 'runs'),
  key('AccountPositions', 'Position', 'account', 'accountId', 'TradingAccount', 'positions'),
  key('InstrumentPositions', 'Position', 'instrument', 'instrumentId', 'Instrument', 'positions'),
  key('RunPositions', 'Position', 'run', 'runId', 'StrategyRun', 'positions'),
  key('SystemReadings', 'TableReading', 'system', 'systemId', 'TradingSystem', 'readings'),
];
/** The tables, each after every table its rows name. */
export const TABLES = ['TradingSystem', 'AssetClass', 'Venue', 'Instrument', 'TradingAccount', 'Strategy', 'Host', 'StrategyRun', 'Position'];
const SCENE = [...TABLES, 'TableReading'];
const CLOCK_SKEW_MS = 5 * 60_000;
const keysOf = (properties, column) => [properties[column] ?? []].flat();

async function every(objects, type) {
  const found = [];
  let cursor;
  do {
    const page = await objects.query({ type, limit: 100, cursor });
    found.push(...page.items);
    cursor = page.cursor;
  } while (cursor);
  return found;
}

const readingsOf = (objects, tables) => objects.readBatch(Object.keys(tables).map(id => ({ type: 'TableReading', id })));

async function LoadIsLater({ tables, readAt }, { objects }) {
  const at = Date.parse(readAt), known = await readingsOf(objects, tables);
  return at <= Date.now() + CLOCK_SKEW_MS && known.every(({ properties }) => at >= Date.parse(properties.claimedAt));
}

async function LoadIsOpen({ tables, readAt }, { objects }) {
  const known = await readingsOf(objects, tables);
  return known.length === Object.keys(tables).length && known.every(({ properties }) => Date.parse(properties.claimedAt) === Date.parse(readAt));
}

async function LoadIsWhole({ tables }, { objects }) {
  const whole = await Promise.all(Object.entries(tables).map(async ([type, rows]) => (await every(objects, type)).length === rows));
  return whole.every(Boolean);
}

const OpenLoad = ({ systemId, tables, readAt }, context) => context.edit({ type: 'TableReading', id: Object.keys(tables)[0] }, async graph => {
  const known = new Map((await readingsOf(graph, tables)).map(object => [object.ref.id, object]));
  for (const [id, rows] of Object.entries(tables)) {
    const ref = { type: 'TableReading', id }, before = known.get(id), claim = { systemId, claimedAt: readAt, rows };
    if (!before) await graph.create(ref, { id, title: id, ...claim });
    else if (Object.entries(claim).some(([name, value]) => before.properties[name] !== value)) await graph.edit(ref, before.revision, claim);
  }
});

// Relations say what exists now. A run that was stopped keeps its record and leaves them.
export const ended = (type, properties) => type === 'StrategyRun' && properties.state === 'stopped';

const CloseLoad = ({ tables }, context) => context.edit({ type: 'TableReading', id: Object.keys(tables)[0] }, async graph => {
  await relateByKeys(graph);
  for (const { ref, revision, properties: { claimedAt, readAt } } of await readingsOf(graph, tables)) if (readAt !== claimedAt) await graph.edit(ref, revision, { readAt: claimedAt });
});

async function relateByKeys(graph) {
  const rows = new Map();
  for (const type of SCENE) rows.set(type, await every(graph, type));
  for (const { link, type, name, key: column, to } of KEYS) {
    const there = new Set(rows.get(to).map(object => object.ref.id));
    for (const { ref, properties } of rows.get(type)) {
      const wanted = ended(type, properties) ? [] : keysOf(properties, column).filter(id => there.has(id));
      const now = (await graph.follow(ref, name)).map(object => object.ref.id);
      const edge = id => ({ type: link, from: ref, to: { type: to, id } });
      for (const id of now) if (!wanted.includes(id)) await graph.unlink(edge(id));
      await graph.linkBatch(wanted.filter(id => !now.includes(id)).map(edge));
    }
  }
}

// Provisional, in seconds: when a heartbeat is late, when it is lost, and when an account or a table counts as unread.
const LATE = 15, LOST = 60, UNREAD = 30;
/** The tables that change by the second, and the reasons that make a system unsafe rather than worth a look. */
const LIVE = ['TradingAccount', 'Host', 'StrategyRun', 'Position'], UNSAFE = ['unexplained', 'unattended', 'misplaced', 'unread', 'oldTable', 'changed'];

/** The tables that a load opened or closed between two looks at their readings. */
const movedIn = (before, after) => {
  const was = new Map(before.map(r => [r.id, r]));
  return after.filter(r => was.get(r.id)?.claimedAt !== r.claimedAt || was.get(r.id).readAt !== r.readAt);
};

/** The whole system at one instant, from what is on record alone: the rows of each type, and the readings before they were read. */
export function safety(rows, at, before = rows.TableReading) {
  const { Venue: venues, Instrument: instruments, TradingAccount: accounts, Host: hosts, StrategyRun: runs, Position: positions, TableReading: readings } = rows;
  const by = list => new Map(list.map(item => [item.id, item]));
  const account = by(accounts), host = by(hosts), run = by(runs), instrument = by(instruments);
  // An instant that is missing, or ahead of now by more than clocks differ, says nothing.
  const since = instant => {
    const seconds = instant ? Math.round((Date.parse(at) - Date.parse(instant)) / 1000) : -Infinity;
    return seconds < -LATE ? null : Math.max(0, seconds);
  };
  const sums = list => {
    const side = name => list.filter(p => p.side === name).reduce((total, p) => total + p.notionalUsd, 0), long = side('long'), short = side('short');
    return { long, short, gross: long + short, net: long - short, positions: list.length };
  };
  const status = r => {
    const on = host.get(r.hostId), silent = since(r.lastBeatAt);
    if (r.state === 'stopped') return 'stopped';
    if (!on || on.state === 'stopped' || on.lastBeatAt && (since(on.lastBeatAt) ?? Infinity) > LOST) return 'hostDown';
    if (silent === null || silent > LOST) return 'silent';
    return silent > LATE ? 'late' : r.state;
  };
  const watching = new Set(runs.filter(r => ['running', 'paused', 'late'].includes(status(r))).map(r => r.id));
  const isTest = p => account.get(p.accountId)?.environment === 'test';
  const placed = p => run.has(p.runId) && account.has(p.accountId);
  const real = positions.filter(p => !isTest(p)), claimed = real.filter(placed);
  const mine = accounts.filter(a => a.environment === 'real'), known = mine.length > 0, noEquity = mine.filter(a => a.equityUsd === undefined);
  const old = instant => (since(instant) ?? Infinity) > UNREAD, read = by(readings), unread = mine.filter(a => old(a.readAt));
  const oldTable = LIVE.filter(type => known && old(read.get(type)?.readAt)).map(id => ({ id, title: id }));
  const ids = new Map(SCENE.map(type => [type, new Set(rows[type].map(row => row.id))]));
  const dangling = KEYS.filter(k => !['AccountPositions', 'RunPositions'].includes(k.link))
    .flatMap(k => rows[k.type].filter(row => !ended(k.type, row) && keysOf(row, k.key).some(id => !ids.get(k.to).has(id))));
  // Once its load is closed, a table stays what that load left. What moved while this was read is half old and half new.
  const moving = movedIn(before, readings), settled = r => r.readAt === r.claimedAt && !moving.includes(r);
  const current = runs.filter(r => !ended('StrategyRun', r));
  const reasons = Object.entries({
    unexplained: real.filter(p => !placed(p)),
    unattended: claimed.filter(p => !watching.has(p.runId)),
    misplaced: claimed.filter(p => run.get(p.runId).mode !== 'live' || run.get(p.runId).accountId !== p.accountId),
    unread, oldTable, noEquity,
    changed: readings.filter(r => settled(r) && rows[r.id].length !== r.rows), moving,
    idle: current.filter(r => !watching.has(r.id) && !positions.some(p => p.runId === r.id)),
    late: runs.filter(r => status(r) === 'late'),
    noAccount: venues.filter(v => !mine.some(a => a.venueId === v.id)),
    noRun: hosts.filter(h => h.state !== 'stopped' && !current.some(r => r.hostId === h.id)),
    unseen: hosts.filter(h => h.state === 'unknown' && !h.lastBeatAt && current.some(r => r.hostId === h.id)),
    dangling,
  }).filter(([, found]) => found.length)
    .map(([kind, found]) => ({ kind, subjects: [...by(found).values()].map(({ id, title }) => ({ id, title })).sort((a, b) => a.id.localeCompare(b.id)) }));
  const coins = [...new Set(real.map(p => instrument.get(p.instrumentId)?.underlying ?? 'unknown'))];
  return {
    at,
    verdict: reasons.some(r => UNSAFE.includes(r.kind)) ? 'unsafe' : !known ? 'unknown' : reasons.length ? 'watch' : 'safe',
    atLeast: !known || unread.length + oldTable.length > 0,
    equityUsd: mine.length > noEquity.length ? mine.reduce((total, a) => total + (a.equityUsd ?? 0), 0) : null,
    total: sums(real), test: sums(positions.filter(isTest)),
    venues: venues.map(v => ({ id: v.id, title: v.title, ...sums(real.filter(p => account.get(p.accountId)?.venueId === v.id)) })).sort((a, b) => a.id.localeCompare(b.id)),
    coins: coins.map(id => ({ id, ...sums(real.filter(p => (instrument.get(p.instrumentId)?.underlying ?? 'unknown') === id)) })).sort((a, b) => b.gross - a.gross || a.id.localeCompare(b.id)),
    runs: runs.map(r => { const held = sums(real.filter(p => p.runId === r.id)); return { id: r.id, title: r.title, status: status(r), silentSeconds: since(r.lastBeatAt), positions: held.positions, gross: held.gross }; }).sort((a, b) => a.id.localeCompare(b.id)),
    reasons,
  };
}

async function TradingSafety({ at }, { objects }) {
  const rowsOf = async type => (await every(objects, type)).map(object => object.properties);
  for (let left = 3; ; left -= 1) {
    const before = await rowsOf('TableReading'), rows = await Promise.all(TABLES.map(async type => [type, await rowsOf(type)])), after = await rowsOf('TableReading');
    if (left === 1 || !movedIn(before, after).length) return safety({ ...Object.fromEntries(rows), TableReading: after }, at ?? new Date().toISOString(), before);
  }
}

const notPulled = async () => { throw new Error('The tables of the trading system are submitted, not pulled'); };

const edits = {
  RecordExposure: async (input, context) => stageExposure(input, context, { basis: 'live_record' }),
  ImportExposure: async (input, context) => stageExposure(input, context, { since: input.exposedSince, basis: input.basis }),
  ClaimUntouchedHoldout: async (input, context) => stageClaim(input, context, 'accepted', new Date().toISOString()),
  RecordDisputedClaim: async (input, context) => stageClaim(input, context, 'disputed', input.claimedAt),
  WithdrawHoldoutClaim: async ({ claim }, context) => context.edit(claim, async graph => {
    const held = await graph.read(claim);
    await release(graph, held);
    await graph.edit(claim, held.revision, { state: 'withdrawn' });
  }),
  OpenLoad, CloseLoad,
};

export function register() {
  return {
    handlers: new Map(Object.entries({ ...guards, MarketDayReport, LoadIsLater, LoadIsOpen, LoadIsWhole, TradingSafety, ReadTradingTables: notPulled, ...edits })),
    sources: new Map(TABLES.map(type => [`${type}Table`, { assertCurrent: async () => {}, apply: notPulled }])),
  };
}
