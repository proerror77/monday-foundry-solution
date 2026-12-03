// The only code Monday runs inside MDN Foundry: read-only guards, plus the edits that span a range
// of days. The engine checks each guard before an action and again under the commit's write lock,
// so a guard decides and the edit only carries the decision out.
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
};

export function register() {
  return { handlers: new Map(Object.entries({ ...guards, MarketDayReport, ...edits })) };
}
