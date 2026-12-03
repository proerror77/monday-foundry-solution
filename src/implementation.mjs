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
const CLOCK_SKEW_MS = 5 * 60_000;
const distinct = values => new Set(values).size === values.length;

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

  async CloudReadingIsLater({ account, readAt }, { objects }) {
    const [known] = await objects.readBatch([{ type: 'CloudAccount', id: account.id }]);
    const at = Date.parse(readAt);
    return at <= Date.now() + CLOCK_SKEW_MS && !(known && at <= Date.parse(known.properties.lastReadAt));
  },

  async CloudReadingIsWhole({ account, hosts, formerHosts, openPorts, storage }, { objects }) {
    const ids = { Host: [...hosts, ...formerHosts].map(h => h.id), OpenPort: openPorts.map(p => p.id), Storage: storage.map(s => s.id) };
    const there = new Set(hosts.map(h => h.id));
    if (![account.id, ...Object.values(ids).flat()].every(id => id.startsWith(`${account.provider}:`))) return false;
    if (!Object.values(ids).every(distinct)) return false;
    if (![...openPorts, ...storage].every(item => distinct(item.hosts) && item.hosts.every(id => there.has(id)))) return false;
    const refs = Object.entries(ids).flatMap(([type, list]) => list.map(id => ({ type, id })));
    return (await objects.readBatch(refs)).every(({ properties: p }) => p.accountId === account.id);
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

/** Create it, or edit the fields that differ. A field that is not given stays as it is. */
async function put(graph, ref, stored, fields) {
  const given = Object.entries(fields).filter(([, value]) => value !== undefined);
  if (!stored) return graph.create(ref, { id: ref.id, ...Object.fromEntries(given) });
  const changed = given.filter(([name, value]) => JSON.stringify(value) !== JSON.stringify(stored.properties[name]));
  if (changed.length) await graph.edit(ref, stored.revision, Object.fromEntries(changed));
}

/** What a Cloud Account holds: the relation to it, and what its objects become when they are listed and when they are not. */
const HOLDINGS = {
  Host: { relation: 'hosts', link: 'HostAccount', gone: { state: 'missing', publicAddress: false } },
  OpenPort: { relation: 'openPorts', link: 'OpenPortAccount', on: 'OpenPortHosts', there: { state: 'open' }, gone: { state: 'closed' } },
  Storage: { relation: 'storage', link: 'StorageAccount', on: 'StorageHosts', there: { state: 'present' }, gone: { state: 'gone' } },
};

/** Make the Hosts an Open Port or a disk is related to exactly these. */
async function relateHosts(graph, link, from, ids) {
  const now = (await graph.follow(from, 'hosts')).map(host => host.ref.id);
  const edge = id => ({ type: link, from, to: { type: 'Host', id } });
  for (const id of now) if (!ids.includes(id)) await graph.unlink(edge(id));
  await graph.linkBatch(ids.filter(id => !now.includes(id)).map(edge));
}

async function RecordCloudReading({ account: { id, ...account }, readAt, formerHosts, ...listed }, context) {
  const result = { type: 'CloudAccount', id };
  return context.edit(result, async graph => {
    const stored = async (type, ids) => new Map((await graph.readBatch(ids.map(item => ({ type, id: item })))).map(object => [object.ref.id, object]));
    await put(graph, result, (await stored('CloudAccount', [id])).get(id), { ...account, lastReadAt: readAt });
    const heardOf = new Set(formerHosts.map(host => host.id));

    for (const [type, { relation, link, on, there, gone }] of Object.entries(HOLDINGS)) {
      const items = listed[relation], ids = new Set(items.map(item => item.id));
      const before = await graph.follow(result, relation), related = new Set(before.map(object => object.ref.id));
      for (const object of before) if (!ids.has(object.ref.id)) {
        await graph.unlink({ type: link, from: object.ref, to: result });
        if (on) await relateHosts(graph, on, object.ref, []);
        if (!heardOf.has(object.ref.id)) await put(graph, object.ref, object, gone);
      }
      const known = await stored(type, [...ids]);
      for (const { id: item, hosts, ...seen } of items) {
        const ref = { type, id: item };
        await put(graph, ref, known.get(item), { accountId: id, ...there, ...seen });
        if (on) await relateHosts(graph, on, ref, hosts);
      }
      await graph.linkBatch(items.filter(item => !related.has(item.id)).map(item => ({ type: link, from: { type, id: item.id }, to: result })));
    }

    // Hosts that are gone: what was read while they existed stays. What was unknown about them is filled in.
    const known = await stored('Host', [...heardOf]);
    for (const { id: host, title = host, zone = 'unknown', machineType, state, createdAt, createdBy, deletedAt, deletedBy } of formerHosts) {
      const object = known.get(host), was = object?.properties ?? { title: host, zone: 'unknown', labels: [] };
      const ended = state === 'deleted' ? { state, deletedAt, deletedBy } : was.state === 'deleted' ? {} : { state };
      await put(graph, { type: 'Host', id: host }, object, {
        accountId: id, labels: was.labels, publicAddress: false,
        title: was.title === host ? title : was.title, zone: was.zone === 'unknown' || zone.startsWith(was.zone) ? zone : was.zone,
        machineType: was.machineType ?? machineType, createdAt: was.createdAt ?? createdAt, createdBy: was.createdBy ?? createdBy, ...ended,
      });
    }
  });
}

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
  RecordCloudReading,
};

export function register() {
  return { handlers: new Map(Object.entries({ ...guards, MarketDayReport, ...edits })) };
}
