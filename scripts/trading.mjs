// Loads the tables of the trading system. The engine writes the objects; their keys then decide the relations.
// A load is whole or not made. A table that was not read is left alone; an empty one says nothing exists.
import { randomUUID } from 'node:crypto';
import { readdirSync, readFileSync } from 'node:fs';
import { setTimeout as delay } from 'node:timers/promises';
import { Ontology } from '@mdn-foundry/engine/packages/ontology/model.js';
import { ended, KEYS, TABLES } from '../src/implementation.mjs';
import { document } from '../src/ontology.mjs';

export { TABLES };
const model = new Ontology(document);
const plain = row => JSON.parse(JSON.stringify(row));
const given = row => Object.fromEntries(Object.entries(plain(row)).filter(([, value]) => value !== null).sort(([a], [b]) => a.localeCompare(b)));
const chunks = (list, size) => Array.from({ length: Math.ceil(list.length / size) }, (_, n) => list.slice(n * size, (n + 1) * size));

/** The tables kept in a folder, one file for each: `Venue.json` holds the rows of Venue. */
export function readTables(folder) {
  return Object.fromEntries(readdirSync(folder).filter(file => file.endsWith('.json')).map(file => [file.slice(0, -5), JSON.parse(readFileSync(`${folder}/${file}`, 'utf8'))]));
}

/** Everything that keeps these tables from being loaded. */
export function problemsIn(tables) {
  const found = Object.keys(tables).filter(name => !TABLES.includes(name)).map(name => `${name} is not a table of the trading system`);
  if (!Object.keys(tables).length) found.push('there is no table to load');
  for (const type of TABLES.filter(type => Object.hasOwn(tables, type))) {
    const seen = new Set();
    if (!Array.isArray(tables[type])) found.push(`${type} is not a list of rows`);
    else for (const row of tables[type].map(row => row ?? {})) {
      const name = `${type} ${row.id ?? 'without an id'}`;
      if (seen.has(row.id)) found.push(`${name} is listed twice`);
      seen.add(row.id);
      if (type === 'Position' && row.id !== [row.accountId, row.instrumentId, row.side].join('.')) found.push(`${name} is not called by its account, instrument and side`);
      try { model.parseObject({ type, id: String(row.id) }, plain(row)); } catch (error) {
        found.push(...(error.issues ?? [{ path: [], message: error.message }]).map(issue => `${[name, ...issue.path].join(', ')}: ${issue.message}`));
      }
    }
  }
  return found;
}

/** What the rows will name that nobody has on record. A fact is loaded all the same, and the report says it dangles. */
export function missingIn(tables, stored) {
  const after = type => tables[type] ?? stored[type] ?? [];
  return KEYS.filter(({ type }) => TABLES.includes(type)).flatMap(({ type, key, to }) => {
    const there = new Set(after(to).map(row => row.id));
    return after(type).filter(row => !ended(type, row)).flatMap(row => [row[key] ?? []].flat().filter(id => !there.has(id)).map(id => `${type} ${row.id} names ${id} as its ${key}`));
  });
}

async function rowsOf(client, type) {
  const found = [];
  for (let cursor; ;) {
    const page = await client.query({ type, limit: 100, cursor });
    found.push(...page.items.map(item => item.properties));
    if (!(cursor = page.cursor)) return found;
  }
}

const onRecord = async client => Object.fromEntries(await Promise.all(TABLES.map(async type => [type, await rowsOf(client, type)])));

async function submit(client, input) {
  const { id } = await client.service('submit_index', input);
  for (let left = 300; ; left -= 1) {
    const { state, error } = await client.service('index_status', { id });
    if (state === 'applied') return;
    if (state !== 'pending' || !left) throw new Error(`${input.source} was not applied: ${error ?? state}`);
    await delay(100);
  }
}

/** Make what is on record exactly these tables, as they were at one instant. */
export async function load(client, tables, { observedAt = new Date().toISOString(), batch = 500 } = {}) {
  const problems = problemsIn(tables), read = TABLES.filter(type => tables[type]), counts = {};
  if (problems.length) throw new Error(`Nothing was loaded:\n- ${problems.join('\n- ')}`);
  const systemId = [...tables.TradingSystem ?? [], ...await rowsOf(client, 'TradingSystem')][0]?.id;
  if (!systemId) throw new Error('Nothing was loaded:\n- no TradingSystem is on record, or among these tables');
  const claim = { systemId, tables: Object.fromEntries(read.map(type => [type, tables[type].length])), readAt: observedAt }, attempt = randomUUID();
  await client.apply('OpenLoad', claim);
  const stored = await onRecord(client);
  for (const type of read) {
    const ids = new Set(tables[type].map(row => row.id)), gone = stored[type].map(row => row.id).filter(id => !ids.has(id));
    const parts = [...chunks(tables[type].map(plain), batch).map(rows => ({ rows })), ...chunks(gone, batch).map(deleted => ({ rows: [], deleted }))];
    for (const [n, part] of parts.entries()) {
      const { claimedAt } = (await client.object('TableReading', type)).properties;
      if (Date.parse(claimedAt) !== Date.parse(observedAt)) throw new Error(`A later load has claimed ${type}, so this one stopped`);
      await submit(client, { source: `${type}Table`, stream: attempt, offset: n + 1, mode: 'batch', observedAt, ...part });
    }
    counts[type] = { rows: ids.size, gone: gone.length };
  }
  const after = await onRecord(client);
  for (const type of read) {
    const spell = rows => rows.map(row => JSON.stringify(given(row))).sort();
    if (JSON.stringify(spell(after[type])) !== JSON.stringify(spell(tables[type]))) throw new Error(`${type} is not on record as it was given. Another load may be writing it`);
  }
  await client.apply('CloseLoad', claim);
  return { counts, missing: missingIn(tables, stored) };
}

const money = value => `$${Math.round(value).toLocaleString('en-US')}`;
const STATUS = { running: '在跑', paused: '暂停中', late: '心跳迟到', silent: '没有心跳', hostDown: '主机断线', stopped: '已停止' };
const REASON = { unexplained: '没有运行认领的部位', unattended: '没人看管的部位', misplaced: '放错地方的部位', unread: '读不到的账户', idle: '没在跑的运行', late: '心跳迟到', noAccount: '没登记账户的交易所或链', noRun: '开着、但不知道在跑什么的主机', unseen: '不知道是死是活的主机', dangling: '指到没登记的东西', oldTable: '太久没读的表', changed: '和最后一次读到的对不上的表', moving: '一直在变、读不完整的表', noEquity: '不知道权益的账户' };
const VERDICT = { safe: '安全', watch: '要留意', unsafe: '不安全', unknown: '不知道：还没有登记真钱账户' };

/** The report, in words. */
export function print(report) {
  const { total, test, venues, coins, runs, reasons } = report;
  const line = s => `总 ${money(s.gross)}，净 ${money(s.net)}，多 ${money(s.long)}，空 ${money(s.short)}，${s.positions} 个部位`;
  return [
    `${VERDICT[report.verdict]}    ${report.at}`,
    ...reasons.map(r => `  ${REASON[r.kind]}：${r.subjects.map(s => s.title).join('、')}`),
    `总和    ${report.atLeast ? '至少 ' : ''}${line(total)}`, `权益    ${report.equityUsd === null ? '不知道' : `${reasons.some(r => r.kind === 'noEquity') ? '已知的 ' : ''}${money(report.equityUsd)}`}`,
    ...venues.map(v => `  ${v.title}    ${line(v)}`), ...coins.map(c => `  ${c.id}    ${line(c)}`),
    ...(test.positions ? [`测试钱    ${line(test)}，不计入总和`] : []),
    ...runs.map(r => `运行  ${r.title}    ${STATUS[r.status]}，${r.silentSeconds === null ? '从没报过心跳' : `${r.silentSeconds} 秒前`}，${r.positions} 个部位 ${money(r.gross)}`),
  ].join('\n');
}
