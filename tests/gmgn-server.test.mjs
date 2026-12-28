import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import test from 'node:test';
import { fileURLToPath } from 'node:url';
import { Client, InMemoryTransport } from '@modelcontextprotocol/client';
import { StdioClientTransport } from '@modelcontextprotocol/client/stdio';
import { createResearchServer } from '../research-pipeline/gmgn/server.mjs';

const wallet = '0x' + 'ab'.repeat(20);
const names = ['gmgn_discover_wallets', 'gmgn_wallet_profits', 'gmgn_analyze_wallet'];
const client = () => new Client({ name: 'research-test', version: '1.0.0' });

async function connect(t, provider) {
  const [local, remote] = InMemoryTransport.createLinkedPair();
  const host = createResearchServer(provider);
  const agent = client();
  t.after(async () => { await agent.close(); await host.close(); });
  await host.connect(remote);
  await agent.connect(local);
  return (name, args, options) => agent.callTool({ name, arguments: args }, options);
}

function evidence(reply) {
  assert.ok(!reply.isError);
  const data = JSON.parse(reply.content[0].text);
  assert.equal(data.researchOnly, true);
  assert.equal(data.executable, false);
  assert.equal(new Date(data.observedAt).toISOString(), data.observedAt);
  assert.equal(data.evidenceSha256, createHash('sha256').update(JSON.stringify(data.result)).digest('hex'));
  return data.result;
}

test('stdio advertises only the three bounded, read-only GMGN tools', async t => {
  const agent = client();
  t.after(() => agent.close());
  await agent.connect(new StdioClientTransport({
    command: process.execPath,
    args: [fileURLToPath(new URL('../research-pipeline/gmgn/server.mjs', import.meta.url))],
  }));
  const { tools } = await agent.listTools();
  assert.deepEqual(tools.map(tool => tool.name).sort(), [...names].sort());
  for (const tool of tools) {
    assert.equal(tool.annotations.readOnlyHint, true);
    assert.equal(tool.annotations.destructiveHint, false);
    assert.equal(tool.inputSchema.additionalProperties, false);
  }
  await assert.rejects(agent.callTool({ name: 'gmgn_swap', arguments: {} }), /not found/i);
});

test('MCP rejects unknown fields, invalid addresses, chains and budgets before provider calls', async t => {
  let calls = 0;
  const call = await connect(t, async () => { calls++; });
  for (const [tool, args] of [
    [0, { chain: 'eth', source: 'kol' }],
    [0, { chain: 'sol', source: 'swap' }],
    [0, { chain: 'sol', source: 'smartmoney', limit: 101 }],
    [0, { chain: 'sol', source: 'kol', command: 'arbitrary-command' }],
    [1, { chain: 'bsc', wallets: [], period: '7d' }],
    [1, { chain: 'bsc', wallets: Array(11).fill(wallet), period: '7d' }],
    [1, { chain: 'bsc', wallets: [wallet], period: '1d' }],
    [1, { chain: 'sol', wallets: [wallet], period: 'all' }],
    [2, { chain: 'bsc', wallet, maxPairs: 6 }],
    [2, { chain: 'sol', wallet: '1'.repeat(44) }],
    [2, { chain: 'bsc', wallet, path: 'arbitrary-path' }],
  ]) {
    const reply = await call(names[tool], args);
    assert.equal(reply.isError, true);
    assert.doesNotMatch(JSON.stringify(reply), /arbitrary-/);
  }
  assert.equal(calls, 0);
});

test('agent discovers a wallet, reads profits and receives reproducible analysis evidence', async t => {
  const requests = [];
  const call = await connect(t, async (op, input) => {
    requests.push([op, input]);
    if (op === 'discover') return { events: 1, wallets: [{ wallet, events: 1, lastAt: 1700000000 }] };
    if (op === 'profits') return { rows: [{ wallet, realizedUsd: 50 }] };
    if (op === 'activity') return { rows: [
      { token: wallet, tx: 'A', side: 'buy', flag: 1, ts: 1700000000, amount: '12', usd: 10 },
      { token: wallet, tx: 'B', side: 'sell', flag: 1, ts: 1700000060, amount: '12', usd: 11 },
    ] };
    if (op === 'bars') return { rows: [1700000040, 1700000100].map(ts => ({ ts, open: 1, volume: 2 })) };
    assert.fail('Unexpected operation');
  });
  const discovered = evidence(await call(names[0], { chain: 'bsc', source: 'kol' }));
  assert.equal(requests[0][1].limit, 100);
  const address = discovered.wallets[0].wallet;
  const profits = evidence(await call(names[1], { chain: 'bsc', wallets: [address.toUpperCase()], period: '30d' }));
  assert.deepEqual(requests[1][1].wallets, [wallet]);
  assert.equal(profits.period, '30d');
  assert.equal(profits.rows[0].realizedUsd, 50);
  const analysis = evidence(await call(names[2], { chain: 'bsc', wallet: address, maxPairs: 1 }));
  assert.equal(analysis.coverage.observed, 1);
  assert.equal(analysis.summary.meanProxyReturn, 0);
  assert.ok(analysis.summary.meanStressedReturn < 0);
  assert.equal(analysis.summary.meanStressedWithoutBest, null);
});

test('MCP cancellation reaches the active provider and stops subsequent analysis requests', async t => {
  const controller = new AbortController();
  const requests = [];
  let activeSignal;
  const call = await connect(t, async (op, input, signal) => {
    requests.push([op, input.period]);
    if (requests.length === 1) {
      activeSignal = signal;
      controller.abort();
      // Allow cancellation to arrive before a provider that ignores it returns.
      await new Promise(resolve => setImmediate(resolve));
    }
    return { rows: op === 'profits' ? [{ wallet }] : [] };
  });
  await assert.rejects(call(names[2], { chain: 'bsc', wallet }, { signal: controller.signal }), /AbortError/);
  await new Promise(resolve => setImmediate(resolve));
  assert.deepEqual(requests, [['profits', '7d']]);
  assert.equal(activeSignal.aborted, true);
});

test('provider failures expose only approved codes and bounded rate-limit hints', async t => {
  const errors = [
    { code: 'GMGN_RATE_LIMITED', retryAfterSeconds: 12 },
    { code: 'GMGN_RATE_LIMITED', retryAfterSeconds: 'sensitive' },
    { code: 'sensitive' },
    { code: 'GMGN_INVALID_RESPONSE' },
  ];
  const call = await connect(t, async () => { throw Object.assign(new Error('sensitive'), errors.shift()); });
  for (const expected of [
    { code: 'GMGN_RATE_LIMITED', retryAfterSeconds: 12 },
    { code: 'GMGN_RATE_LIMITED' }, { code: 'GMGN_UNAVAILABLE' }, { code: 'GMGN_INVALID_RESPONSE' },
  ]) {
    const reply = await call(names[0], { chain: 'sol', source: 'kol' });
    assert.equal(reply.isError, true);
    assert.doesNotMatch(JSON.stringify(reply), /sensitive/);
    assert.deepEqual(JSON.parse(reply.content[0].text).error, expected);
  }
});
