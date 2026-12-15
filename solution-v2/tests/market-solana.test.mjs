import assert from 'node:assert/strict';
import test from 'node:test';
import { solana, solanaIdentity } from '../integrations/market-solana.mjs';

// Offline parser fixtures. No test record is published or used as market evidence.
const program = 'whirLbMiicVdio4qvUfM5KAg6Ct8VwpYzGff3uctyCc';
const pool = 'Czfq3xZZDmsdGdUyrNLtRhGc47cXcZtLG4crryfu44zE';
const signature = '2'.repeat(88);
const candidate = { signature, confirmationStatus: 'finalized', err: null, slot: 7, blockTime: 1700000000 };
const account = Buffer.alloc(653);
account.write('3f95d10ce1806309', 0, 'hex');
account.write('069b8857feab8184fb687f634618c035dac439dc1aeb3b5598a0f00000000001', 101, 'hex');
account.write('c6fa7af3bedbad3a3d65f36aabc97431b1bbe4c2d2f6e0e47ca60203452f5d61', 181, 'hex');
const event = Buffer.alloc(121);
event.write('e1ca49af932ba096b23690d7d0758d1d5d8b8950cec7a9b4d7c79ae8ffb5c6ba0dbd62a19837935b', 0, 'hex');
event.writeBigUInt64LE(12345678901234567890n, 73);
event.writeBigUInt64LE(9999n, 81);
const invoke = 'Program ' + program + ' invoke [2]';
const success = 'Program ' + program + ' success';
const data = 'Program data: ' + event.toString('base64');
const logs = ['Program router invoke [1]', invoke, data, success, 'Program router success'];

function sample({ owner = program, genesis, bytes = account, signatures = [candidate], lines = logs, tx = {} } = {}) {
  return solana(async (url, { id, method, params }) => {
    assert.equal(url, 'https://solana-rpc.publicnode.com');
    if (method !== 'getGenesisHash') assert.equal(params[1].commitment, 'finalized');
    if (method === 'getAccountInfo' || method === 'getSignaturesForAddress') assert.equal(params[0], pool);
    if (method === 'getTransaction') assert.equal(params[0], signature);
    const replies = {
      getGenesisHash: genesis ?? '5eykt4UsFv8P8NJdTREpY1vzqKqZKvdpKuc147dw2N9d',
      getAccountInfo: { context: { slot: 8 }, value: { owner, executable: false, data: [bytes.toString('base64'), 'base64'] } },
      getSignaturesForAddress: signatures,
      getTransaction: {
        transaction: { signatures: [signature] }, slot: 7, blockTime: candidate.blockTime,
        meta: { err: null, logMessages: lines }, ...tx,
      },
    };
    return { jsonrpc: '2.0', id, result: replies[method] };
  });
}

test('Orca uses a finalized, successful CPI event and preserves signed raw mint amounts', async () => {
  const { observation, instrument, venue } = await sample();
  assert.equal(venue.chainId, 'solana:5eykt4UsFv8P8NJdTREpY1vzqKqZKvdp');
  assert.equal(instrument.poolId, pool);
  assert.equal(instrument.venueRef, solanaIdentity.venueId);
  assert.deepEqual(observation.latestSwap, {
    transactionHash: signature, slot: 7, logIndex: 2, blockTime: '2023-11-14T22:13:20.000Z',
    wsolDeltaAtoms: '-9999', usdcDeltaAtoms: '12345678901234567890', lpFeeAtoms: '0', protocolFeeAtoms: '0',
  });
  const opposite = Buffer.from(event);
  opposite[40] = 1;
  const reverse = await sample({ lines: logs.map(x => x === data ? 'Program data: ' + opposite.toString('base64') : x) });
  assert.equal(reverse.observation.latestSwap.wsolDeltaAtoms, '12345678901234567890');
  assert.equal(reverse.observation.latestSwap.usdcDeltaAtoms, '-9999');
});

test('skip non-swaps, other programs, unrelated pools, failed frames and transactions newer than the anchor', async () => {
  const other = Buffer.from(event);
  other[8] ^= 1;
  for (const lines of [[], ['Program router invoke [1]', data, 'Program router success'],
    logs.map(line => line === success ? 'Program ' + program + ' failed: custom program error' : line),
    logs.map(line => line === data ? 'Program data: ' + other.toString('base64') : line)]) {
    assert.equal((await sample({ lines })).observation.latestSwap, null);
  }
  const { observation } = await sample({ signatures: [{ ...candidate, slot: 9 }, { ...candidate, err: {} }] });
  assert.equal(observation.inspected, 0);
  assert.equal(observation.latestSwap, null);
});

test('reject wrong network, owner, mint, signature, slot, execution, finality and truncated logs', async () => {
  const wrongMint = Buffer.from(account);
  wrongMint[181] ^= 1;
  await assert.rejects(sample({ genesis: 'other' }), /mainnet/);
  await assert.rejects(sample({ owner: 'other' }), /Orca account/);
  await assert.rejects(sample({ bytes: wrongMint }), /mints/);
  await assert.rejects(sample({ signatures: [{ ...candidate, confirmationStatus: 'confirmed' }] }), /signature/);
  for (const tx of [{ transaction: { signatures: ['other'] } }, { slot: 6 }, { meta: { err: {}, logMessages: logs } }]) {
    await assert.rejects(sample({ tx }), /transaction/);
  }
  await assert.rejects(sample({ lines: logs.slice(0, -1) }), /Incomplete/);
});
