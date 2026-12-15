// Solana mainnet. Only successful Orca Traded events qualify. A router may reference a pool without swapping.
import { createHash } from 'node:crypto';

const source = 'https://solana-rpc.publicnode.com';
const genesis = '5eykt4UsFv8P8NJdTREpY1vzqKqZKvdpKuc147dw2N9d';
const chainId = 'solana:' + genesis.slice(0, 32);
const protocolId = 'whirLbMiicVdio4qvUfM5KAg6Ct8VwpYzGff3uctyCc';
const poolId = 'Czfq3xZZDmsdGdUyrNLtRhGc47cXcZtLG4crryfu44zE';
const wsol = 'So11111111111111111111111111111111111111112';
const usdc = 'EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v';
const venueId = 'src:market:' + chainId + ':orca-whirlpool';
const instrumentId = venueId + ':' + poolId;
const baseAssetId = chainId + '/token:' + wsol;
const quoteAssetId = chainId + '/token:' + usdc;
export const solanaIdentity = Object.freeze({ chainId, protocolId, venueId, poolId, baseAssetId, quoteAssetId });

const discriminator = name => createHash('sha256').update(name).digest().subarray(0, 8);
const whirlpool = discriminator('account:Whirlpool');
const traded = discriminator('event:Traded');
const validIndex = value => Number.isSafeInteger(value) && value >= 0;

function pubkey(bytes) {
  let n = BigInt('0x' + bytes.toString('hex'));
  let key = '';
  while (n) {
    key = '123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz'[Number(n % 58n)] + key;
    n /= 58n;
  }
  let zeros = 0;
  while (bytes[zeros] === 0) zeros++;
  return '1'.repeat(zeros) + key;
}

// Orca programs/whirlpool/src/events.rs. The pool sends output and receives input, in raw mint units.
function decodeTrade(data, logIndex) {
  const b = Buffer.from(data, 'base64');
  if (!b.subarray(0, 8).equals(traded)) return;
  if (b.length !== 121 || b.toString('base64') !== data || b[40] > 1) throw new Error('Invalid Orca Traded event');
  if (pubkey(b.subarray(8, 40)) !== poolId) return;
  const input = b.readBigUInt64LE(73), output = b.readBigUInt64LE(81);
  if (!input || !output || b.readBigUInt64LE(89) || b.readBigUInt64LE(97)) throw new Error('Unexpected Orca transfer amounts');
  return {
    logIndex, wsolDeltaAtoms: String(b[40] ? input : -output), usdcDeltaAtoms: String(b[40] ? -output : input),
    lpFeeAtoms: String(b.readBigUInt64LE(105)), protocolFeeAtoms: String(b.readBigUInt64LE(113)),
  };
}

function tradeInTransaction(tx, candidate) {
  if (tx.slot !== candidate.slot || tx.transaction?.signatures?.[0] !== candidate.signature || tx.meta?.err !== null
      || !validIndex(tx.blockTime) || tx.blockTime !== candidate.blockTime || !Array.isArray(tx.meta.logMessages)) {
    throw new Error('Invalid finalized Solana transaction');
  }
  // A failed inner invocation can be caught by its caller. Propagate events only through successful frames.
  const stack = [];
  let event;
  for (const [i, line] of tx.meta.logMessages.entries()) {
    const invoke = /^Program (\w+) invoke \[(\d+)\]$/.exec(line);
    const exit = /^Program (\w+) (success$|failed:)/.exec(line);
    if (invoke) {
      if (Number(invoke[2]) !== stack.length + 1) throw new Error('Invalid Solana invocation depth');
      stack.push({ id: invoke[1] });
    } else if (exit) {
      const frame = stack.pop();
      if (frame?.id !== exit[1]) throw new Error('Invalid Solana invocation exit');
      if (exit[2] === 'success' && frame.event) {
        if (stack.length) stack.at(-1).event = frame.event;
        else event = frame.event;
      }
    } else if (line.startsWith('Program data: ') && stack.at(-1)?.id === protocolId) {
      const trade = decodeTrade(line.slice(14), i);
      if (trade) stack.at(-1).event = trade;
    }
  }
  if (stack.length || tx.meta.logMessages.includes('Log truncated')) throw new Error('Incomplete Solana log stream');
  return event && {
    ...event, transactionHash: candidate.signature, slot: tx.slot, blockTime: new Date(tx.blockTime * 1000).toISOString(),
  };
}

export async function solana(read) {
  const rpc = async (method, params) => {
    const reply = await read(source, { jsonrpc: '2.0', id: 1, method, params });
    if (reply.jsonrpc !== '2.0' || reply.id !== 1 || reply.error || reply.result == null) throw new Error('Solana RPC failed for ' + method);
    return reply.result;
  };
  if (await rpc('getGenesisHash', []) !== genesis) throw new Error('Expected Solana mainnet');
  const commitment = 'finalized';
  const account = await rpc('getAccountInfo', [poolId, { commitment, encoding: 'base64' }]);
  const finalizedSlot = account.context?.slot;
  const { value } = account;
  if (!validIndex(finalizedSlot) || value?.owner !== protocolId || value.executable !== false || value.data?.[1] !== 'base64') {
    throw new Error('Invalid finalized Orca account');
  }
  // Orca programs/whirlpool/src/state/whirlpool.rs, including the Anchor discriminator.
  const bytes = Buffer.from(value.data[0], 'base64');
  if (bytes.length !== 653 || !bytes.subarray(0, 8).equals(whirlpool)
      || pubkey(bytes.subarray(101, 133)) !== wsol || pubkey(bytes.subarray(181, 213)) !== usdc) {
    throw new Error('Unexpected Whirlpool layout or mints');
  }
  const signatures = await rpc('getSignaturesForAddress', [poolId, { commitment, limit: 48, minContextSlot: finalizedSlot }]);
  if (!Array.isArray(signatures) || signatures.length > 48) throw new Error('Invalid Solana signature list');
  let latestSwap = null, inspected = 0, previous = Infinity;
  for (const s of signatures) {
    if (!validIndex(s.slot) || s.slot > previous || s.confirmationStatus !== commitment
        || typeof s.signature !== 'string' || !/^[1-9A-HJ-NP-Za-km-z]{64,88}$/.test(s.signature) || !Object.hasOwn(s, 'err')) {
      throw new Error('Invalid finalized Solana signature');
    }
    previous = s.slot;
    if (s.err !== null || s.slot > finalizedSlot) continue;
    const tx = await rpc('getTransaction', [s.signature, { commitment, maxSupportedTransactionVersion: 1, encoding: 'json' }]);
    latestSwap = tradeInTransaction(tx, s) ?? null;
    inspected++;
    if (latestSwap || inspected === 16) break;
  }
  return {
    source, vendor: 'PublicNode',
    venue: { venueId, title: 'Orca Whirlpools Solana', kind: 'exchange', exchangeModel: 'dex', chainId, protocolId },
    instrument: {
      instrumentId, title: 'Orca WSOL/USDC', symbol: 'WSOL/USDC', venueRef: venueId, poolId,
      productKind: 'spot', marketMechanism: 'amm', baseAssetId, quoteAssetId,
    },
    observation: { instrumentId, genesis, finalizedSlot, inspected, latestSwap },
  };
}
