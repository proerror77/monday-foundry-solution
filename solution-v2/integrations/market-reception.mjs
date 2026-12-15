// Public spot trades and finalized AMM swaps. These observations do not identify our orders.
import { lstatSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { solana, solanaIdentity } from './market-solana.mjs';
import { assertNoSecrets, buildManifestIndex, collectDomain, sha256Text, verifyManifestIndex } from './domain-collectors.mjs';

const productUrl = 'https://api.exchange.coinbase.com/products/ETH-USD';
const word = hex => hex.slice(2).padStart(64, '0');
const usdc = '0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48';
const weth = '0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2';
const usdt = '0x55d398326f99059ff775485246999027b3197955';
const wbnb = '0xbb4cdb9cbd36b01bd1cbaebf2de08d9173bc095c';
const ethereum = {
  network: 'Ethereum', chain: 1, rpcUrl: 'https://ethereum-rpc.publicnode.com',
  protocol: 'uniswap-v3', title: 'Uniswap V3', symbol: 'WETH/USDC', rulesVersion: 'uniswap-v3:fee:500',
  base: weth, quote: usdc, pool: '0x88e6a0c2ddd26feeb64f039a2c41296fcb3f5640',
  factory: '0x1f98431c8ad98523631ae4a59f267346ea31f984',
  lookup: '0x1698ee82' + word(usdc) + word(weth) + word('0x1f4'), // getPool(USDC, WETH, 500)
  swap: '0xc42079f94a6350d7e6235f29174924f928cc2ac818eb64fed8004e115fbcca67',
  words: 5,
  // V3 reports signed pool deltas, token0 USDC and token1 WETH.
  deltas: ([a, b]) => ({ usdcDeltaAtoms: BigInt.asIntN(256, a).toString(), wethDeltaAtoms: BigInt.asIntN(256, b).toString() }),
};
const bsc = {
  network: 'BNB Smart Chain', chain: 56, rpcUrl: 'https://bsc-rpc.publicnode.com',
  protocol: 'pancakeswap-v2', title: 'PancakeSwap V2', symbol: 'WBNB/USDT', rulesVersion: 'pancakeswap-v2',
  base: wbnb, quote: usdt, pool: '0x16b9a82891338f9ba80e2d6970fdda79d1eb0dae',
  factory: '0xca143ce32fe78f1f7019d7d551a6402fc5350c73',
  lookup: '0xe6a43905' + word(usdt) + word(wbnb), // getPair(USDT, WBNB)
  swap: '0xd78ad95fa46c994b6551d0da85fc275fe613ce37657fb8d5e3d130840159d822',
  words: 4,
  // V2 emits four unsigned amounts. Token0 is Binance-Peg USDT, token1 is WBNB.
  deltas: ([in0, in1, out0, out1]) => {
    if (!(in0 || in1) || !(out0 || out1)) throw new Error('Invalid PancakeSwap V2 swap amounts');
    return { usdtDeltaAtoms: (in0 - out0).toString(), wbnbDeltaAtoms: (in1 - out1).toString() };
  },
};
function evmIdentity({ chain, protocol, factory, pool, base, quote }) {
  const chainId = 'eip155:' + chain;
  return {
    chainId, venueId: 'src:market:' + chainId + ':' + protocol, protocolId: factory, poolId: pool,
    baseAssetId: chainId + '/erc20:' + base, quoteAssetId: chainId + '/erc20:' + quote,
  };
}

const pools = [evmIdentity(ethereum), evmIdentity(bsc), solanaIdentity];

function verifyInstrument(venue, instrument, isDex) {
  const identity = isDex ? pools.find(p => p.venueId === venue.venueId)
    : { venueId: 'src:market:coinbase-exchange', baseAssetId: 'coinbase:ETH', quoteAssetId: 'coinbase:USD' };
  if (!identity || venue.kind !== 'exchange' || venue.exchangeModel !== (isDex ? 'dex' : 'cex')
      || venue.venueId !== identity.venueId || venue.chainId !== identity.chainId || venue.protocolId !== identity.protocolId
      || instrument.poolId !== identity.poolId || instrument.instrumentId !== identity.venueId + ':' + (identity.poolId ?? 'ETH-USD')
      || instrument.baseAssetId !== identity.baseAssetId || instrument.quoteAssetId !== identity.quoteAssetId
      || instrument.marketMechanism !== (isDex ? 'amm' : 'order_book') || instrument.productKind !== 'spot') {
    throw new Error('Market identity mismatch');
  }
}

const hash = value => typeof value === 'string' && /^0x[0-9a-f]{64}$/.test(value);
const decimal = value => typeof value === 'string' && /^\d+(\.\d+)?$/.test(value) && /[1-9]/.test(value);

function quantity(value) {
  if (typeof value !== 'string' || !/^0x(0|[1-9a-f][0-9a-f]*)$/.test(value) || !Number.isSafeInteger(Number(value))) {
    throw new Error('Invalid EVM quantity');
  }
  return Number(value);
}

async function coinbase(read) {
  const product = await read(productUrl);
  if (product.id !== 'ETH-USD' || product.base_currency !== 'ETH' || product.quote_currency !== 'USD'
      || typeof product.trading_disabled !== 'boolean' || typeof product.cancel_only !== 'boolean'
      || !decimal(product.quote_increment) || !decimal(product.base_increment)) {
    throw new Error('Unexpected Coinbase Exchange product');
  }
  const prints = await read(productUrl + '/trades?limit=1');
  const trade = prints?.[0];
  if (!Array.isArray(prints) || !Number.isSafeInteger(trade?.trade_id) || trade.trade_id <= 0
      || !decimal(trade.price) || !decimal(trade.size) || !['buy', 'sell'].includes(trade.side)
      || typeof trade.time !== 'string' || !Number.isFinite(Date.parse(trade.time))) {
    throw new Error('Invalid public Coinbase trade');
  }

  const venueId = 'src:market:coinbase-exchange';
  const instrumentId = venueId + ':' + product.id;
  return {
    source: productUrl, vendor: 'Coinbase Exchange',
    venue: { venueId, title: 'Coinbase Exchange', kind: 'exchange', exchangeModel: 'cex' },
    instrument: {
      instrumentId, title: 'Coinbase Exchange ETH-USD', symbol: product.id, venueRef: venueId,
      productKind: 'spot', marketMechanism: 'order_book', baseAssetId: 'coinbase:ETH', quoteAssetId: 'coinbase:USD',
      rulesVersion: sha256Text({ priceIncrement: product.quote_increment, sizeIncrement: product.base_increment }),
      status: product.trading_disabled || product.cancel_only ? 'halted' : product.status === 'online' ? 'trading' : 'unknown',
    },
    observation: {
      instrumentId, tradeId: String(trade.trade_id), makerSide: trade.side, size: trade.size, price: trade.price,
      executedAt: trade.time, priceIncrement: product.quote_increment, sizeIncrement: product.base_increment,
    },
  };
}

function decodeSwap(log, first, last, { pool, swap, title, words, deltas }) {
  const blockNumber = quantity(log.blockNumber);
  if (log.address !== pool || log.removed !== false || blockNumber < first || blockNumber > last
      || !hash(log.blockHash) || !hash(log.transactionHash) || !Array.isArray(log.topics)
      || log.topics.length !== 3 || !log.topics.every(hash) || log.topics[0] !== swap
      || typeof log.data !== 'string' || log.data.length !== 2 + 64 * words || !/^0x[0-9a-f]+$/.test(log.data)) {
    throw new Error('Unexpected ' + title + ' Swap log');
  }
  const amounts = log.data.slice(2).match(/.{64}/g).map(value => BigInt('0x' + value));
  return {
    blockNumber, blockHash: log.blockHash, transactionHash: log.transactionHash,
    transactionIndex: quantity(log.transactionIndex), logIndex: quantity(log.logIndex),
    ...deltas(amounts),
  };
}

async function evmPool(read, spec) {
  const { rpcUrl, factory, lookup, chain, network, pool, swap, title, symbol, rulesVersion } = spec;
  const rpc = async (method, params) => {
    const reply = await read(rpcUrl, { jsonrpc: '2.0', id: 1, method, params });
    if (reply.jsonrpc !== '2.0' || reply.id !== 1 || reply.error || reply.result == null) throw new Error('RPC failed for ' + method);
    return reply.result;
  };
  if (await rpc('eth_chainId', []) !== '0x' + chain.toString(16)) throw new Error('Expected ' + network + ' mainnet');
  const tip = await rpc('eth_getBlockByNumber', ['finalized', false]);
  const last = quantity(tip.number);
  if (!hash(tip.hash) || last < 31) throw new Error('Invalid finalized block');
  const result = await rpc('eth_call', [{ to: factory, data: lookup }, { blockHash: tip.hash, requireCanonical: true }]);
  if (result !== '0x' + word(pool)) throw new Error('Factory returned an unexpected pool');

  const first = last - 31;
  const logs = await rpc('eth_getLogs', [{
    address: pool, fromBlock: '0x' + first.toString(16), toBlock: tip.number, topics: [swap],
  }]);
  if (!Array.isArray(logs)) throw new Error('Invalid Swap log response');
  const [latest] = logs.map(log => decodeSwap(log, first, last, spec))
    .sort((a, b) => b.blockNumber - a.blockNumber || b.logIndex - a.logIndex);
  if (latest) {
    const block = await rpc('eth_getBlockByNumber', ['0x' + latest.blockNumber.toString(16), false]);
    if (block.hash !== latest.blockHash || quantity(block.number) !== latest.blockNumber
        || block.transactions?.[latest.transactionIndex] !== latest.transactionHash) {
      throw new Error('Swap does not match its canonical block');
    }
    latest.blockTime = new Date(quantity(block.timestamp) * 1000).toISOString();
  }
  const { chainId, venueId, baseAssetId, quoteAssetId } = evmIdentity(spec);
  const instrumentId = venueId + ':' + pool;
  return {
    source: rpcUrl, vendor: 'PublicNode',
    venue: { venueId, title: title + ' ' + network, kind: 'exchange', exchangeModel: 'dex', chainId, protocolId: factory },
    instrument: {
      instrumentId, title: title + ' ' + symbol + (spec === ethereum ? ' 0.05%' : ''), symbol, venueRef: venueId, poolId: pool,
      productKind: 'spot', marketMechanism: 'amm', baseAssetId, quoteAssetId, rulesVersion,
    },
    observation: { instrumentId, firstBlock: first, finalizedBlock: last, finalizedHash: tip.hash, latestSwap: latest ?? null },
  };
}

const readers = {
  coinbase, ethereum: read => evmPool(read, ethereum), bsc: read => evmPool(read, bsc),
  solana,
};
const defaults = ['coinbase', 'ethereum'];

export async function receiveMarket({ fetchImpl = fetch, markets = defaults } = {}) {
  if (!Array.isArray(markets) || !markets.length || new Set(markets).size !== markets.length
      || markets.some(name => typeof name !== 'string' || !Object.hasOwn(readers, name))) {
    throw new Error('Select distinct markets from ' + Object.keys(readers).join(', '));
  }
  const receipts = [];
  async function read(url, request) {
    const response = await fetchImpl(url, {
      redirect: 'error', signal: AbortSignal.timeout(15000),
      ...(request && { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(request) }),
    });
    if (!response.ok) throw new Error('Market source HTTP ' + response.status + ' at ' + url);
    const bytes = Buffer.from(await response.arrayBuffer());
    receipts.push({ url, request, knownAt: new Date().toISOString(), sha256: sha256Text(bytes) });
    return JSON.parse(bytes.toString('utf8'));
  }
  const scope = markets.join(',') === defaults.join(',')
    ? 'market:coinbase-eth-usd:ethereum-uniswap-v3-weth-usdc-500'
    : 'market:' + markets.join(':');
  const trading = {
    scope, complete: false,
    records: { ExecutionVenue: [], Instrument: [] },
  };
  const data = {
    scope, complete: false,
    records: { DataSource: [], Dataset: [], DatasetVersion: [] },
  };
  const evidence = [];
  for (const name of markets) {
    const { venue, instrument, observation, source, vendor } = await readers[name](read);
    trading.records.ExecutionVenue.push(venue);
    trading.records.Instrument.push(instrument);
    const isDex = venue.exchangeModel === 'dex';
    const requests = receipts.splice(0);
    const asOf = requests.at(-1).knownAt;
    const bytes = JSON.stringify({ observation, receipts: requests }, null, 2) + '\n';
    const digest = sha256Text(bytes);
    const file = digest + '.json';
    evidence.push({ file, bytes });
    const dataSourceId = venue.venueId + ':public';
    const datasetId = instrument.instrumentId + ':public';
    data.records.DataSource.push({
      dataSourceId, title: venue.title + ' public market data', dataOwner: 'data-agent',
      vendor, connectionRid: source,
      accessScope: 'public-readonly', updateFrequency: 'on-demand',
    });
    data.records.Dataset.push({
      datasetId, title: instrument.title + ' public event sample', dataSourceRef: dataSourceId,
      assetClass: 'crypto-spot', venue: venue.venueId, granularity: 'event sample', maintainer: 'data-agent',
    });
    const event = isDex ? observation.latestSwap : observation;
    const eventTime = isDex ? event?.blockTime : event.executedAt;
    const eventId = isDex ? (event ? event.transactionHash + ':' + event.logIndex : 'no-swap-in-window') : event.tradeId;
    data.records.DatasetVersion.push({
      snapshotId: 'src:market:snapshot:' + digest, title: instrument.title + ' ' + eventId,
      datasetRef: datasetId, asOf, version: 'sha256:' + digest, hash: digest,
      ...(eventTime && { coverageFrom: eventTime, coverageTo: eventTime }),
      lineage: JSON.stringify({ file, instrumentId: instrument.instrumentId, eventId }),
    });
  }
  for (const [domain, manifest, count] of [['Trading', trading, markets.length * 2], ['Data', data, markets.length * 3]]) {
    const run = collectDomain(domain, manifest);
    if (run.rows.length !== count || run.inputs.some(input => input.status !== 'ok')) throw new Error('Invalid ' + domain + ' metadata');
  }
  assertNoSecrets({ data, trading, evidence }, 'market receipt');
  return { data, trading, evidence };
}

export function writeMarketSnapshot(dir, { data, trading, evidence }) {
  mkdirSync(dir, { mode: 0o700 });
  const write = (name, bytes) => writeFileSync(join(dir, name), bytes, { flag: 'wx', mode: 0o600 });
  for (const { bytes } of evidence) write(sha256Text(bytes) + '.json', bytes);
  const domains = ['Trading', 'Data'];
  write('trading.json', JSON.stringify(trading, null, 2) + '\n');
  write('data.json', JSON.stringify(data, null, 2) + '\n');
  write('manifest-index.json', JSON.stringify(buildManifestIndex(dir, domains), null, 2) + '\n');
  return verifyMarketSnapshot(dir);
}

export function verifyMarketSnapshot(dir) {
  const { entries } = verifyManifestIndex(dir, { domains: ['Trading', 'Data'], requireIndex: true });
  const trading = JSON.parse(readFileSync(entries.Trading.path, 'utf8'));
  const data = JSON.parse(readFileSync(entries.Data.path, 'utf8'));
  const { DatasetVersion, Dataset, DataSource } = data.records;
  const { ExecutionVenue, Instrument } = trading.records;
  const count = DatasetVersion.length;
  if (!count || count > Object.keys(readers).length || trading.scope !== data.scope
      || trading.complete !== false || data.complete !== false
      || entries.Trading.recordCount !== count * 2 || entries.Data.recordCount !== count * 3
      || [DatasetVersion, Dataset, DataSource, ExecutionVenue, Instrument].some(rows => !Array.isArray(rows) || rows.length !== count)
      || new Set(ExecutionVenue.map(v => v.venueId)).size !== count) {
    throw new Error('Expected partial market manifests');
  }
  for (const [i, version] of DatasetVersion.entries()) {
    const { file, instrumentId, eventId } = JSON.parse(version.lineage);
    if (!/^[a-f0-9]{64}$/.test(version.hash) || file !== version.hash + '.json') throw new Error('Invalid evidence filename');
    const path = join(dir, file);
    if (!lstatSync(path).isFile()) throw new Error('Expected regular evidence file');
    const bytes = readFileSync(path);
    if (sha256Text(bytes) !== version.hash) throw new Error('Evidence digest mismatch');
    const { observation, receipts } = JSON.parse(bytes);
    if (observation.instrumentId !== instrumentId || receipts.at(-1).knownAt !== version.asOf
        || version.snapshotId !== 'src:market:snapshot:' + version.hash || version.datasetRef !== instrumentId + ':public') {
      throw new Error('Evidence lineage mismatch');
    }
    const venue = ExecutionVenue[i], instrument = Instrument[i];
    const isDex = Object.hasOwn(observation, 'latestSwap');
    verifyInstrument(venue, instrument, isDex);
    if (instrument.instrumentId !== instrumentId || instrument.venueRef !== venue.venueId
        || Dataset[i].datasetId !== version.datasetRef || Dataset[i].venue !== venue.venueId
        || Dataset[i].dataSourceRef !== DataSource[i].dataSourceId || DataSource[i].dataSourceId !== venue.venueId + ':public') {
      throw new Error('Market identity mismatch');
    }
    const event = isDex ? observation.latestSwap : observation;
    const expectedId = isDex ? (event ? event.transactionHash + ':' + event.logIndex : 'no-swap-in-window') : event.tradeId;
    const eventTime = isDex ? event?.blockTime : event.executedAt;
    if (!expectedId || eventId !== expectedId || (event !== null && !eventTime)
        || version.coverageFrom !== eventTime || version.coverageTo !== eventTime) {
      throw new Error('Evidence event mismatch');
    }
  }
  return entries;
}
