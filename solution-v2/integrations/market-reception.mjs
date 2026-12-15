// One public spot product and one Ethereum pool. These observations do not identify our orders.
import { lstatSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';
import { assertNoSecrets, buildManifestIndex, collectDomain, sha256Text, verifyManifestIndex } from './domain-collectors.mjs';

const productUrl = 'https://api.exchange.coinbase.com/products/ETH-USD';
const rpcUrl = 'https://ethereum-rpc.publicnode.com';
const factory = '0x1f98431c8ad98523631ae4a59f267346ea31f984';
const usdc = '0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48';
const weth = '0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2';
const pool = '0x88e6a0c2ddd26feeb64f039a2c41296fcb3f5640';
const swap = '0xc42079f94a6350d7e6235f29174924f928cc2ac818eb64fed8004e115fbcca67';
const word = hex => hex.slice(2).padStart(64, '0');
// Uniswap V3 factory.getPool(USDC, WETH, 500)
const getPool = '0x1698ee82' + word(usdc) + word(weth) + word('0x1f4');
const hash = value => typeof value === 'string' && /^0x[0-9a-f]{64}$/.test(value);
const decimal = value => typeof value === 'string' && /^\d+(\.\d+)?$/.test(value) && /[1-9]/.test(value);

function quantity(value) {
  if (typeof value !== 'string' || !/^0x(0|[1-9a-f][0-9a-f]*)$/.test(value) || !Number.isSafeInteger(Number(value))) {
    throw new Error('Invalid Ethereum quantity');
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

function decodeSwap(log, first, last) {
  const blockNumber = quantity(log.blockNumber);
  if (log.address !== pool || log.removed !== false || blockNumber < first || blockNumber > last
      || !hash(log.blockHash) || !hash(log.transactionHash) || !Array.isArray(log.topics)
      || log.topics.length !== 3 || !log.topics.every(hash) || log.topics[0] !== swap
      || typeof log.data !== 'string' || !/^0x[0-9a-f]{320}$/.test(log.data)) {
    throw new Error('Unexpected Uniswap V3 Swap log');
  }
  // Signed pool balance deltas, token0 USDC, token1 WETH. Do not round through Number.
  const delta = start => BigInt.asIntN(256, BigInt('0x' + log.data.slice(start, start + 64))).toString();
  return {
    blockNumber, blockHash: log.blockHash, transactionHash: log.transactionHash,
    transactionIndex: quantity(log.transactionIndex), logIndex: quantity(log.logIndex),
    usdcDeltaAtoms: delta(2), wethDeltaAtoms: delta(66),
  };
}

async function uniswap(read) {
  const rpc = async (method, params) => {
    const reply = await read(rpcUrl, { jsonrpc: '2.0', id: 1, method, params });
    if (reply.jsonrpc !== '2.0' || reply.id !== 1 || reply.error || reply.result == null) throw new Error('RPC failed for ' + method);
    return reply.result;
  };
  if (await rpc('eth_chainId', []) !== '0x1') throw new Error('Expected Ethereum mainnet');
  const tip = await rpc('eth_getBlockByNumber', ['finalized', false]);
  const last = quantity(tip.number);
  if (!hash(tip.hash) || last < 31) throw new Error('Invalid finalized block');
  const result = await rpc('eth_call', [{ to: factory, data: getPool }, { blockHash: tip.hash, requireCanonical: true }]);
  if (result !== '0x' + word(pool)) throw new Error('Factory returned an unexpected pool');

  const first = last - 31;
  const logs = await rpc('eth_getLogs', [{
    address: pool, fromBlock: '0x' + first.toString(16), toBlock: tip.number, topics: [swap],
  }]);
  if (!Array.isArray(logs)) throw new Error('Invalid Swap log response');
  const [latest] = logs.map(log => decodeSwap(log, first, last))
    .sort((a, b) => b.blockNumber - a.blockNumber || b.logIndex - a.logIndex);
  if (latest) {
    const block = await rpc('eth_getBlockByNumber', ['0x' + latest.blockNumber.toString(16), false]);
    if (block.hash !== latest.blockHash || quantity(block.number) !== latest.blockNumber
        || block.transactions?.[latest.transactionIndex] !== latest.transactionHash) {
      throw new Error('Swap does not match its canonical block');
    }
    latest.blockTime = new Date(quantity(block.timestamp) * 1000).toISOString();
  }
  const chainId = 'eip155:1';
  const venueId = 'src:market:' + chainId + ':uniswap-v3';
  const instrumentId = venueId + ':' + pool;
  return {
    venue: { venueId, title: 'Uniswap V3 Ethereum', kind: 'exchange', exchangeModel: 'dex', chainId, protocolId: factory },
    instrument: {
      instrumentId, title: 'Uniswap V3 WETH/USDC 0.05%', symbol: 'WETH/USDC', venueRef: venueId, poolId: pool,
      productKind: 'spot', marketMechanism: 'amm', baseAssetId: chainId + '/erc20:' + weth, quoteAssetId: chainId + '/erc20:' + usdc,
      rulesVersion: 'uniswap-v3:fee:500',
    },
    observation: { instrumentId, firstBlock: first, finalizedBlock: last, finalizedHash: tip.hash, latestSwap: latest ?? null },
  };
}

export async function receiveMarket({ fetchImpl = fetch } = {}) {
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
  const cex = await coinbase(read);
  const dex = await uniswap(read);
  const scope = 'market:coinbase-eth-usd:ethereum-uniswap-v3-weth-usdc-500';
  const trading = {
    scope, complete: false,
    records: { ExecutionVenue: [cex.venue, dex.venue], Instrument: [cex.instrument, dex.instrument] },
  };
  const data = {
    scope, complete: false,
    records: { DataSource: [], Dataset: [], DatasetVersion: [] },
  };
  const evidence = [];
  for (const market of [cex, dex]) {
    const { venue, instrument, observation } = market;
    const isDex = market === dex;
    const source = isDex ? rpcUrl : productUrl;
    const requests = receipts.filter(r => r.url.startsWith(source));
    const asOf = requests.at(-1).knownAt;
    const bytes = JSON.stringify({ observation, receipts: requests }, null, 2) + '\n';
    const digest = sha256Text(bytes);
    const file = digest + '.json';
    evidence.push({ file, bytes });
    const dataSourceId = venue.venueId + ':public';
    const datasetId = instrument.instrumentId + ':public';
    data.records.DataSource.push({
      dataSourceId, title: venue.title + ' public market data', dataOwner: 'data-agent',
      vendor: isDex ? 'PublicNode' : 'Coinbase Exchange', connectionRid: source,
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
  for (const [domain, manifest, count] of [['Trading', trading, 4], ['Data', data, 6]]) {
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
  if (entries.Trading.complete || entries.Data.complete || entries.Trading.recordCount !== 4 || entries.Data.recordCount !== 6) {
    throw new Error('Expected partial market manifests');
  }
  const { DatasetVersion } = JSON.parse(readFileSync(entries.Data.path, 'utf8')).records;
  if (DatasetVersion.length !== 2) throw new Error('Expected two market samples');
  for (const version of DatasetVersion) {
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
    const isDex = Object.hasOwn(observation, 'latestSwap');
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
