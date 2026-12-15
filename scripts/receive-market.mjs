#!/usr/bin/env node
import { resolve } from 'node:path';
import { receiveMarket, verifyMarketSnapshot, writeMarketSnapshot } from '../solution-v2/integrations/market-reception.mjs';

const [flag, dir, ...extra] = process.argv.slice(2);
if (!['--out', '--verify'].includes(flag) || !dir || extra.length) {
  throw new Error('Usage: node scripts/receive-market.mjs --out <new-directory> | --verify <directory>');
}
const entries = flag === '--verify' ? verifyMarketSnapshot(resolve(dir)) : writeMarketSnapshot(resolve(dir), await receiveMarket());
console.log(JSON.stringify(entries, null, 2));
