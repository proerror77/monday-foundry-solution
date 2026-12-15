#!/usr/bin/env node
import { resolve } from 'node:path';
import { parseArgs } from 'node:util';
import { marketNames, receiveMarket, verifyMarketSnapshot, writeMarketSnapshot } from '../solution-v2/integrations/market-reception.mjs';

const { values: { out, verify, markets } } = parseArgs({
  options: { out: { type: 'string' }, verify: { type: 'string' }, markets: { type: 'string' } },
});
if ((!out && !verify) || (out !== undefined && verify !== undefined) || (verify && markets !== undefined)) {
  throw new Error('Usage: node scripts/receive-market.mjs --out <new-dir> [--markets ' + marketNames.join(',') + '] | --verify <dir>');
}
const entries = verify ? verifyMarketSnapshot(resolve(verify))
  : writeMarketSnapshot(resolve(out), await receiveMarket({ markets: markets?.split(',') }));
console.log(JSON.stringify(entries, null, 2));
