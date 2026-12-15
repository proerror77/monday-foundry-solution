#!/usr/bin/env node
import { resolve } from 'node:path';
import { parseArgs } from 'node:util';
import { monitorPaperMarket, verifyPaperMarket } from '../solution-v2/integrations/paper-market.mjs';

const { values: { out, verify, once } } = parseArgs({
  options: { out: { type: 'string' }, verify: { type: 'string' }, once: { type: 'boolean' } },
});
if (Boolean(out) === Boolean(verify) || (verify && once)) {
  throw new Error('Usage: node scripts/paper-market.mjs --out <directory> [--once] | --verify <directory>');
}
process.umask(0o077);
if (verify) console.log(JSON.stringify(verifyPaperMarket(resolve(verify))));
else {
  const stop = new AbortController();
  for (const signal of ['SIGTERM', 'SIGINT']) process.on(signal, () => stop.abort());
  const status = await monitorPaperMarket(resolve(out), { once, signal: stop.signal });
  if (once && status) console.log(JSON.stringify(status));
}
