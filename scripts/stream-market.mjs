#!/usr/bin/env node
import { resolve } from 'node:path';
import { parseArgs } from 'node:util';
import { streamMarket } from '../solution-v2/integrations/market-stream.mjs';

const { values } = parseArgs({
  options: {
    out: { type: 'string' }, once: { type: 'boolean' }, rolling: { type: 'boolean' }, markets: { type: 'string' },
    'interval-ms': { type: 'string' }, 'max-bytes': { type: 'string' },
  },
});
if (!values.out) throw new Error('Specify --out <dedicated directory> [--once] [--rolling] [--markets coinbase,ethereum] [--interval-ms 15000] [--max-bytes 8589934592]');
const stop = new AbortController();
for (const signal of ['SIGTERM', 'SIGINT']) process.on(signal, () => stop.abort());
const status = await streamMarket({
  out: resolve(values.out), markets: values.markets?.split(','), once: values.once, rolling: values.rolling, signal: stop.signal,
  intervalMs: Number(values['interval-ms'] ?? 15000), maxBytes: Number(values['max-bytes'] ?? 8589934592),
});
console.log(JSON.stringify(status));
if (values.once && Object.values(status.markets).some(row => row.state === 'error' || row.state === 'starting')) process.exitCode = 1;
