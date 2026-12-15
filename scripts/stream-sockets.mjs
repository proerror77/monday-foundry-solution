#!/usr/bin/env node
import { resolve } from 'node:path';
import { parseArgs } from 'node:util';
import { streamSockets } from '../solution-v2/integrations/market-sockets.mjs';

const { values } = parseArgs({ options: { out: { type: 'string' } } });
if (!values.out) throw new Error('Usage: node scripts/stream-sockets.mjs --out <dedicated cache directory>');
const stop = new AbortController();
for (const signal of ['SIGINT', 'SIGTERM']) process.on(signal, () => stop.abort());
await streamSockets({ out: resolve(values.out), signal: stop.signal });
