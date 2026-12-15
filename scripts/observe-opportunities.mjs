#!/usr/bin/env node
import { resolve } from 'node:path';
import { parseArgs } from 'node:util';
import { observeOpportunities } from '../solution-v2/integrations/market-opportunities.mjs';

if (process.argv.length === 3 && process.argv[2] === '--once') {
  const result = await observeOpportunities();
  console.log(JSON.stringify(result));
  if (!result.networks.some(n => n.status === 'observed')) process.exitCode = 1;
} else {
  const { values } = parseArgs({ options: { out: { type: 'string' }, 'interval-ms': { type: 'string' } } });
  if (!values.out) throw new Error('Usage: node scripts/observe-opportunities.mjs --once | --out <dir> [--interval-ms 30000]');
  const { monitorOpportunities } = await import('../solution-v2/integrations/opportunity-monitor.mjs');
  const stop = new AbortController();
  for (const signal of ['SIGTERM', 'SIGINT']) process.on(signal, () => stop.abort());
  await monitorOpportunities({
    out: resolve(values.out), intervalMs: Number(values['interval-ms'] ?? 30000), signal: stop.signal,
  });
}
