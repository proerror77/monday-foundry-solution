#!/usr/bin/env node
import { parseArgs } from 'node:util';
import { marketFacts } from '../solution-v2/integrations/market-facts.mjs';

try {
  const { values } = parseArgs({ options: {
    'dry-run': { type: 'boolean' }, candidates: { type: 'string' }, snapshot: { type: 'string' }, paper: { type: 'string' },
  } });
  if (!values['dry-run'] || !(values.candidates || values.snapshot || values.paper)) {
    throw new Error('Specify --dry-run and at least one of --candidates <jsonl>, --snapshot <dir>, --paper <dir>');
  }
  const manifest = marketFacts(values);
  const counts = Object.fromEntries(Object.entries(manifest.records).map(([k, rows]) => [k, rows.length]));
  console.log(JSON.stringify({ mode: 'dry-run', counts, records: Object.values(counts).reduce((a, b) => a + b, 0), manifest }));
} catch (error) {
  // A malformed input may contain private text or command arguments.
  console.error(error.message.startsWith('Invalid market facts:') || error.message.startsWith('Specify --dry-run')
    ? error.message : 'Market evidence or arguments failed validation');
  process.exitCode = 1;
}
