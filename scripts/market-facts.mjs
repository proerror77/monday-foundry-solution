#!/usr/bin/env node
import { parseArgs } from 'node:util';
import { marketFacts } from '../solution-v2/integrations/market-facts.mjs';
import { scanFacts } from '../solution-v2/integrations/scan-coverage.mjs';

try {
  const { values, tokens } = parseArgs({ tokens: true, options: {
    scans: { type: 'string' }, routes: { type: 'string' },
    'dry-run': { type: 'boolean' }, candidates: { type: 'string' }, snapshot: { type: 'string' }, paper: { type: 'string' },
  } });
  const options = tokens.filter(t => t.kind === 'option');
  if (new Set(options.map(t => t.name)).size !== options.length || options.some(t => t.value === '')) {
    throw new Error('Invalid market facts: duplicate or empty option');
  }
  if (!values['dry-run'] || !(values.scans || values.routes || values.candidates || values.snapshot || values.paper)) {
    throw new Error('Specify --dry-run and at least one of --scans <jsonl>, --routes <jsonl>, --candidates <jsonl>, --snapshot <dir>, --paper <dir>');
  }
  const { manifest, coverage } = values.scans ? scanFacts(values) : { manifest: marketFacts(values) };
  const counts = Object.fromEntries(Object.entries(manifest?.records ?? {}).map(([k, rows]) => [k, rows.length]));
  console.log(JSON.stringify({ mode: 'dry-run', counts, records: Object.values(counts).reduce((a, b) => a + b, 0), coverage, manifest }));
} catch (error) {
  // A malformed input may contain private text or command arguments.
  console.error(error.message.startsWith('Invalid market facts:') || error.message.startsWith('Specify --dry-run')
    ? error.message : 'Market evidence or arguments failed validation');
  process.exitCode = 1;
}
