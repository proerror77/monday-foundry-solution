#!/usr/bin/env node
import { observeOpportunities } from '../solution-v2/integrations/market-opportunities.mjs';

if (process.argv.length !== 3 || process.argv[2] !== '--once') {
  throw new Error('Usage: node scripts/observe-opportunities.mjs --once');
}
const result = await observeOpportunities();
console.log(JSON.stringify(result));
if (!result.networks.some(n => n.status === 'observed')) process.exitCode = 1;
