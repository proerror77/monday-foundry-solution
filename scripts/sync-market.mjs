#!/usr/bin/env node
import { resolve } from 'node:path';
import { createTargetDefaults, resolveFoundryClient, resolveInventoryWriter } from '../solution-v2/integrations/foundry-target.mjs';
import { syncMarket } from '../solution-v2/integrations/market-actions.mjs';
import { redactText } from '../solution-v2/integrations/redact.mjs';

try {
  const [flag, dir, mode, ...rest] = process.argv.slice(2);
  if (flag !== '--manifest-dir' || !dir || ![undefined, '--apply', '--dry-run'].includes(mode) || rest.length) {
    throw new Error('Usage: node scripts/sync-market.mjs --manifest-dir <snapshot> [--dry-run|--apply]');
  }
  const apply = mode === '--apply';
  const opts = createTargetDefaults();
  if (apply && (!opts.foundryUrl || !opts.inventoryUrl || opts.org !== 'monday' || opts.ontology !== 'MondayV2')) {
    throw new Error('Set FOUNDRY_URL and FOUNDRY_INVENTORY_DATABASE_URL for monday/MondayV2');
  }
  const result = await syncMarket({
    dir: resolve(dir), apply,
    client: apply ? await resolveFoundryClient(opts) : undefined,
    execSql: apply ? resolveInventoryWriter(opts) : undefined,
  });
  console.log(JSON.stringify(result, null, 2));
} catch (error) {
  console.error(redactText(error.message));
  process.exitCode = 1;
}
