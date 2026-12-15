#!/usr/bin/env node
import { resolve } from 'node:path';
import { connectionOptionsFromInventoryUrl, createTargetDefaults, resolveFoundryClient, resolveInventoryWriter } from '../solution-v2/integrations/foundry-target.mjs';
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
  if (apply) {
    const url = new URL(opts.inventoryUrl);
    if (!url.hostname || !url.pathname.slice(1) || ['host', 'port', 'database'].some(key => url.searchParams.has(key))) {
      throw new Error('Specify a single inventory host and database in the PostgreSQL URL');
    }
  }
  const result = await syncMarket({
    dir: resolve(dir), apply, readerProfile: process.env.MONDAY_READER_PROFILE,
    client: apply ? await resolveFoundryClient(opts) : undefined,
    inventoryTarget: apply ? connectionOptionsFromInventoryUrl(opts.inventoryUrl) : undefined,
    execSql: apply ? resolveInventoryWriter(opts) : undefined,
  });
  console.log(JSON.stringify(result, null, 2));
} catch (error) {
  console.error(redactText(error.message));
  process.exitCode = 1;
}
