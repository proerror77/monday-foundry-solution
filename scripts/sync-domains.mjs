#!/usr/bin/env node
// Workstation read-only Business Domain sync CLI (Research, Data, Strategy, Portfolio, Risk, Trading, Infrastructure)
// -> Postgres `inventory` (`sources.*`) -> Foundry `postgres_readonly` Data Connections & Pipelines -> RelateDomainRecords.
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { environment } from './environment.mjs';
import { collectAndSyncDomains } from '../solution-v2/integrations/domain-sync.mjs';
import {
  applyTargetOption, connectionOptionsFromInventoryUrl, createTargetDefaults,
  resolveFoundryClient, resolveInventoryWriter, UNIFIED_TARGET_USAGE,
} from '../solution-v2/integrations/foundry-target.mjs';
import { DOMAIN_SOURCE_DOMAINS } from '../solution-v2/resources/domains.mjs';

const usage = `npm run sync:domains -- [options]

  --domain <name|all>          Business Domain to sync (Research|Data|Strategy|Portfolio|Risk|Trading|Infrastructure|all; repeatable)
  --fixture <file.json>        deterministic read-only Domain manifest fixture
  --manifest-dir <dir>         directory containing read-only <domain>.json manifests (auto-verifies manifest-index.json if present)
  --require-index              fail closed if <manifest-dir>/manifest-index.json (monday-foundry-seam/v1) is missing or omits a selected domain
  --at <iso-timestamp>         observation timestamp (default: now)
  --dry-run                    collect, redact and validate only; write nothing to Postgres or Foundry
  --inventory-only             write runs to Postgres inventory (sources.*) only; skip Foundry sync
  --sync-only                  sync existing Postgres inventory (sources.*) into Foundry and relate records
${UNIFIED_TARGET_USAGE}
  --env-project <name>         Compose project name (default: MONDAY_PROJECT or monday-foundry-v2)
  --port <number>              Foundry loopback port (default: MONDAY_PORT or 3312)`;

export function parseDomainArgs(argv, env = process.env) {
  const options = {
    ...createTargetDefaults(env),
    domains: [],
    fixturePath: undefined,
    manifestDir: undefined,
    requireIndex: false,
    at: undefined,
    dryRun: false,
    inventoryOnly: false,
    syncOnly: false,
    help: false,
  };
  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    const next = () => {
      if (i + 1 >= argv.length) throw new Error(`Missing value for ${arg}`);
      return argv[++i];
    };
    if (applyTargetOption(arg, next, options)) continue;
    switch (arg) {
      case '-h': case '--help': options.help = true; break;
      case '--domain': {
        const value = next();
        if (value === 'all') options.domains.push(...DOMAIN_SOURCE_DOMAINS);
        else options.domains.push(value);
        break;
      }
      case '--fixture': options.fixturePath = next(); break;
      case '--manifest-dir': options.manifestDir = next(); break;
      case '--require-index': options.requireIndex = true; break;
      case '--at': options.at = next(); break;
      case '--dry-run': options.dryRun = true; break;
      case '--inventory-only': options.inventoryOnly = true; break;
      case '--sync-only': options.syncOnly = true; break;
      case '--env-project': options.project = next(); break;
      case '--port': options.port = Number(next()); break;
      default: throw new Error(`Unknown option: ${arg}`);
    }
  }
  return options;
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  try {
    const opts = parseDomainArgs(process.argv.slice(2));
    if (opts.help) {
      console.log(usage);
      process.exit(0);
    }
    const fixture = opts.fixturePath ? JSON.parse(readFileSync(opts.fixturePath, 'utf8')) : undefined;
    let domains = [...new Set(opts.domains)];
    if (!domains.length) {
      if (fixture) {
        domains = DOMAIN_SOURCE_DOMAINS.filter(d => Boolean(fixture.domains?.[d] ?? fixture[d] ?? fixture[d.toLowerCase()]));
      } else {
        domains = [...DOMAIN_SOURCE_DOMAINS];
      }
    }
    const useLocalCompose = !opts.foundryUrl && !opts.inventoryUrl;
    const env = opts.dryRun || !useLocalCompose ? undefined : environment(opts.project, opts.port);
    const execSql = opts.dryRun ? undefined : resolveInventoryWriter({ ...opts, env });
    const operatorClient = opts.dryRun || opts.inventoryOnly
      ? undefined
      : (opts.foundryUrl ? await resolveFoundryClient(opts, 'operator') : undefined);
    const connectionOptions = connectionOptionsFromInventoryUrl(opts.inventoryUrl, { secretRef: opts.inventorySecretRef });

    const result = await collectAndSyncDomains({
      env,
      domains,
      fixture,
      manifestDir: opts.manifestDir,
      requireIndex: opts.requireIndex,
      at: opts.at ?? fixture?.at ?? new Date().toISOString(),
      dryRun: opts.dryRun,
      inventoryOnly: opts.inventoryOnly,
      syncOnly: opts.syncOnly,
      execSql,
      operatorClient,
      connectionOptions,
    });
    console.log(JSON.stringify(result, null, 2));
  } catch (error) {
    console.error(error instanceof Error ? error.message : String(error));
    process.exitCode = 1;
  }
}
