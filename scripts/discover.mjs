#!/usr/bin/env node
// Workstation read-only resource discovery (GCP + Colab) -> Postgres `inventory` -> Foundry Data Connections & Pipelines.
import { readFileSync } from 'node:fs';
import { environment } from './environment.mjs';
import { discoverAndSync } from '../solution-v2/integrations/discover.mjs';

const usage = `npm run discover -- [options]

  --provider <gcp|colab|all>   provider to discover (repeatable; default: gcp and colab when configured)
  --project <gcp-project-id>   GCP project to inspect (repeatable; or MONDAY_GCP_PROJECTS=a,b)
  --region <gcp-region>        GCP region to inspect (repeatable; or MONDAY_GCP_REGIONS=a,b)
  --colab-config <path>        isolated Colab CLI session file for discovery
  --fixture <file.json>        deterministic mock CLI response fixture (no live cloud calls)
  --at <iso-timestamp>         observation timestamp (default: now)
  --dry-run                    discover, redact and validate only; write nothing to Postgres or Foundry
  --inventory-only             write discovery runs to Postgres inventory only; skip Foundry sync
  --sync-only                  sync existing Postgres inventory to Foundry and relate resources
  --env-project <name>         Compose project name (default: MONDAY_PROJECT or monday-foundry-v2)
  --port <number>              Foundry loopback port (default: MONDAY_PORT or 3312)`;

export function parseArgs(argv, env = process.env) {
  const options = {
    providers: [],
    projects: (env.MONDAY_GCP_PROJECTS ?? '').split(',').map(s => s.trim()).filter(Boolean),
    regions: (env.MONDAY_GCP_REGIONS ?? '').split(',').map(s => s.trim()).filter(Boolean),
    colabConfig: undefined,
    fixturePath: undefined,
    at: undefined,
    dryRun: false,
    inventoryOnly: false,
    syncOnly: false,
    project: env.MONDAY_PROJECT ?? 'monday-foundry-v2',
    port: Number(env.MONDAY_PORT ?? 3312),
    help: false,
  };
  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    const next = () => {
      if (i + 1 >= argv.length) throw new Error(`Missing value for ${arg}`);
      return argv[++i];
    };
    switch (arg) {
      case '-h': case '--help': options.help = true; break;
      case '--provider': {
        const value = next();
        if (value === 'all') options.providers.push('gcp', 'colab');
        else options.providers.push(value);
        break;
      }
      case '--project': options.projects.push(next()); break;
      case '--region': options.regions.push(next()); break;
      case '--colab-config': options.colabConfig = next(); break;
      case '--fixture': options.fixturePath = next(); break;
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

if (import.meta.url === `file://${process.argv[1]}`) {
  try {
    const opts = parseArgs(process.argv.slice(2));
    if (opts.help) {
      console.log(usage);
      process.exit(0);
    }
    const fixture = opts.fixturePath ? JSON.parse(readFileSync(opts.fixturePath, 'utf8')) : undefined;
    let providers = [...new Set(opts.providers)];
    if (!providers.length) {
      if (fixture) {
        providers = ['gcp', 'colab'].filter(p => Boolean(fixture[p]));
      } else if (opts.syncOnly) {
        providers = [];
      } else {
        providers = [...(opts.projects.length ? ['gcp'] : []), 'colab'];
      }
    }
    const env = opts.dryRun ? undefined : environment(opts.project, opts.port);
    const result = await discoverAndSync({
      env,
      providers,
      projects: opts.projects,
      regions: opts.regions,
      colabConfig: opts.colabConfig,
      fixture,
      at: opts.at ?? fixture?.at ?? new Date().toISOString(),
      dryRun: opts.dryRun,
      inventoryOnly: opts.inventoryOnly,
      syncOnly: opts.syncOnly,
    });
    console.log(JSON.stringify(result, null, 2));
  } catch (error) {
    console.error(error instanceof Error ? error.message : String(error));
    process.exitCode = 1;
  }
}
