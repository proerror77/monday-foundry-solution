#!/usr/bin/env node
// Workstation read-only resource discovery (GCP + Colab + Aliyun) -> Postgres `inventory` -> Foundry Data Connections & Pipelines.
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { environment } from './environment.mjs';
import { discoverAndSync } from '../solution-v2/integrations/discover.mjs';
import {
  applyTargetOption, connectionOptionsFromInventoryUrl, createTargetDefaults,
  resolveFoundryClient, resolveInventoryWriter, UNIFIED_TARGET_USAGE,
} from '../solution-v2/integrations/foundry-target.mjs';

const usage = `npm run discover -- [options]

  --provider <gcp|colab|aliyun|all>  provider to discover (repeatable; default: gcp, colab, and aliyun when configured)
  --project <gcp-project-id>         GCP project to inspect (repeatable; or MONDAY_GCP_PROJECTS=a,b)
  --region <gcp-region>              GCP region to inspect (repeatable; or MONDAY_GCP_REGIONS=a,b)
  --aliyun-region <region>           Aliyun ECS region to inspect (repeatable; or MONDAY_ALIYUN_REGIONS=ap-northeast-1)
  --colab-config <path>              isolated Colab CLI session file for discovery
  --fixture <file.json>              deterministic mock CLI response fixture (no live cloud calls)
  --at <iso-timestamp>               observation timestamp (default: now)
  --dry-run                          discover, redact and validate only; write nothing to Postgres or Foundry
  --inventory-only                   write discovery runs to Postgres inventory only; skip Foundry sync
  --sync-only                        sync existing Postgres inventory to Foundry and relate resources
${UNIFIED_TARGET_USAGE}
  --env-project <name>               Compose project name (default: MONDAY_PROJECT or monday-foundry-v2)
  --port <number>                    Foundry loopback port (default: MONDAY_PORT or 3312)`;

export function parseArgs(argv, env = process.env) {
  const options = {
    ...createTargetDefaults(env),
    providers: [],
    projects: (env.MONDAY_GCP_PROJECTS ?? '').split(',').map(s => s.trim()).filter(Boolean),
    regions: (env.MONDAY_GCP_REGIONS ?? '').split(',').map(s => s.trim()).filter(Boolean),
    aliyunRegions: (env.MONDAY_ALIYUN_REGIONS ?? '').split(',').map(s => s.trim()).filter(Boolean),
    aliyunEnabled: env.MONDAY_ALIYUN_ENABLED === '1' || env.MONDAY_ALIYUN_ENABLED === 'true',
    colabConfig: undefined,
    fixturePath: undefined,
    at: undefined,
    dryRun: false,
    inventoryOnly: false,
    syncOnly: false,
    help: false,
  };
  let includeAll = false;
  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    const next = () => {
      if (i + 1 >= argv.length) throw new Error(`Missing value for ${arg}`);
      return argv[++i];
    };
    if (applyTargetOption(arg, next, options)) continue;
    switch (arg) {
      case '-h': case '--help': options.help = true; break;
      case '--provider': {
        const value = next();
        if (value === 'all') includeAll = true;
        else options.providers.push(value);
        break;
      }
      case '--project': options.projects.push(next()); break;
      case '--region': options.regions.push(next()); break;
      case '--aliyun-region': options.aliyunRegions.push(next()); break;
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
  if (includeAll) {
    options.providers.push('gcp', 'colab');
    if (options.aliyunEnabled || options.aliyunRegions.length > 0) options.providers.push('aliyun');
  }
  options.providers = [...new Set(options.providers)];
  return options;
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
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
        providers = ['gcp', 'colab', 'aliyun'].filter(p => Boolean(fixture[p]));
      } else if (opts.syncOnly) {
        providers = [];
      } else {
        providers = [
          ...(opts.projects.length ? ['gcp'] : []),
          'colab',
          ...(opts.aliyunEnabled || opts.aliyunRegions.length ? ['aliyun'] : []),
        ];
      }
    }
    const useLocalCompose = !opts.foundryUrl && !opts.inventoryUrl;
    const env = opts.dryRun || !useLocalCompose ? undefined : environment(opts.project, opts.port);
    const execSql = opts.dryRun ? undefined : resolveInventoryWriter({ ...opts, env });
    const operatorClient = opts.dryRun || opts.inventoryOnly
      ? undefined
      : (opts.foundryUrl ? await resolveFoundryClient(opts, 'operator') : undefined);
    const runnerClient = opts.dryRun || opts.inventoryOnly
      ? undefined
      : (opts.foundryUrl ? operatorClient : undefined);
    const connectionOptions = connectionOptionsFromInventoryUrl(opts.inventoryUrl, { secretRef: opts.inventorySecretRef });

    const result = await discoverAndSync({
      env,
      providers,
      projects: opts.projects,
      regions: opts.regions,
      aliyunRegions: opts.aliyunRegions,
      colabConfig: opts.colabConfig,
      fixture,
      at: opts.at ?? fixture?.at ?? new Date().toISOString(),
      dryRun: opts.dryRun,
      inventoryOnly: opts.inventoryOnly,
      syncOnly: opts.syncOnly,
      execSql,
      operatorClient,
      runnerClient,
      connectionOptions,
    });
    console.log(JSON.stringify(result, null, 2));
  } catch (error) {
    console.error(error instanceof Error ? error.message : String(error));
    process.exitCode = 1;
  }
}
