#!/usr/bin/env node
// Batch-1 Multi-Venue External API Announcement & Schema Drift Watcher CLI (Polymarket, Binance, Bybit).
// Fetches authoritative public feeds -> normalizes into deterministic MondayV3 `VenueApiSurface` + `VenueApiChangeNotice`
// records -> optionally updates baseline state JSON and streams into MondayV3 via `submit_stream_batch`.
import { existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import {
  applyTargetOption, createTargetDefaults, DEFAULT_ORG,
  resolveFoundryClient, UNIFIED_TARGET_USAGE,
} from '../solution-v2/integrations/foundry-target.mjs';
import {
  collectVenueApiWatch,
  syncVenueApiWatchToFoundry,
} from '../solution-v3/integrations/venue-api-watch.mjs';
import { DEFAULT_V3_ONTOLOGY, DEFAULT_V3_PORT, DEFAULT_V3_PROJECT } from './install-monday-v3.mjs';

export const USAGE = `npm run -s watch:venue-apis -- [options]

Collects authoritative external API announcements, changelogs, SDK releases, and OpenAPI/AsyncAPI specs
for Batch-1 venues (Polymarket, Binance, Bybit) and emits deterministic MondayV3 records.

Options:
  --venues <csv>               comma-separated venues (default: polymarket,binance,bybit)
  --max-entries <n>            max notices per changelog/announcement surface (default: 10)
  --lookback-days <n>          keep notices published within N days or with future effectiveAt (default: 45; 0 disables)
  --prune-filtered             prune stale/filtered legacy notices in Foundry (preserves verified/mitigated/acknowledged)
  --state-file <path>          optional baseline digest JSON to detect OpenAPI/AsyncAPI schema drift
  --out <path>                 optional output path for normalized JSON report
  --dry-run                    fetch and normalize only; write nothing to Foundry (default)
  --apply                      stream normalized VenueApiSurface + VenueApiChangeNotice into MondayV3
${UNIFIED_TARGET_USAGE.replace('default: MondayV2', 'default: MondayV3')}
  -h, --help                   show this help message`;

export function parseWatchArgs(argv, env = process.env) {
  const options = {
    ...createTargetDefaults(env, {
      project: env.MONDAY_PROJECT ?? DEFAULT_V3_PROJECT,
      port: Number(env.MONDAY_PORT ?? DEFAULT_V3_PORT),
      org: env.FOUNDRY_ORG ?? DEFAULT_ORG,
      ontology: env.FOUNDRY_ONTOLOGY ?? DEFAULT_V3_ONTOLOGY,
    }),
    venues: ['polymarket', 'binance', 'bybit'],
    maxEntries: 10,
    lookbackDays: 45,
    pruneFiltered: false,
    stateFile: undefined,
    outPath: undefined,
    apply: false,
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
      case '--venues':
        options.venues = next().split(',').map((v) => v.trim().toLowerCase()).filter(Boolean);
        break;
      case '--max-entries':
        options.maxEntries = Math.max(1, Math.min(50, Number(next())));
        break;
      case '--lookback-days':
        options.lookbackDays = Math.max(0, Number(next()));
        break;
      case '--prune-filtered': options.pruneFiltered = true; break;
      case '--state-file': options.stateFile = resolve(next()); break;
      case '--out': options.outPath = resolve(next()); break;
      case '--dry-run': options.apply = false; break;
      case '--apply': options.apply = true; break;
      default: throw new Error(`Unknown option: ${arg}`);
    }
  }
  return options;
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  try {
    const opts = parseWatchArgs(process.argv.slice(2));
    if (opts.help) {
      console.log(USAGE);
      process.exit(0);
    }
    const previousState = opts.stateFile && existsSync(opts.stateFile)
      ? JSON.parse(readFileSync(opts.stateFile, 'utf8'))
      : {};
    const report = await collectVenueApiWatch({
      venues: opts.venues,
      previousState,
      maxEntriesPerSurface: opts.maxEntries,
      lookbackDays: opts.lookbackDays,
    });

    let foundrySync = null;
    if (opts.apply) {
      const client = await resolveFoundryClient(opts, 'operator');
      foundrySync = await syncVenueApiWatchToFoundry(client, report, {
        pruneFilteredNotices: opts.pruneFiltered,
      });
    }

    if (opts.stateFile) {
      mkdirSync(dirname(opts.stateFile), { recursive: true });
      writeFileSync(opts.stateFile, `${JSON.stringify(report.nextState, null, 2)}\n`);
    }

    const output = {
      ...report,
      ...(foundrySync ? { foundrySync } : {}),
    };
    if (opts.outPath) {
      mkdirSync(dirname(opts.outPath), { recursive: true });
      writeFileSync(opts.outPath, `${JSON.stringify(output, null, 2)}\n`);
    }
    console.log(JSON.stringify(output, null, 2));
  } catch (error) {
    console.error(error instanceof Error ? error.message : String(error));
    process.exitCode = 1;
  }
}
