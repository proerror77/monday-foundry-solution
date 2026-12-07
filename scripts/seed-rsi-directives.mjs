#!/usr/bin/env node
// Idempotent RSI LearningDirective seed CLI for MondayV2.
// Seeds the 2026-12-06 falsified VIP0 10s / 1–3m taker directives with deterministic IDs so
// repeated runs are 100% idempotent across both unified MDN Foundry and local test stacks.
import { fileURLToPath } from 'node:url';
import {
  applyTargetOption, createTargetDefaults, resolveFoundryClient, UNIFIED_TARGET_USAGE,
} from '../solution-v2/integrations/foundry-target.mjs';

export const DEFAULT_RECORDED_AT = '2026-12-06T00:00:00.000Z';

/** Deterministic 2026-12-06 falsified VIP0 10s / 1–3m taker LearningDirectives. */
export const RSI_DIRECTIVES_2026_12_06 = [
  {
    directiveId: 'directive:2026-12-06:vip0-10s-taker-falsified',
    title: 'VIP0 10s Taker Alpha Falsified Net of Costs',
    status: 'active',
    scope: 'crypto_perps:vip0:10s:taker',
    summary: 'Do not propose VIP0 taker strategies targeting 10s horizons; round-trip taker fees and spread exceed achievable 10s gross edge. New plans must either target slower horizons, use maker/passive execution with queue-fill modeling, or explicitly justify a structurally different fee tier.',
    falsifiedClaim: 'Short-horizon 10s directional/microstructure signals can clear VIP0 taker fees and slippage net of costs.',
    recordedAt: DEFAULT_RECORDED_AT,
    recordedBy: 'operator',
  },
  {
    directiveId: 'directive:2026-12-06:vip0-1m-3m-taker-falsified',
    title: 'VIP0 1m–3m Taker Execution Falsified Net of Costs',
    status: 'active',
    scope: 'crypto_perps:vip0:1m-3m:taker',
    summary: 'Do not propose VIP0 aggressive taker execution on 1m–3m horizons without first proving a zero-fit pre-compute baseline exceeds full VIP0 taker round-trip cost and adverse selection. Future plans in 1m–3m must demonstrate maker-first execution or shift horizon/turnover to clear net-of-cost hurdles.',
    falsifiedClaim: '1m–3m taker-entered signals deliver positive net expectancy at VIP0 fee schedules after realistic slippage.',
    recordedAt: DEFAULT_RECORDED_AT,
    recordedBy: 'operator',
  },
];

export const USAGE = `npm run -s seed:rsi-directives -- [options]

Idempotently seeds the 2026-12-06 falsified VIP0 10s / 1–3m taker LearningDirectives into MondayV2.

Options:
${UNIFIED_TARGET_USAGE}
  --principal <name>           Foundry principal (default: operator)
  --at <iso-timestamp>         override recordedAt timestamp (default: 2026-12-06T00:00:00.000Z)
  --dry-run                    validate and print directives without writing to Foundry
  --env-project <name>         local Compose test-harness fallback (default: MONDAY_PROJECT or monday-foundry-v2)
  --port <number>              local Compose test-harness port fallback (default: MONDAY_PORT or 3312)
  -h, --help                   show this help message`;

export function parseSeedDirectivesArgs(argv, env = process.env) {
  const options = {
    ...createTargetDefaults(env),
    principal: 'operator',
    at: undefined,
    dryRun: false,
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
      case '--principal': options.principal = next(); break;
      case '--at': options.at = next(); break;
      case '--dry-run': options.dryRun = true; break;
      case '--env-project': options.project = next(); break;
      case '--port': options.port = Number(next()); break;
      default: throw new Error(`Unknown option: ${arg}`);
    }
  }
  return options;
}

/**
 * Idempotently seeds `directives` into Foundry via `RecordLearningDirective`.
 * Existing directives with the same `directiveId` are preserved untouched.
 */
export async function seedRsiDirectives(opts, {
  directives = RSI_DIRECTIVES_2026_12_06,
  getClient,
} = {}) {
  const normalized = directives.map(d => ({
    ...d,
    ...(opts.at ? { recordedAt: opts.at } : {}),
  }));

  if (opts.dryRun) {
    return {
      mode: 'dry-run',
      total: normalized.length,
      created: [],
      existing: [],
      directives: normalized,
    };
  }

  const client = getClient
    ? await getClient(opts.principal ?? 'operator')
    : await resolveFoundryClient(opts, opts.principal ?? 'operator');

  const created = [];
  const existing = [];
  for (const directive of normalized) {
    const found = (await client.query({ type: 'LearningDirective', where: { directiveId: directive.directiveId } })).items ?? [];
    if (found.length > 0) {
      existing.push(directive.directiveId);
      continue;
    }
    await client.apply('RecordLearningDirective', directive);
    created.push(directive.directiveId);
  }

  return {
    mode: 'seed',
    total: normalized.length,
    created,
    existing,
  };
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  try {
    const opts = parseSeedDirectivesArgs(process.argv.slice(2));
    if (opts.help) {
      console.log(USAGE);
      process.exit(0);
    }
    const result = await seedRsiDirectives(opts);
    console.log(JSON.stringify(result, null, 2));
  } catch (error) {
    console.error(error instanceof Error ? error.message : String(error));
    process.exitCode = 1;
  }
}
