#!/usr/bin/env node
// Thin operator CLI wrapper for the 7 Colab §4.6 sandbox-compute operations:
// supports read-only CLI flag verification, fixture / dry-run verification, and posting verified ExecutionReceipts to Foundry.
import { existsSync, readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import {
  COLAB_COMPUTE_OPERATIONS, createColabComputeAdapter, recordColabReceiptInFoundry,
  validateColabInput, verifyColabCliCapabilities,
} from '../solution-v2/integrations/colab-compute.mjs';
import { fixtureExec } from '../solution-v2/integrations/discover.mjs';
import {
  applyTargetOption, createTargetDefaults, resolveFoundryClient, UNIFIED_TARGET_USAGE,
} from '../solution-v2/integrations/foundry-target.mjs';

export const USAGE = `npm run -s colab:compute -- <command> [options]

Commands:
  verify-cli                   read-only verification of local (or --fixture) colab CLI version and real flags
  <operation>                  execute one of the 7 Colab §4.6 compute operations:
                               ${COLAB_COMPUTE_OPERATIONS.join(', ')}

Options:
  --input <json|path.json>     JSON object or path to JSON input payload for <operation>
  --fixture <path.json>        deterministic fixture with { responses, input?, now? } (never calls live Colab)
  --dry-run                    validate input and run fixture or read-only CLI verification; never mutates live Colab or Foundry
  --post-receipt               post the verified ExecutionReceipt to Foundry via RecordExecutionReceipt
  --config <path>              isolated colab session config path (default: /tmp/monday-colab-sandbox.json)
  --artifact-dir <dir>         local directory for CollectArtifacts downloads (default: /tmp/monday-colab-artifacts)
  --sequence <int>             receipt sequence number when posting to Foundry (default: 1)
  --title <text>               optional receipt title when posting to Foundry
${UNIFIED_TARGET_USAGE}
  --env-project <name>         Foundry Compose project (default: MONDAY_PROJECT or monday-foundry-v2)
  --port <number>              Foundry loopback port (default: MONDAY_PORT or 3312)
  --principal <name>           Foundry principal for --post-receipt (default: infrastructure-agent)
  -h, --help                   show this help message`;

export function parseColabComputeArgs(argv, env = process.env) {
  const options = {
    ...createTargetDefaults(env),
    command: undefined,
    inputRaw: undefined,
    fixturePath: undefined,
    dryRun: false,
    postReceipt: false,
    config: '/tmp/monday-colab-sandbox.json',
    artifactDir: '/tmp/monday-colab-artifacts',
    sequence: 1,
    title: undefined,
    principal: 'infrastructure-agent',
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
      case '--input': options.inputRaw = next(); break;
      case '--fixture': options.fixturePath = next(); break;
      case '--dry-run': options.dryRun = true; break;
      case '--post-receipt': options.postReceipt = true; break;
      case '--config': options.config = next(); break;
      case '--artifact-dir': options.artifactDir = next(); break;
      case '--sequence': options.sequence = Number(next()); break;
      case '--title': options.title = next(); break;
      case '--env-project': options.project = next(); break;
      case '--port': options.port = Number(next()); break;
      case '--principal': options.principal = next(); break;
      default:
        if (!options.command && !arg.startsWith('-')) options.command = arg;
        else throw new Error(`Unknown option: ${arg}`);
        break;
    }
  }
  return options;
}

function loadInputJson(inputRaw, fallbackInput) {
  if (!inputRaw) return fallbackInput;
  const trimmed = inputRaw.trim();
  if (trimmed.startsWith('{')) return JSON.parse(trimmed);
  if (existsSync(trimmed)) return JSON.parse(readFileSync(trimmed, 'utf8'));
  throw new Error(`Input must be a JSON object or existing JSON file: ${trimmed}`);
}

export async function runColabComputeCli(opts, { exec, getClient } = {}) {
  const fixture = opts.fixturePath ? JSON.parse(readFileSync(opts.fixturePath, 'utf8')) : undefined;
  const transport = exec ?? (fixture?.responses ? fixtureExec(fixture.responses) : undefined);

  if (opts.command === 'verify-cli') {
    const verification = await verifyColabCliCapabilities(transport ? { exec: transport } : {});
    return { mode: 'verify-cli', ...verification, exitCode: verification.ok ? 0 : 1 };
  }

  if (!COLAB_COMPUTE_OPERATIONS.includes(opts.command)) {
    throw new Error(`Unsupported command "${opts.command}". Expected "verify-cli" or one of: ${COLAB_COMPUTE_OPERATIONS.join(', ')}`);
  }

  const input = loadInputJson(opts.inputRaw, fixture?.input);
  const validated = validateColabInput(opts.command, input);

  // Without a fixture, --dry-run never mutates live Colab; it validates input and performs read-only CLI capability checks.
  if (opts.dryRun && !transport) {
    const cli = await verifyColabCliCapabilities();
    return {
      mode: 'dry-run',
      operation: opts.command,
      validatedInput: validated,
      cli,
      postedReceipt: false,
      exitCode: cli.ok ? 0 : 1,
    };
  }

  const adapter = createColabComputeAdapter({
    ...(transport ? { exec: transport } : {}),
    config: opts.config,
    artifactDir: opts.artifactDir,
    ...(fixture?.now ? { now: () => fixture.now } : {}),
  });
  const result = await adapter.execute(opts.command, validated);

  let postedReceipt = false;
  if (opts.postReceipt && !opts.dryRun) {
    if (!result.receipt) {
      throw new Error(`Operation ${opts.command} does not produce an ExecutionReceipt to post`);
    }
    const client = getClient ? await getClient(opts.principal) : await resolveFoundryClient(opts, opts.principal);
    await recordColabReceiptInFoundry(client, result.receipt, { sequence: opts.sequence, title: opts.title });
    postedReceipt = true;
  }

  return {
    mode: opts.dryRun ? 'dry-run' : 'execute',
    operation: opts.command,
    result,
    postedReceipt,
    exitCode: 0,
  };
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  try {
    const opts = parseColabComputeArgs(process.argv.slice(2));
    if (opts.help || !opts.command) {
      console.log(USAGE);
      process.exit(0);
    }
    const output = await runColabComputeCli(opts);
    const { exitCode, ...body } = output;
    console.log(JSON.stringify(body, null, 2));
    if (exitCode) process.exitCode = exitCode;
  } catch (error) {
    console.error(error instanceof Error ? error.message : String(error));
    process.exitCode = 1;
  }
}
