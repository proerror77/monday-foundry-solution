#!/usr/bin/env node
// Thin operator CLI wrapper for the 7 Colab §4.6 sandbox-compute operations:
// supports read-only CLI flag verification, fixture / dry-run verification, live execution with receipt
// preservation, offline receipt replay on transient Foundry errors, and posting verified ExecutionReceipts.
import { existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import {
  COLAB_COMPUTE_OPERATIONS, createColabComputeAdapter, recordColabReceiptInFoundry,
  validateColabInput, verifyColabCliCapabilities,
} from '../solution-v2/integrations/colab-compute.mjs';
import { fixtureExec } from '../solution-v2/integrations/discover.mjs';
import {
  applyTargetOption, createTargetDefaults, resolveFoundryClient, UNIFIED_TARGET_USAGE,
} from '../solution-v2/integrations/foundry-target.mjs';

const OPERATIONAL_PROJECTS = new Set(['monday-foundry-v2', 'monday-foundry-local']);
const OPERATIONAL_PORTS = new Set([3310, 3312]);
const LOOPBACK_HOSTS = new Set(['127.0.0.1', 'localhost', '::1', '[::1]']);
const RECEIPT_ENVELOPE_FORMAT = 'monday-colab-receipt-v1';

export const USAGE = `npm run -s colab:compute -- <command> [options]

Commands:
  verify-cli                   read-only verification of local (or --fixture) colab CLI version and real flags
  replay-receipt               post a previously saved verified receipt JSON file to Foundry without calling Colab
  <operation>                  execute one of the 7 Colab §4.6 compute operations:
                               ${COLAB_COMPUTE_OPERATIONS.join(', ')}

Options:
  --input <json|path.json>     JSON object or path to JSON input payload (or saved receipt JSON for replay-receipt)
  --fixture <path.json>        deterministic test fixture with required { responses, input?, now? } (never calls live Colab)
  --allow-fixture-post         test-only opt-in permitting --fixture --post-receipt against an isolated non-operational target
  --dry-run                    validate input and run fixture or read-only CLI verification; never mutates live Colab or Foundry
  --post-receipt               post the verified ExecutionReceipt to Foundry via RecordExecutionReceipt
  --receipt-out <path>         save the verified receipt JSON envelope to <path> before posting to Foundry
  --replay-receipt <path>      shorthand for replay-receipt --input <path>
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
    allowFixturePost: false,
    dryRun: false,
    postReceipt: false,
    receiptOut: undefined,
    replayReceiptPath: undefined,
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
      case '--allow-fixture-post': options.allowFixturePost = true; break;
      case '--dry-run': options.dryRun = true; break;
      case '--post-receipt': options.postReceipt = true; break;
      case '--receipt-out': options.receiptOut = next(); break;
      case '--replay-receipt': options.replayReceiptPath = next(); break;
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
  if (!options.command && options.replayReceiptPath) {
    options.command = 'replay-receipt';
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

function isIsolatedTestTarget(opts) {
  if (opts.foundryUrl) {
    try {
      const parsed = new URL(opts.foundryUrl);
      const port = parsed.port ? Number(parsed.port) : (parsed.protocol === 'https:' ? 443 : 80);
      return LOOPBACK_HOSTS.has(parsed.hostname.toLowerCase()) && !OPERATIONAL_PORTS.has(port);
    } catch {
      return false;
    }
  }
  return Boolean(opts.project)
    && !OPERATIONAL_PROJECTS.has(opts.project)
    && !OPERATIONAL_PORTS.has(Number(opts.port));
}

function assertFixturePostAllowed(opts, { hasInjectedClient }) {
  if (hasInjectedClient) return;
  if (!opts.allowFixturePost || !isIsolatedTestTarget(opts)) {
    throw new Error(
      'Refusing to post fixture-simulated receipt to an operational Foundry target; '
      + 'use live --input without --fixture for operational records, or pass --allow-fixture-post against an isolated test target.',
    );
  }
}

function defaultReceiptFilePath(artifactDir, receiptId) {
  const safeName = String(receiptId).replace(/[^A-Za-z0-9._-]+/g, '_').slice(0, 160);
  return join(artifactDir, 'receipts', `${safeName}.json`);
}

function persistReceiptEnvelope(targetPath, envelope) {
  mkdirSync(dirname(targetPath), { recursive: true });
  writeFileSync(targetPath, JSON.stringify(envelope, null, 2) + '\n', { mode: 0o600 });
  return targetPath;
}

function validateSavedReceiptEnvelope(raw) {
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) {
    throw new Error('Saved receipt file must contain a JSON object');
  }
  const receipt = raw.receipt && typeof raw.receipt === 'object' ? raw.receipt : raw;
  for (const field of ['receiptId', 'operationId', 'externalId', 'providerRef', 'status', 'observedAt', 'payloadDigest', 'verifiedSource']) {
    if (typeof receipt[field] !== 'string' || !receipt[field].trim()) {
      throw new Error(`Saved receipt is missing required field "${field}"`);
    }
  }
  return {
    operation: typeof raw.operation === 'string' ? raw.operation : receipt.operationId.replace(/^colab:/, ''),
    fixture: Boolean(raw.fixture),
    sequence: typeof raw.sequence === 'number' && Number.isFinite(raw.sequence) ? raw.sequence : undefined,
    title: typeof raw.title === 'string' ? raw.title : undefined,
    receipt,
  };
}

export async function runColabComputeCli(opts, { exec, getClient } = {}) {
  // Replay a previously preserved verified receipt without invoking Colab again.
  if (opts.command === 'replay-receipt' || opts.replayReceiptPath) {
    const replaySource = opts.replayReceiptPath ?? opts.inputRaw;
    if (!replaySource) {
      throw new Error('replay-receipt requires --input <saved-receipt.json> or --replay-receipt <saved-receipt.json>');
    }
    const envelope = validateSavedReceiptEnvelope(loadInputJson(replaySource));
    if (envelope.fixture) {
      assertFixturePostAllowed(opts, { hasInjectedClient: Boolean(getClient) });
    }
    if (opts.dryRun) {
      return {
        mode: 'replay-receipt-dry-run',
        operation: envelope.operation,
        receipt: envelope.receipt,
        postedReceipt: false,
        exitCode: 0,
      };
    }
    const client = getClient ? await getClient(opts.principal) : await resolveFoundryClient(opts, opts.principal);
    await recordColabReceiptInFoundry(client, envelope.receipt, {
      sequence: opts.sequence ?? envelope.sequence ?? 1,
      title: opts.title ?? envelope.title,
    });
    return {
      mode: 'replay-receipt',
      operation: envelope.operation,
      receipt: envelope.receipt,
      postedReceipt: true,
      exitCode: 0,
    };
  }

  // Fail closed on incomplete --fixture BEFORE selecting live transport.
  const fixture = opts.fixturePath ? JSON.parse(readFileSync(opts.fixturePath, 'utf8')) : undefined;
  if (opts.fixturePath) {
    if (!fixture || typeof fixture !== 'object' || Array.isArray(fixture)
      || !fixture.responses || typeof fixture.responses !== 'object' || Array.isArray(fixture.responses)) {
      throw new Error(`Fixture ${opts.fixturePath} must be a JSON object with a non-null "responses" map (refusing to fall back to live Colab)`);
    }
  }
  const transport = exec ?? (fixture ? fixtureExec(fixture.responses) : undefined);

  if (opts.command === 'verify-cli') {
    const verification = await verifyColabCliCapabilities(transport ? { exec: transport } : {});
    return { mode: 'verify-cli', ...verification, exitCode: verification.ok ? 0 : 1 };
  }

  if (!COLAB_COMPUTE_OPERATIONS.includes(opts.command)) {
    throw new Error(`Unsupported command "${opts.command}". Expected "verify-cli", "replay-receipt", or one of: ${COLAB_COMPUTE_OPERATIONS.join(', ')}`);
  }

  // Enforce fixture-to-operational-Foundry isolation BEFORE executing any operation.
  if (opts.fixturePath && opts.postReceipt && !opts.dryRun) {
    assertFixturePostAllowed(opts, { hasInjectedClient: Boolean(getClient) });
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

  // Persist verified receipt BEFORE attempting Foundry upload so transient post failures never lose stop/endpoint evidence.
  let savedReceiptPath;
  if (result.receipt && (opts.receiptOut || (opts.postReceipt && !opts.dryRun))) {
    const outPath = opts.receiptOut ?? defaultReceiptFilePath(opts.artifactDir, result.receipt.receiptId);
    savedReceiptPath = persistReceiptEnvelope(outPath, {
      format: RECEIPT_ENVELOPE_FORMAT,
      operation: opts.command,
      fixture: Boolean(opts.fixturePath),
      sequence: opts.sequence,
      ...(opts.title ? { title: opts.title } : {}),
      savedAt: new Date().toISOString(),
      receipt: result.receipt,
    });
  }

  let postedReceipt = false;
  if (opts.postReceipt && !opts.dryRun) {
    if (!result.receipt) {
      throw new Error(`Operation ${opts.command} does not produce an ExecutionReceipt to post`);
    }
    try {
      const client = getClient ? await getClient(opts.principal) : await resolveFoundryClient(opts, opts.principal);
      await recordColabReceiptInFoundry(client, result.receipt, { sequence: opts.sequence, title: opts.title });
      postedReceipt = true;
    } catch (error) {
      const detail = error instanceof Error ? error.message : String(error);
      const wrapped = new Error(
        `Failed to post verified receipt ${result.receipt.receiptId} to Foundry (${detail}). `
        + `Original receipt preserved at ${savedReceiptPath}; retry without re-running Colab via: `
        + `npm run -s colab:compute -- replay-receipt --input ${savedReceiptPath}`,
        { cause: error },
      );
      wrapped.receipt = result.receipt;
      wrapped.receiptPath = savedReceiptPath;
      throw wrapped;
    }
  }

  return {
    mode: opts.dryRun ? 'dry-run' : 'execute',
    operation: opts.command,
    result,
    ...(savedReceiptPath ? { receiptPath: savedReceiptPath } : {}),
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
