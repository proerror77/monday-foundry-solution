// Google Colab, read through its CLI. The CLI prints text, so each reading is parsed strictly: what does not match
// yields no fact, never an empty one. The account is known by a digest of its email; the email itself never leaves.
// Discovery keeps its own session file, so it never changes the sessions the operator works with.
import { createHash } from 'node:crypto';
import { checkAdapterVersion } from '../resources/catalogue.mjs';
import { assertNoSecrets, redactText } from './redact.mjs';
import { contractRows, credentialRow, merged, row } from './rows.mjs';

export const COLAB = {
  program: 'colab',
  read: [
    ['version'],
    ['help', 'new'],
    ['--config={config}', '--auth=adc', 'whoami'],
    ['--config={config}', '--auth=adc', 'sessions'],
    ['--config={config}', '--auth=adc', 'usage'],
  ],
};

export const parseVersion = text => /^Version:\s*(\d+\.\d+\.\d+)\s*$/m.exec(text ?? '')?.[1];

export function parseWhoami(text) {
  const email = /^Email:\s*(\S+@\S+)\s*$/m.exec(text ?? '')?.[1];
  if (!email) return undefined;
  const scopes = /^Scopes:\s*\n((?:[ \t]+-[ \t]+\S+[ \t]*\n?)+)/m.exec(text)?.[1] ?? '';
  return {
    email, provider: /^Auth provider:\s*(\S+)/m.exec(text)?.[1],
    scopes: scopes.split('\n').map(line => line.replace(/^\s+-\s+/, '').trim()).filter(Boolean)
      .map(scope => scope.replace(/^https:\/\/www\.googleapis\.com\/auth\//, '')).sort(),
  };
}

export function parseUsage(text) {
  const balance = /^Current balance:\s*(\d+(?:\.\d+)?) compute units\s*$/m.exec(text ?? '')?.[1];
  const rate = /^Usage rate:\s*(\d+(?:\.\d+)?)\/hr\s*$/m.exec(text ?? '')?.[1];
  const assignments = /^Active assignments:\s*(\d+)\s*$/m.exec(text ?? '')?.[1];
  if ([balance, rate, assignments].includes(undefined)) return undefined;
  return { balance: Number(balance), ratePerHour: Number(rate), assignments: Number(assignments) };
}

export function normalizeColabHardware(value) {
  const upper = String(value ?? '').trim().toUpperCase();
  if (!upper) return undefined;
  if (upper === 'CPU' || upper === 'NONE') return 'NONE';
  return upper;
}

export function normalizeColabShape(value) {
  const norm = String(value ?? '').trim().toUpperCase().replace(/[\s-]+/g, '_');
  if (!norm) return undefined;
  if (norm === 'STANDARD') return 'STANDARD';
  if (norm === 'HIGH_RAM' || norm === 'HIGHMEM' || norm === 'HIGH_MEM' || norm === 'HIGH_MEMORY') return 'HIGHMEM';
  return norm;
}

const SESSION = /^\[(.+?)\] ([A-Za-z0-9._-]+) \| Hardware: ([^|]+?) \| Shape: ([^|]+?) \| Variant: (\S+)(?: \| Status: (.+))?$/;
/** The runtimes the server has assigned. Lines it cannot read stop the reading: a partial list would hide a runtime. */
export function parseSessions(text) {
  const raw = String(text ?? '').trim();
  if (!raw) throw new Error('colab sessions returned empty output');
  if (/No active sessions found on server\./.test(raw)) return [];
  return raw.split('\n').filter(line => line.trim()).map(line => {
    const m = SESSION.exec(line.trim());
    if (!m) throw new Error('colab sessions printed a line discovery cannot read');
    const [, name, endpoint, hardware, shape, variant, status] = m;
    return {
      name,
      endpoint,
      hardware: hardware.trim(),
      shape: shape.trim(),
      variant,
      ...(status ? { status: status.trim() } : {}),
    };
  });
}

/** The accelerators `colab new` accepts, as its help lists them. NONE is the CPU runtime it makes without one. */
function acceleratorsOf(help) {
  const flat = String(help ?? '').replace(/[│╭╮╰╯─]/g, ' ').replace(/\s+/g, ' ');
  const list = flag => /Supported:\s*([A-Z0-9]+(?:,\s*[A-Z0-9]+)*)\./.exec(flat.slice(flat.indexOf(flag)))?.[1].split(/,\s*/);
  const gpus = flat.includes('--gpu') ? list('--gpu') : undefined, tpus = flat.includes('--tpu') ? list('--tpu') : undefined;
  return gpus && tpus ? { gpus, tpus } : undefined;
}
export const parseAccelerators = help => {
  const found = acceleratorsOf(help);
  return found && ['NONE', ...found.gpus, ...found.tpus];
};

/** The catalogue rows of the account the workstation credential reaches. */
export function colabRows({ at, version, whoami, usage, sessions, help, understood: read = true }) {
  const who = parseWhoami(whoami);
  if (!who) throw new Error('colab whoami named no account');
  const account = `colab:acct-${createHash('sha256').update(who.email.trim().toLowerCase()).digest('hex').slice(0, 16)}`;
  const scope = `${account}:consumer`;
  const cli = parseVersion(version), balance = parseUsage(usage), accelerators = acceleratorsOf(help);
  let assigned, understood = read && Boolean(cli && balance && accelerators);
  try { assigned = parseSessions(sessions); } catch { understood = false; }

  const rows = [
    row('CloudAccount', 'accountRef', account, { title: 'Google account for Colab', providerRef: 'colab', status: 'active', lastVerifiedAt: at }),
    row('CloudScope', 'scopeId', scope, { title: 'Colab', kind: 'other', accountRef: account, lifecycleStatus: 'active' }),
    credentialRow('colab', scope, who.scopes),
  ];
  if (accelerators) {
    for (const name of ['NONE', ...accelerators.gpus, ...accelerators.tpus]) {
      const gpu = accelerators.gpus.includes(name);
      rows.push(row('ComputePool', 'poolRef', `${scope}:${name}`, {
        title: name === 'NONE' ? 'Colab CPU runtime' : `Colab ${name} ${gpu ? 'GPU' : 'TPU'}`, schedulerType: 'colab', scopeRef: scope,
        gpuModel: gpu ? name : undefined, availability: 'unknown',
        priceSource: 'Colab compute units; `colab usage` shows the rate while a runtime is assigned',
        capabilityRefs: ['colab:AllocateCompute', 'colab:ReleaseCompute'],
      }));
    }
  }
  if (balance) {
    rows.push(row('ResourceQuota', 'quotaId', `${scope}:compute-units`, {
      title: 'Colab compute units', scopeRef: scope, resourceKind: 'colab_compute_units', limit: balance.balance, unit: 'compute_unit', observedAt: at,
    }));
  }
  for (const s of assigned ?? []) {
    const poolHardware = normalizeColabHardware(s.hardware) ?? s.hardware;
    rows.push(row('ComputeInstance', 'instanceRef', `${scope}:${s.endpoint}`, {
      title: s.name === '?' ? s.endpoint : redactText(s.name), nativeId: s.endpoint, poolRef: `${scope}:${poolHardware}`,
      hardware: `${s.hardware}, ${s.shape.toLowerCase().replace('_', ' ')}`, runtimeStatus: s.status ? redactText(s.status) : 'assigned', health: 'unknown', lastObservedAt: at,
    }));
  }
  rows.push(...contractRows('colab', {
    version: cli, at, understood, allowed: COLAB.read, credentialBindingRefs: [`${scope}:adc`],
    grantedPermissions: who.scopes, computeValidated: Boolean(accelerators),
  }));
  const result = merged(rows);
  assertNoSecrets(result, 'colab catalogue rows');
  return result;
}

/** Runs the read commands. Without an account nothing can be keyed, so a failed whoami stops discovery. */
export async function discoverColab({ run, config, at = new Date().toISOString() }) {
  const commands = [];
  let lastStderr = '';
  const read = async args => {
    const result = await run(args);
    commands.push({ command: redactText(result.command), exitCode: result.exitCode, sha256: result.sha256 });
    lastStderr = redactText(result.stderr.trim().split('\n').at(-1) ?? '');
    return result.exitCode === 0 ? result.stdout : undefined;
  };
  const version = await read(['version']);
  const help = await read(['help', 'new']);
  const whoami = await read([`--config=${config}`, '--auth=adc', 'whoami']);
  if (!whoami) {
    const suffix = lastStderr ? `: ${lastStderr}` : '';
    throw new Error(`colab whoami failed: the Colab credential of this workstation is missing or lacks a scope${suffix}`);
  }
  const sessions = await read([`--config=${config}`, '--auth=adc', 'sessions']);
  const usage = await read([`--config=${config}`, '--auth=adc', 'usage']);
  let parsed = Boolean(parseVersion(version) && parseUsage(usage) && parseAccelerators(help));
  if (parsed) {
    try { parseSessions(sessions); } catch { parsed = false; }
  }
  const complete = parsed && commands.every(c => c.exitCode === 0);
  const detectedVersion = parseVersion(version);
  const versionCheck = checkAdapterVersion('colab', detectedVersion);
  const warnings = versionCheck.warning ? [versionCheck.warning] : (versionCheck.reason ? [versionCheck.reason] : []);
  const rows = colabRows({ at, version, whoami, usage, sessions, help, understood: complete });
  return { provider: 'colab', scope: 'colab account of the workstation credential', adapter: `colab:colab-cli/${detectedVersion ?? 'unknown'}`, at, rows, commands, complete, versionCheck, warnings };
}
