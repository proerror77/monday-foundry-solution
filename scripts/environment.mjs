// One isolated installation per project name: its own containers, networks, volume, secrets and key.
import { execFileSync, spawnSync } from 'node:child_process';
import { createHash, randomBytes, randomUUID } from 'node:crypto';
import { chmodSync, existsSync, mkdirSync, readdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { homedir } from 'node:os';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { exportJWK, generateKeyPair, importJWK, SignJWT } from 'jose';
import { sealSourceSecrets } from '@mdn-foundry/engine/packages/runtime/component-source-secrets.js';
import { backup, restore } from './backup.mjs';

const root = fileURLToPath(new URL('..', import.meta.url));
export const ISSUER = 'https://issuer.monday.invalid/';
export const AUDIENCE = 'monday-foundry-local';
export const TENANT = 'monday-local';
const KID = 'monday-local-1';
const WRITERS = ['edge', 'gateway', 'worker', 'indexer'];

/** A digest of everything the containers are made from. */
function buildInputs(solution) {
  const files = ['package.json', 'package-lock.json', '.npmrc', 'scripts/verify-vendor.mjs',
    ...['vendor/mdn-foundry', solution, 'docker'].flatMap(folder => readdirSync(root + folder).sort().map(name => `${folder}/${name}`))];
  const digest = createHash('sha256');
  for (const file of files) digest.update(file.replace(solution, 'solution') + '\0').update(createHash('sha256').update(readFileSync(root + file)).digest());
  return digest.digest('hex');
}

/** Which Solution to serve again: the one asked for, else the one served last, else MondayV3. A restore asks for none. */
export const solutionOf = (asked, served) => asked ?? served?.solution ?? 'solution-v3/package';

export function environment(project = 'monday-foundry-v3', port = 3313, { backups = process.env.MONDAY_BACKUP_DIR ?? `${homedir()}/.monday-foundry/backups` } = {}) {
  if (!/^monday-foundry-[a-z0-9-]+$/.test(project)) throw new Error('Project names start with monday-foundry-');
  const dir = `${root}.local/${project}`;
  const env = { ...process.env, COMPOSE_PROJECT_NAME: project, MONDAY_LOCAL_DIR: dir, MONDAY_PORT: String(port) };
  const compose = (args, options = {}) => {
    const result = spawnSync('docker', ['compose', '--project-directory', root, ...args], { env: { ...env, ...options.env }, encoding: 'utf8', stdio: options.quiet ? 'pipe' : 'inherit', maxBuffer: 1 << 26 });
    if (result.status !== 0 && !options.allowFailure) throw new Error(`docker compose ${args[0]} failed${options.quiet ? ': ' + (result.stderr || result.stdout) : ''}`);
    return result;
  };

  const served = () => existsSync(`${dir}/served.json`) ? JSON.parse(readFileSync(`${dir}/served.json`, 'utf8')) : undefined;

  async function prepare() {
    // Containers read these files as other users. The directory is what keeps everyone else out.
    mkdirSync(`${dir}/secrets`, { recursive: true, mode: 0o700 });
    chmodSync(dir, 0o700);
    for (const name of ['postgres_password', 'monday_admin_password', 'monday_runtime_password', 'inventory_writer_password', 'inventory_reader_password']) {
      const file = `${dir}/secrets/${name}`;
      if (!existsSync(file)) writeFileSync(file, randomBytes(32).toString('hex'), { mode: 0o444 });
    }
    // The engine reads a source's credentials from a sealed bundle; the key and the bundle never enter the ledger.
    mkdirSync(`${dir}/sources`, { recursive: true, mode: 0o700 });
    if (!existsSync(`${dir}/sources/key`)) writeFileSync(`${dir}/sources/key`, randomBytes(32), { mode: 0o444 });
    if (!existsSync(`${dir}/sources/bundle.json`)) {
      const password = readFileSync(`${dir}/secrets/inventory_reader_password`, 'utf8').trim();
      const sealed = sealSourceSecrets({ 'inventory-reader': JSON.stringify({ user: 'inventory_reader', password }) }, readFileSync(`${dir}/sources/key`));
      writeFileSync(`${dir}/sources/bundle.json`, JSON.stringify(sealed), { mode: 0o444 });
    }
    if (!existsSync(`${dir}/signing-key.json`)) {
      const { publicKey, privateKey } = await generateKeyPair('EdDSA', { extractable: true });
      writeFileSync(`${dir}/signing-key.json`, JSON.stringify(await exportJWK(privateKey)), { mode: 0o600 });
      writeFileSync(`${dir}/jwks.json`, JSON.stringify({ keys: [{ ...await exportJWK(publicKey), kid: KID, alg: 'EdDSA', use: 'sig' }] }), { mode: 0o644 });
    }
  }

  return {
    project, port, dir, backups, base: `http://127.0.0.1:${port}`, compose, prepare,
    /** Starts, or upgrades in place to, the definition in the `solution` folder. */
    async up({ quiet = false, solution = 'solution-v3/package' } = {}) {
      await prepare();
      compose(['up', '--detach', '--build', '--wait', '--wait-timeout', '240'], { quiet, env: { MONDAY_SOLUTION: solution, MONDAY_BUILD: buildInputs(solution) } });
      // Compose waits for containers; callers need the address itself to answer.
      for (let left = 60; ; left -= 1) {
        const ok = await fetch(`${this.base}/health`).then(async r => { await r.arrayBuffer(); return r.ok; }, () => false);
        if (ok) return writeFileSync(`${dir}/served.json`, JSON.stringify({ inputs: buildInputs(solution), solution, commit: spawnSync('git', ['-C', root, 'rev-parse', 'HEAD'], { encoding: 'utf8' }).stdout.trim() }));
        if (!left) throw new Error(`${this.base} did not become ready`);
        await delay(500);
      }
    },
    /** Whether `up` would serve the ledger with something else than last time. */
    outdated: (solution = 'solution-v3/package') => served()?.inputs !== buildInputs(solution),
    served,
    /** The Solution it served last; a restored ledger is served by it again. */
    servedSolution: () => solutionOf(undefined, served()),
    running: service => Boolean(execFileSync('docker', ['compose', '--project-directory', root, 'ps', '--quiet', service], { env, encoding: 'utf8' }).trim()),
    /** The database container, started if it is not running. */
    postgres() {
      if (!this.running('postgres')) compose(['up', '--detach', '--wait', 'postgres'], { quiet: true });
      return this.inspect('postgres');
    },
    async hasLedger() {
      if (spawnSync('docker', ['volume', 'inspect', `${project}_database`], { stdio: 'ignore' }).status !== 0) return false;
      const { Id } = this.postgres();
      return execFileSync('docker', ['exec', Id, 'psql', '-qAtX', '-U', 'postgres', '-d', 'monday', '-c', "SELECT to_regclass('eigos_monday.ontology') IS NOT NULL"], { encoding: 'utf8' }).trim() === 't';
    },
    /** Stops everything that can write, and brings it back. The database keeps running. */
    quiesce: () => compose(['stop', ...WRITERS], { quiet: true }),
    resume: () => compose(['start', ...WRITERS], { quiet: true }),
    async backup(options) { return backup(this, options); },
    async restore(file, options) { return restore(this, file, options); },
    down: options => compose(['down'], options),
    /** Deletes this project's containers, networks, volume, secrets and key. Nothing else. */
    reset(options) {
      if (existsSync(`${dir}/jwks.json`)) compose(['down', '--volumes', '--remove-orphans', '--rmi', 'local'], options);
      rmSync(dir, { recursive: true, force: true });
    },
    async token(subject, { ttl = '1h', scope = 'ontology:read ontology:write tasks:read tasks:write', audience = AUDIENCE, issuer = ISSUER } = {}) {
      const key = await importJWK(JSON.parse(readFileSync(`${dir}/signing-key.json`, 'utf8')), 'EdDSA');
      return new SignJWT({ tenant_id: TENANT, scope, client_id: 'monday-local' }).setProtectedHeader({ alg: 'EdDSA', kid: KID })
        .setIssuer(issuer).setAudience(audience).setSubject(subject).setIssuedAt().setExpirationTime(ttl).setJti(randomUUID()).sign(key);
    },
    async client(subject) { return client(this.base, await this.token(subject)); },
    exec: (service, ...command) => spawnSync('docker', ['compose', '--project-directory', root, 'exec', '-T', service, ...command], { env, encoding: 'utf8' }),
    inspect: service => {
      const id = execFileSync('docker', ['compose', '--project-directory', root, 'ps', '--all', '--quiet', service], { env, encoding: 'utf8' }).trim();
      return JSON.parse(execFileSync('docker', ['inspect', id], { encoding: 'utf8' }))[0];
    },
  };
}

export class OntologyError extends Error {
  constructor(status, body) { super(`${status} ${body?.error ?? JSON.stringify(body)}`); this.status = status; this.body = body; }
}

/** The HTTP surface a Rust client would call. No SDK is needed. */
export function client(base, token, organization = 'monday') {
  const post = async (path, body) => {
    const send = () => fetch(base + path, { method: 'POST', headers: { authorization: `Bearer ${token}`, 'content-type': 'application/json' }, body: JSON.stringify(body) });
    // A connection that breaks says nothing about whether the request arrived. The request id is fixed,
    // so asking once more returns the original result instead of acting twice.
    const response = await send().catch(send);
    const payload = await response.json().catch(() => ({}));
    if (!response.ok) throw new OntologyError(response.status, payload);
    return payload;
  };
  return {
    apply: (action, input, requestId = randomUUID()) => post('/ontology/actions', { action, input, requestId, organization }),
    query: (query, org = organization) => post('/ontology/query', org ? { query, organization: org } : { query }),
    call: (fn, input) => post('/ontology/functions', { function: fn, input }),
    service: (name, input = {}, org = organization) => post(`/ontology/services/${name}`, org ? { ...input, _organization: org } : input),
    async object(type, id) { return (await this.query({ type, where: { id } })).items[0]; },
    async linked(object, link, as) {
      const items = [];
      for (let cursor; ;) {
        const page = await this.query({ type: as, from: { object, link }, limit: 100, cursor });
        items.push(...page.items);
        if (!(cursor = page.cursor)) return items;
      }
    },
  };
}
