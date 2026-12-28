// Shared unified MDN Foundry endpoint, org/ontology namespace, token, and Postgres inventory URL resolver.
// Targets unified MDN Foundry (`--foundry-url`, `--org`, `--ontology`, `--token-file`, `--inventory-url`)
// or a local MondayV3 E2E Compose test harness (`--env-project`, `--port`).
import { spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { readFileSync } from 'node:fs';
import pg from 'pg';
import { environment, OntologyError } from '../scripts/environment.mjs';
import { redactText } from './redact.mjs';

export const DEFAULT_ORG = 'monday';
export const DEFAULT_ONTOLOGY = 'MondayV3';
export const DEFAULT_LOCAL_PROJECT = 'monday-foundry-v3';
export const DEFAULT_LOCAL_PORT = 3313;

export const UNIFIED_TARGET_USAGE = `  --foundry-url <url>          unified MDN Foundry HTTP base URL (or FOUNDRY_URL)
  --org <id>                   RLS-isolated Foundry Organization namespace (or FOUNDRY_ORG; default: monday)
  --ontology <id>              target Ontology namespace (or FOUNDRY_ONTOLOGY; default: MondayV3)
  --token <jwt>                Bearer token for unified Foundry (or FOUNDRY_TOKEN)
  --token-file <path>          file containing Bearer token for unified Foundry (or FOUNDRY_TOKEN_FILE)
  --inventory-url <dsn>        Postgres inventory_writer DSN for unified inventory DB (or FOUNDRY_INVENTORY_DATABASE_URL)
  --inventory-secret-ref <id>  Foundry source secretRef for inventory_reader (or FOUNDRY_INVENTORY_SECRET_REF)`;

export function createTargetDefaults(env = process.env, {
  project = env.MONDAY_PROJECT ?? DEFAULT_LOCAL_PROJECT,
  port = Number(env.MONDAY_PORT ?? DEFAULT_LOCAL_PORT),
  org = env.FOUNDRY_ORG ?? DEFAULT_ORG,
  ontology = env.FOUNDRY_ONTOLOGY ?? DEFAULT_ONTOLOGY,
} = {}) {
  return {
    foundryUrl: env.FOUNDRY_URL || undefined,
    org,
    ontology,
    token: env.FOUNDRY_TOKEN || undefined,
    tokenFile: env.FOUNDRY_TOKEN_FILE || undefined,
    inventoryUrl: env.FOUNDRY_INVENTORY_DATABASE_URL || undefined,
    inventorySecretRef: env.FOUNDRY_INVENTORY_SECRET_REF || undefined,
    project,
    port,
  };
}

/**
 * Consumes unified target flags (`--foundry-url`, `--org`, `--ontology`, `--token`, `--token-file`,
 * `--inventory-url`, `--inventory-secret-ref`) if present at `arg`. Returns true when handled.
 */
export function applyTargetOption(arg, next, options) {
  switch (arg) {
    case '--foundry-url': options.foundryUrl = next(); return true;
    case '--org': options.org = next(); return true;
    case '--ontology': options.ontology = next(); return true;
    case '--token': options.token = next(); return true;
    case '--token-file': options.tokenFile = next(); return true;
    case '--inventory-url': options.inventoryUrl = next(); return true;
    case '--inventory-secret-ref': options.inventorySecretRef = next(); return true;
    default: return false;
  }
}

export function normalizeBaseUrl(url) {
  if (typeof url !== 'string' || !url.trim()) {
    throw new Error('Foundry URL must be a non-empty http(s) URL');
  }
  const parsed = new URL(url.trim());
  if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') {
    throw new Error(`Unsupported Foundry URL protocol: ${parsed.protocol}`);
  }
  if (parsed.username || parsed.password) {
    throw new Error('Foundry URL must not embed credentials; pass --token-file or FOUNDRY_TOKEN');
  }
  return parsed.toString().replace(/\/+$/, '');
}

export function readBearerToken({ token, tokenFile } = {}) {
  const inline = typeof token === 'string' ? token.trim() : '';
  if (inline) return inline;
  if (typeof tokenFile === 'string' && tokenFile.trim()) {
    const fromFile = readFileSync(tokenFile.trim(), 'utf8').trim();
    if (fromFile) return fromFile;
    throw new Error(`Token file is empty: ${tokenFile}`);
  }
  throw new Error('Unified MDN Foundry target requires --token, --token-file, FOUNDRY_TOKEN, or FOUNDRY_TOKEN_FILE');
}

/**
 * Namespace-aware MDN Foundry HTTP client supporting unified multi-tenant endpoints with explicit
 * `organization` (RLS partition) and `ontology` (Ontology ID) scoping.
 */
export function unifiedClient({ baseUrl, token, organization = DEFAULT_ORG, ontology = DEFAULT_ONTOLOGY, fetchImpl = fetch }) {
  const base = normalizeBaseUrl(baseUrl);
  const post = async (path, body) => {
    const send = () => fetchImpl(base + path, {
      method: 'POST',
      headers: { authorization: `Bearer ${token}`, 'content-type': 'application/json' },
      body: JSON.stringify(body),
    });
    const response = await send().catch(send);
    const payload = await response.json().catch(() => ({}));
    if (!response.ok) throw new OntologyError(response.status, payload);
    return payload;
  };
  const make = (orgScope, ontScope) => ({
    base,
    organization: orgScope ?? null,
    ontology: ontScope ?? null,
    withOrganization: nextOrg => make(nextOrg, ontScope),
    withOntology: nextOnt => make(orgScope, nextOnt),
    apply: (action, input, requestId = randomUUID()) => post('/ontology/actions', {
      action,
      input,
      requestId,
      ...(orgScope ? { organization: orgScope } : {}),
      ...(ontScope ? { ontology: ontScope } : {}),
    }),
    query: (query, org = orgScope, ont = ontScope) => post('/ontology/query', {
      query,
      ...(org ? { organization: org } : {}),
      ...(ont ? { ontology: ont } : {}),
    }),
    call: (fn, input, ont = ontScope) => post('/ontology/functions', {
      function: fn,
      input,
      ...(ont ? { ontology: ont } : {}),
    }),
    service: (name, input = {}, org = orgScope, ont = ontScope) => post(`/ontology/services/${name}`, {
      ...input,
      ...(org ? { _organization: org } : {}),
      ...(ont ? { _ontology: ont } : {}),
    }),
    async object(type, id) { return (await this.query({ type, where: { id } })).items[0]; },
    async linked(object, link, as) {
      const items = [];
      for (let cursor; ;) {
        const page = await this.query({ type: as, from: { object, link }, limit: 100, cursor });
        items.push(...page.items);
        if (!(cursor = page.cursor)) return items;
      }
    },
  });
  return make(organization, ontology);
}

/**
 * Resolves a Foundry client for either a unified MDN Foundry endpoint (`--foundry-url` / `FOUNDRY_URL`)
 * or a local Compose test-harness environment (`--env-project`, `--port`).
 */
export async function resolveFoundryClient(opts, principal = 'operator', { fetchImpl } = {}) {
  if (opts?.foundryUrl) {
    const token = readBearerToken(opts);
    return unifiedClient({
      baseUrl: opts.foundryUrl,
      token,
      organization: opts.org ?? DEFAULT_ORG,
      ontology: opts.ontology ?? DEFAULT_ONTOLOGY,
      ...(fetchImpl ? { fetchImpl } : {}),
    });
  }
  const local = environment(opts?.project ?? DEFAULT_LOCAL_PROJECT, opts?.port ?? DEFAULT_LOCAL_PORT);
  const base = local.base;
  const token = await local.token(principal);
  return unifiedClient({
    baseUrl: base,
    token,
    organization: opts?.org ?? DEFAULT_ORG,
    ontology: opts?.ontology ?? undefined,
    ...(fetchImpl ? { fetchImpl } : {}),
  });
}

/**
 * Parses safe, credential-free `postgres_readonly` Data Connection options from a Postgres inventory URL.
 * Credentials are never copied into Foundry connection configs; Foundry reads them via `secretRef`.
 */
export function connectionOptionsFromInventoryUrl(inventoryUrl, { secretRef } = {}) {
  if (!inventoryUrl) return secretRef ? { secretRef } : undefined;
  const parsed = new URL(inventoryUrl);
  if (parsed.protocol !== 'postgres:' && parsed.protocol !== 'postgresql:') {
    throw new Error(`Unsupported inventory URL protocol: ${parsed.protocol}`);
  }
  const database = parsed.pathname.replace(/^\/+/, '') || 'inventory';
  return {
    host: parsed.hostname,
    port: parsed.port ? Number(parsed.port) : 5432,
    database,
    ...(secretRef ? { secretRef } : {}),
  };
}

/**
 * Returns an SQL executor that connects to the local test-harness Postgres `inventory` database strictly as
 * `inventory_writer`, reading the role password inside the container from `/run/secrets/inventory_writer_password`.
 */
export function inventoryWriter(env) {
  return sql => new Promise((resolve, reject) => {
    const { Id } = env.postgres();
    const child = spawn('docker', [
      'exec', '-i', Id, 'sh', '-eu', '-c',
      'PGPASSWORD=$(cat /run/secrets/inventory_writer_password) exec psql -h 127.0.0.1 -U inventory_writer -d inventory -v ON_ERROR_STOP=1 -qAtX',
    ], { stdio: ['pipe', 'pipe', 'pipe'] });
    let stdout = '', stderr = '';
    child.stdout.setEncoding('utf8').on('data', chunk => { stdout += chunk; });
    child.stderr.setEncoding('utf8').on('data', chunk => { stderr += chunk; });
    child.on('error', reject);
    child.on('close', code => code === 0 ? resolve(stdout) : reject(new Error(`inventory_writer psql failed (exit ${code}): ${redactText(stderr.trim())}`)));
    child.stdin.end(sql);
  });
}

/**
 * Executes an inventory SQL transaction directly against a unified Postgres `inventory` database URL
 * (used when `--inventory-url` / `FOUNDRY_INVENTORY_DATABASE_URL` is configured instead of local Docker exec).
 */
export function postgresUrlInventoryWriter(connectionString) {
  if (typeof connectionString !== 'string' || !connectionString.trim()) {
    throw new Error('Postgres inventory URL must be a non-empty connection string');
  }
  return async sql => {
    const db = new pg.Client({ connectionString });
    try {
      await db.connect();
      const result = await db.query(sql);
      const list = Array.isArray(result) ? result : [result];
      const rows = list.flatMap(entry => entry?.rows ?? []);
      return rows.map(row => {
        const vals = Object.values(row);
        return vals.length === 1 ? String(vals[0] ?? '') : JSON.stringify(row);
      }).join('\n');
    } catch (error) {
      throw new Error(`inventory_writer Postgres query failed: ${redactText(error?.message ?? String(error))}`);
    } finally {
      await db.end().catch(() => {});
    }
  };
}

/** Resolves either a direct Postgres URL writer or a local Compose container inventory writer. */
export function resolveInventoryWriter(opts) {
  if (opts?.inventoryUrl) return postgresUrlInventoryWriter(opts.inventoryUrl);
  if (opts?.env) return inventoryWriter(opts.env);
  if (!opts?.foundryUrl && opts?.project) {
    return inventoryWriter(environment(opts.project, opts.port ?? DEFAULT_LOCAL_PORT));
  }
  return undefined;
}
