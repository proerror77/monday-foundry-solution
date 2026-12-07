// Google Cloud, read through gcloud. What gcloud prints holds addresses, instance metadata and the emails of members;
// only the fields named below leave this module, and no output is ever kept.
//
// The account of a project is the Cloud Billing account that pays for it: a project in no organization has no other
// account above it, and billing is what the provider holds the money against. Keys follow provider:account:scope:native.
import { checkAdapterVersion } from '../resources/catalogue.mjs';
import { assertNoSecrets, FORBIDDEN_FIELD_RE, redactText } from './redact.mjs';
import { contractRows, credentialRow, labelsOf, merged, row, tail } from './rows.mjs';

const sanitizeLabels = labels => Object.fromEntries(
  Object.entries(labels ?? {})
    .filter(([k]) => !FORBIDDEN_FIELD_RE.test(k))
    .map(([k, v]) => [redactText(k), redactText(v)]),
);

const json = '--format=json';
export const GCLOUD = {
  program: 'gcloud',
  read: [
    ['version', json],
    ['auth', 'list', '--filter=status:ACTIVE', json],
    ['projects', 'describe', '{project}', json],
    ['billing', 'projects', 'describe', '{project}', json],
    ['billing', 'accounts', 'describe', '{billing}', json],
    ['projects', 'get-iam-policy', '{project}', json],
    ['compute', 'instances', 'list', '--project={project}', json],
    ['storage', 'buckets', 'list', '--project={project}', json],
    ['compute', 'regions', 'describe', '{region}', '--project={project}', json],
    ['compute', 'project-info', 'describe', '--project={project}', json],
    ['compute', 'accelerator-types', 'list', '--project={project}', '--filter=zone:({zones})', json],
  ],
};

const LIFECYCLE = { ACTIVE: 'active', DELETE_REQUESTED: 'deleting', DELETE_IN_PROGRESS: 'deleting' };
const unitOf = metric => /_GB$/.test(metric) ? 'GB' : /_TB$/.test(metric) ? 'TB' : /_MBPS$/.test(metric) ? 'Mbps' : 'count';
const regionOf = zone => zone.replace(/-[a-z]$/, '');
const room = quota => quota && Math.max(0, quota.limit - quota.usage);
const least = values => values.some(v => v !== undefined) ? Math.min(...values.filter(v => v !== undefined)) : undefined;
/** The regional quota of a GPU type, by the name Compute Engine gives it. A type whose quota is not found has none known. */
const gpuMetric = name => `NVIDIA_${name.replace(/^nvidia-(tesla-)?/, '').toUpperCase().replaceAll('-', '_')}_GPUS`;

const regionRow = (code, zone, at) => row('CloudRegion', 'regionId', `gcp:${zone ?? code}`, {
  title: zone ?? code, providerRef: 'gcp', regionCode: code, availabilityZone: zone, lastObservedAt: at,
});

/** The catalogue rows of one project, from what gcloud printed. */
export function gcpRows({ at, version, active, project, billing, billingAccount, iam, instances = [], buckets = [], regions = [], projectInfo, understood = Boolean(iam && billingAccount) }) {
  const billingId = /^billingAccounts\/(.+)$/.exec(billing?.billingAccountName ?? '')?.[1];
  if (!billing?.billingEnabled || !billingId) {
    throw new Error(`Project ${project?.projectId} has no billing account; the catalogue keys Google Cloud resources by the billing account that pays for them`);
  }
  const account = `gcp:${billingId}`, scope = `${account}:${project.projectId}`;
  const sdk = version?.['Google Cloud SDK'];
  const rows = [
    row('CloudAccount', 'accountRef', account, {
      title: billingAccount?.displayName ? redactText(billingAccount.displayName) : 'Google Cloud billing account', providerRef: 'gcp', nativeAccountId: `billingAccounts/${billingId}`,
      billingScopeRef: `billingAccounts/${billingId}`, status: billingAccount?.open === true ? 'active' : billingAccount?.open === false ? 'closed' : 'unknown',
      lastVerifiedAt: at,
    }),
    row('CloudScope', 'scopeId', scope, {
      title: redactText(project.name ?? project.projectId), nativeScopeId: project.projectId, kind: 'gcp_project', accountRef: account,
      lifecycleStatus: LIFECYCLE[project.lifecycleState] ?? 'unknown',
    }),
  ];

  const global = new Map((projectInfo?.quotas ?? []).map(q => [q.metric, q]));
  for (const q of global.values()) {
    rows.push(row('ResourceQuota', 'quotaId', `${scope}:global/${q.metric}`, {
      title: `${q.metric} in all regions`, scopeRef: scope, resourceKind: q.metric, limit: q.limit, unit: unitOf(q.metric), used: q.usage, observedAt: at,
    }));
  }
  for (const { describe, accelerators = [] } of regions) {
    const code = describe.name;
    rows.push(regionRow(code, undefined, at), ...(describe.zones ?? []).map(z => regionRow(code, tail(z), at)));
    const regional = new Map((describe.quotas ?? []).map(q => [q.metric, q]));
    for (const q of regional.values()) {
      rows.push(row('ResourceQuota', 'quotaId', `${scope}:${code}/${q.metric}`, {
        title: `${q.metric} in ${code}`, scopeRef: scope, resourceKind: q.metric, limit: q.limit, unit: unitOf(q.metric), used: q.usage, observedAt: at,
      }));
    }
    // Room in a quota is not stock. A pool with no room is unavailable; one with room stays unknown until an allocation shows it.
    const cpus = [regional.get('CPUS'), global.get('CPUS_ALL_REGIONS')];
    const cpuRoom = least(cpus.map(room));
    rows.push(row('ComputePool', 'poolRef', `${scope}:${code}/cpu`, {
      title: `Compute Engine CPUs in ${code}`, schedulerType: 'gce', scopeRef: scope, quota: least(cpus.map(q => q?.limit)), capacity: cpuRoom,
      availability: cpuRoom === 0 ? 'unavailable' : 'unknown',
    }));
    for (const name of [...new Set(accelerators.map(a => a.name))].sort()) {
      const type = accelerators.find(a => a.name === name);
      const gpu = name.startsWith('nvidia-');
      const own = gpu ? regional.get(gpuMetric(name)) : undefined, all = gpu ? global.get('GPUS_ALL_REGIONS') : undefined;
      const known = own ? [own, all] : room(all) === 0 ? [all] : [];
      const gpuRoom = least(known.map(room));
      rows.push(row('ComputePool', 'poolRef', `${scope}:${code}/${name}`, {
        title: `Compute Engine ${redactText(type.description ?? name)} in ${code}`, schedulerType: 'gce', scopeRef: scope, gpuModel: gpu ? name : undefined,
        quota: least(known.map(q => q?.limit)), capacity: gpuRoom, availability: gpuRoom === 0 ? 'unavailable' : 'unknown',
      }));
    }
  }

  for (const vm of instances) {
    const zone = tail(vm.zone), code = regionOf(zone);
    const key = `${scope}:instances/${vm.id}`;
    const accelerators = (vm.guestAccelerators ?? []).map(a => `${a.acceleratorCount} × ${tail(a.acceleratorType)}`);
    rows.push(regionRow(code, undefined, at), regionRow(code, zone, at));
    rows.push(row('InfrastructureResource', 'resourceId', key, {
      title: redactText(vm.name), nativeResourceId: `projects/${project.projectId}/zones/${zone}/instances/${vm.name}`, kind: 'gce_instance', providerRef: 'gcp',
      scopeRef: scope, regionRef: `gcp:${zone}`, observedState: String(vm.status ?? '').toLowerCase() || undefined, observedAt: at, tags: labelsOf(sanitizeLabels(vm.labels)),
    }));
    rows.push(row('ComputeInstance', 'instanceRef', key, {
      title: redactText(vm.name), nativeId: vm.id, poolRef: `${scope}:${code}/cpu`,
      hardware: [tail(vm.machineType), vm.scheduling?.provisioningModel, ...accelerators].filter(Boolean).join(', '),
      runtimeStatus: vm.status, health: 'unknown', lastObservedAt: at,
    }));
  }
  for (const bucket of buckets) {
    const code = String(bucket.location ?? '').toLowerCase();
    if (code) rows.push(regionRow(code, undefined, at));
    rows.push(row('StorageResource', 'storageId', `${scope}:buckets/${bucket.name}`, {
      title: bucket.name, nativeId: `gs://${bucket.name}`, kind: 'gcs', scopeRef: scope, regionRef: code ? `gcp:${code}` : undefined,
      accessBindingRef: `${scope}:gcloud`,
    }));
  }

  // Only the roles of the account gcloud acts as. Nobody else's membership leaves this function.
  const me = active?.[0]?.account;
  const roles = iam && me ? (iam.bindings ?? []).filter(b => (b.members ?? []).includes(`user:${me}`)).map(b => b.role).sort() : undefined;
  rows.push(credentialRow('gcp', scope, roles));
  rows.push(...contractRows('gcp', { version: sdk, at, understood, allowed: GCLOUD.read, credentialBindingRefs: [`${scope}:gcloud`] }));
  const result = merged(rows);
  assertNoSecrets(result, 'gcp catalogue rows');
  return result;
}

/**
 * Runs the read commands for one project and the regions asked for, plus every region it has a machine in. A command
 * that fails leaves its part out and the run incomplete; a required one stops discovery before any row is made.
 */
export async function discoverGcp({ run, project, regions: asked = [], at = new Date().toISOString() }) {
  const commands = [];
  let parsed = true;
  const read = async (args, required = true) => {
    const result = await run(args);
    commands.push({ command: redactText(result.command), exitCode: result.exitCode, sha256: result.sha256 });
    if (result.exitCode === 0) {
      try { return JSON.parse(result.stdout || 'null'); } catch { parsed = false; }
    }
    if (required) {
      const detail = redactText(result.stderr.trim().split('\n').at(-1) ?? '');
      throw new Error(`${redactText(result.command)} failed (exit ${result.exitCode}): ${detail}`);
    }
    return undefined;
  };
  const version = await read(['version', json]);
  const active = await read(['auth', 'list', '--filter=status:ACTIVE', json]);
  const described = await read(['projects', 'describe', project, json]);
  const billing = await read(['billing', 'projects', 'describe', project, json]);
  const billingId = /^billingAccounts\/(.+)$/.exec(billing?.billingAccountName ?? '')?.[1];
  const billingAccount = billingId ? await read(['billing', 'accounts', 'describe', billingId, json], false) : undefined;
  const iam = await read(['projects', 'get-iam-policy', project, json], false);
  const instances = await read(['compute', 'instances', 'list', `--project=${project}`, json], false);
  const buckets = await read(['storage', 'buckets', 'list', `--project=${project}`, json], false);
  const projectInfo = await read(['compute', 'project-info', 'describe', `--project=${project}`, json], false);
  const codes = [...new Set([...asked, ...(instances ?? []).map(vm => regionOf(tail(vm.zone)))])].sort();
  const regions = [];
  for (const code of codes) {
    const describe = await read(['compute', 'regions', 'describe', code, `--project=${project}`, json], false);
    if (!describe) continue;
    const zones = (describe.zones ?? []).map(tail).sort().join(' ');
    const accelerators = zones ? await read(['compute', 'accelerator-types', 'list', `--project=${project}`, `--filter=zone:(${zones})`, json], false) : [];
    regions.push({ describe, accelerators: accelerators ?? [] });
  }
  const complete = parsed && commands.every(c => c.exitCode === 0);
  const sdk = version?.['Google Cloud SDK'];
  const versionCheck = checkAdapterVersion('gcp', sdk);
  const warnings = versionCheck.warning ? [versionCheck.warning] : (versionCheck.reason ? [versionCheck.reason] : []);
  const rows = gcpRows({ at, version, active, project: described, billing, billingAccount, iam, instances: instances ?? [], buckets: buckets ?? [], regions, projectInfo, understood: complete });
  return { provider: 'gcp', scope: `gcp project ${project}`, adapter: `gcp:gcloud/${sdk ?? 'unknown'}`, at, rows, commands, complete, versionCheck, warnings };
}
