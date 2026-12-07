// Alibaba Cloud (Aliyun), read strictly through the allowlisted `aliyun` CLI via execFile (ZERO shell execution).
//
// Scope & safety invariants (fail-closed):
// 1. Strictly allowlists `bybit-100usd-paper-tokyo` ONLY.
// 2. Explicitly excludes and rejects `eigos-tokyo-mvp` at query, filter, and post-parse assertion layers.
// 3. Strips ALL network address fields (`PublicIpAddress`, `EipAddress`, `PrimaryIpAddress`, `InnerIpAddress`,
//    `VpcAttributes`, `NetworkInterfaces`, `Ipv6Address`) and routes every emitted string, tag, command log, and
//    error message through shared `redact.mjs` (`redactAllIps` + `assertNoSecrets` + `assertNoIpAddresses`).
import { checkAdapterVersion } from '../resources/catalogue.mjs';
import { assertNoIpAddresses, assertNoSecrets, FORBIDDEN_FIELD_RE, redactAllIps } from './redact.mjs';
import { contractRows, credentialRow, labelsOf, merged, row } from './rows.mjs';

export const ALIYUN_ALLOWED_INSTANCE_NAMES = Object.freeze(['bybit-100usd-paper-tokyo']);
export const ALIYUN_EXCLUDED_INSTANCE_NAMES = Object.freeze(['eigos-tokyo-mvp']);
export const ALIYUN_DEFAULT_REGIONS = Object.freeze(['ap-northeast-1']);

const ALLOWED_SET = new Set(ALIYUN_ALLOWED_INSTANCE_NAMES);
const EXCLUDED_SET = new Set(ALIYUN_EXCLUDED_INSTANCE_NAMES.map(name => name.toLowerCase()));
const IP_TAG_KEY_RE = /^(?:public|private|eip|inner|primary|nat|vpc)?[_-]?ip(?:v[46])?(?:[_-]?addr(?:ess)?)?$/i;
const ACCOUNT_ID_RE = /^[A-Za-z0-9._-]{1,64}$/;
const VERSION_RE = /\b(\d+\.\d+\.\d+)\b/;

export const ALIYUN = {
  program: 'aliyun',
  read: [
    ['version'],
    ['sts', 'GetCallerIdentity', '--region', '{aliyunregion}'],
    ['ecs', 'DescribeInstances', '--RegionId', '{aliyunregion}', '--InstanceName', '{instancename}', '--PageSize', '50'],
  ],
};

const STATE_MAP = {
  Running: 'running',
  Stopped: 'stopped',
  Starting: 'starting',
  Stopping: 'stopping',
  Pending: 'pending',
};

const regionRow = (code, zone, at) => row('CloudRegion', 'regionId', `aliyun:${zone ?? code}`, {
  title: zone ?? code, providerRef: 'aliyun', regionCode: code, availabilityZone: zone, lastObservedAt: at,
});

export function parseAliyunVersion(stdout) {
  return VERSION_RE.exec(String(stdout ?? ''))?.[1];
}

/** Validates caller-supplied instance names before any CLI command runs (strict allowlist + explicit exclusion). */
export function assertAllowedInstanceNames(names) {
  if (!Array.isArray(names) || names.length === 0) {
    throw new Error('Aliyun discovery requires at least one allowlisted instance name');
  }
  const normalized = [];
  for (const raw of names) {
    const name = String(raw ?? '').trim();
    if (!name) throw new Error('Aliyun instance name must be non-empty');
    if (EXCLUDED_SET.has(name.toLowerCase())) {
      throw new Error(`Aliyun instance "${name}" is explicitly excluded from Monday discovery`);
    }
    if (!ALLOWED_SET.has(name)) {
      throw new Error(`Aliyun instance "${name}" is not on the Monday allowlist (${ALIYUN_ALLOWED_INSTANCE_NAMES.join(', ')})`);
    }
    normalized.push(name);
  }
  return [...new Set(normalized)];
}

/** Filters raw ECS DescribeInstances items strictly to allowlisted instances and drops any excluded instances. */
export function filterAliyunInstances(rawInstances = []) {
  const list = Array.isArray(rawInstances) ? rawInstances : [];
  return list.filter(item => {
    const name = typeof item?.InstanceName === 'string' ? item.InstanceName.trim() : '';
    if (!name) return false;
    if (EXCLUDED_SET.has(name.toLowerCase())) return false;
    return ALLOWED_SET.has(name);
  });
}

function sanitizeAliyunTags(tagsNode) {
  const rawTags = Array.isArray(tagsNode) ? tagsNode : (Array.isArray(tagsNode?.Tag) ? tagsNode.Tag : []);
  const out = {};
  for (const entry of rawTags) {
    const key = String(entry?.TagKey ?? entry?.Key ?? '').trim();
    const val = String(entry?.TagValue ?? entry?.Value ?? '').trim();
    if (!key || !val) continue;
    if (FORBIDDEN_FIELD_RE.test(key) || IP_TAG_KEY_RE.test(key)) continue;
    // Never allow an excluded instance name to leak through a tag value either.
    if (ALIYUN_EXCLUDED_INSTANCE_NAMES.some(ex => key.toLowerCase().includes(ex) || val.toLowerCase().includes(ex))) continue;
    out[redactAllIps(key)] = redactAllIps(val);
  }
  return out;
}

/** Post-parse fail-closed assertion ensuring zero excluded instances, zero non-allowlisted instances, and zero IPs/secrets. */
function assertAliyunRowsSafe(rows) {
  const serialized = JSON.stringify(rows);
  const lower = serialized.toLowerCase();
  for (const excluded of ALIYUN_EXCLUDED_INSTANCE_NAMES) {
    if (lower.includes(excluded.toLowerCase())) {
      throw new Error(`Aliyun fail-closed exclusion violation: "${excluded}" appeared in emitted rows`);
    }
  }
  for (const item of rows) {
    if (item.kind === 'InfrastructureResource' || item.kind === 'ComputeInstance') {
      const title = item.properties?.title;
      if (!ALLOWED_SET.has(title)) {
        throw new Error(`Aliyun allowlist violation: emitted ${item.kind} with non-allowlisted title "${title}"`);
      }
    }
  }
  assertNoSecrets(rows, 'aliyun catalogue rows');
  assertNoIpAddresses(rows, 'aliyun catalogue rows');
}

/**
 * Converts read-only Alibaba Cloud CLI responses into MondayV2 catalogue rows.
 * Raw network address fields (`PublicIpAddress`, `EipAddress`, `PrimaryIpAddress`, `InnerIpAddress`,
 * `VpcAttributes`, `NetworkInterfaces`, `Ipv6Address`) are never copied and all outputs are redacted & asserted.
 */
export function aliyunRows({ at, version, identity, regions = ALIYUN_DEFAULT_REGIONS, instances = [], understood = true }) {
  const accountId = String(identity?.AccountId ?? '').trim();
  if (!accountId || !ACCOUNT_ID_RE.test(accountId) || accountId.includes('@')) {
    throw new Error('Aliyun discovery requires a valid numeric/slug AccountId from sts GetCallerIdentity');
  }
  const account = `aliyun:${accountId}`;
  const regionList = [...new Set((regions.length ? regions : ALIYUN_DEFAULT_REGIONS).map(r => String(r).trim()).filter(Boolean))].sort();
  const rows = [
    row('CloudAccount', 'accountRef', account, {
      title: `Alibaba Cloud account ${accountId}`,
      providerRef: 'aliyun',
      nativeAccountId: accountId,
      status: 'active',
      lastVerifiedAt: at,
    }),
  ];

  const credentialBindings = [];
  for (const code of regionList) {
    const scope = `${account}:${code}`;
    rows.push(
      row('CloudScope', 'scopeId', scope, {
        title: `Alibaba Cloud ${code}`,
        nativeScopeId: code,
        kind: 'aliyun_resource_group',
        accountRef: account,
        lifecycleStatus: 'active',
      }),
      regionRow(code, undefined, at),
      row('ComputePool', 'poolRef', `${scope}:ecs`, {
        title: `Alibaba Cloud ECS in ${code}`,
        schedulerType: 'ecs',
        scopeRef: scope,
        availability: 'unknown',
      }),
      credentialRow('aliyun', scope, ['sts:GetCallerIdentity', 'ecs:DescribeInstances']),
    );
    credentialBindings.push(`${scope}:aliyun`);
  }

  const permitted = filterAliyunInstances(instances);
  for (const vm of permitted) {
    const instanceId = String(vm.InstanceId ?? '').trim();
    const instanceName = String(vm.InstanceName ?? '').trim();
    if (!instanceId || !ALLOWED_SET.has(instanceName)) continue;
    const region = String(vm.RegionId ?? regionList[0] ?? 'ap-northeast-1').trim();
    const zone = typeof vm.ZoneId === 'string' && vm.ZoneId.trim() ? vm.ZoneId.trim() : undefined;
    const scope = `${account}:${region}`;
    const key = `${scope}:instances/${instanceId}`;
    const tags = labelsOf(sanitizeAliyunTags(vm.Tags));
    const hardware = [
      vm.InstanceType ? redactAllIps(vm.InstanceType) : undefined,
      typeof vm.Cpu === 'number' ? `${vm.Cpu} vCPU` : undefined,
      typeof vm.Memory === 'number' ? `${vm.Memory} MiB` : undefined,
      vm.InstanceChargeType ? redactAllIps(vm.InstanceChargeType) : undefined,
    ].filter(Boolean).join(', ');
    const observedState = STATE_MAP[vm.Status] ?? (typeof vm.Status === 'string' && vm.Status.trim() ? vm.Status.trim().toLowerCase() : 'unknown');

    rows.push(
      regionRow(region, undefined, at),
      ...(zone ? [regionRow(region, zone, at)] : []),
      row('InfrastructureResource', 'resourceId', key, {
        title: instanceName,
        nativeResourceId: `ecs/${region}/instances/${instanceId}`,
        kind: 'ecs_instance',
        providerRef: 'aliyun',
        scopeRef: scope,
        regionRef: `aliyun:${zone ?? region}`,
        observedState,
        observedAt: at,
        tags,
      }),
      row('ComputeInstance', 'instanceRef', key, {
        title: instanceName,
        nativeId: instanceId,
        poolRef: `${scope}:ecs`,
        hardware: hardware || undefined,
        runtimeStatus: typeof vm.Status === 'string' && vm.Status.trim() ? vm.Status.trim() : 'unknown',
        health: 'unknown',
        lastObservedAt: at,
      }),
    );
  }

  rows.push(...contractRows('aliyun', {
    version,
    at,
    understood,
    allowed: ALIYUN.read,
    credentialBindingRefs: credentialBindings,
  }));

  const result = merged(rows);
  assertAliyunRowsSafe(result);
  return result;
}

/**
 * Runs strictly read-only allowlisted `aliyun` CLI commands for the configured regions and allowlisted
 * instance names (`bybit-100usd-paper-tokyo` only; `eigos-tokyo-mvp` is rejected fail-closed).
 */
export async function discoverAliyun({
  run,
  regions = ALIYUN_DEFAULT_REGIONS,
  instanceNames = ALIYUN_ALLOWED_INSTANCE_NAMES,
  at = new Date().toISOString(),
}) {
  const allowedNames = assertAllowedInstanceNames(instanceNames);
  const regionList = [...new Set((regions.length ? regions : ALIYUN_DEFAULT_REGIONS).map(r => String(r).trim()).filter(Boolean))].sort();
  const commands = [];
  let parsed = true;

  const execCommand = async (args, { parseJson = true, required = true } = {}) => {
    const result = await run(args);
    commands.push({ command: redactAllIps(result.command), exitCode: result.exitCode, sha256: result.sha256 });
    if (result.exitCode === 0) {
      if (!parseJson) return result.stdout;
      try {
        return JSON.parse(result.stdout || 'null');
      } catch {
        parsed = false;
      }
    }
    if (required) {
      const detail = redactAllIps(result.stderr.trim().split('\n').at(-1) ?? '');
      throw new Error(`${redactAllIps(result.command)} failed (exit ${result.exitCode}): ${detail}`);
    }
    return undefined;
  };

  const versionOut = await execCommand(['version'], { parseJson: false, required: true });
  const version = parseAliyunVersion(versionOut);
  if (!version) parsed = false;

  const identity = await execCommand(['sts', 'GetCallerIdentity', '--region', regionList[0]], { parseJson: true, required: true });
  if (!identity || typeof identity !== 'object') {
    throw new Error('aliyun sts GetCallerIdentity returned invalid JSON');
  }

  const collectedInstances = [];
  for (const region of regionList) {
    for (const instanceName of allowedNames) {
      const response = await execCommand(
        ['ecs', 'DescribeInstances', '--RegionId', region, '--InstanceName', instanceName, '--PageSize', '50'],
        { parseJson: true, required: false },
      );
      if (!response) continue;
      const pageItems = response?.Instances?.Instance;
      if (!Array.isArray(pageItems)) {
        parsed = false;
        continue;
      }
      collectedInstances.push(...pageItems);
    }
  }

  const complete = parsed && commands.every(c => c.exitCode === 0);
  const versionCheck = checkAdapterVersion('aliyun', version);
  const warnings = versionCheck.warning ? [versionCheck.warning] : (versionCheck.reason ? [versionCheck.reason] : []);
  const rows = aliyunRows({
    at,
    version,
    identity,
    regions: regionList,
    instances: collectedInstances,
    understood: complete,
  });

  return {
    provider: 'aliyun',
    scope: `aliyun regions ${regionList.join(', ')} (${allowedNames.join(', ')})`,
    adapter: `aliyun:aliyun-cli/${version ?? 'unknown'}`,
    at,
    rows,
    commands,
    complete,
    versionCheck,
    warnings,
  };
}
