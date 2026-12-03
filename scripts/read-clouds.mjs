// Reads what a cloud account holds, through the command line tools you are already signed in to, and
// turns the answers into one reading. A reading is whole or it is not made: any question without an
// answer fails it. Addresses of hosts are never part of a reading.
import { execFile } from 'node:child_process';
import { setTimeout as delay } from 'node:timers/promises';
import { promisify } from 'node:util';

const execute = promisify(execFile);
const DAY_MS = 86_400_000;
const AUDIT_DAYS = { aliyun: 89, gcp: 400 };

// ---- Only questions

const QUESTIONS = {
  gcloud: {
    commands: ['compute instances list', 'compute disks list', 'compute firewall-rules list', 'storage buckets list', 'storage objects list', 'logging read'],
    options: ['--project', '--format', '--freshness'],
  },
  aliyun: {
    commands: ['sts GetCallerIdentity', 'ecs DescribeRegions', 'ecs DescribeInstances', 'ecs DescribeDisks', 'ecs DescribeSecurityGroupAttribute', 'actiontrail LookupEvents', 'ossutil api list-buckets'],
    options: ['--profile', '--region', '--RegionId', '--PageSize', '--PageNumber', '--SecurityGroupId', '--Direction', '--MaxResults', '--NextToken', '--StartTime', '--EndTime',
      '--LookupAttribute.1.Key', '--LookupAttribute.1.Value', '--output-format', '--marker'],
  },
};
export function allowed(program, args) {
  const known = QUESTIONS[program];
  return Boolean(known) && known.commands.some(command => command.split(' ').every((word, n) => args[n] === word))
    && args.filter(arg => arg.startsWith('-')).every(arg => known.options.includes(arg.split('=')[0]));
}
/** Refuses everything but the questions above, so nothing here can change a cloud. */
export const readOnly = run => async (program, args) => {
  if (!allowed(program, args)) throw new Error(`This only reads; refused: ${program} ${args.slice(0, 3).join(' ')}`);
  return run(program, args);
};
const PASSING = /reset by peer|time(d )?out|EOF|refused|unreachable|Throttling|ServiceUnavailable|InternalError/i;
/** A reading asks many questions, and asking again changes nothing. A refusal is an answer, so it is not asked again. */
export const patient = (run, pause = delay) => async (program, args) => {
  for (let attempt = 1; ; attempt += 1) {
    try { return await run(program, args); } catch (error) {
      if (attempt === 3 || !(error.killed || PASSING.test(error.message))) throw error;
      await pause(attempt * 2000);
    }
  }
};
export const commandLine = readOnly(patient(async (program, args) => {
  const { stdout } = await execute(program, args, { maxBuffer: 1 << 28, timeout: 180_000, env: { ...process.env, CLOUDSDK_CORE_DISABLE_PROMPTS: '1' } });
  return JSON.parse(stdout);
}));

// ---- Shared

const iso = value => new Date(value).toISOString();
const last = path => path?.split('/').at(-1);
const given = object => Object.fromEntries(Object.entries(object).filter(([, value]) => value !== undefined));
const several = value => [].concat(value ?? []);
const everyone = sources => sources.includes('0.0.0.0/0') || sources.includes('::/0');
async function each(items, task, limit = 8) {
  const results = new Array(items.length);
  let next = 0;
  await Promise.all(Array.from({ length: Math.min(limit, items.length) }, async () => { while (next < items.length) { const n = next++; results[n] = await task(items[n]); } }));
  return results;
}
/** Events arrive late, so each reading looks back a day further than the one before it. */
const auditFrom = (provider, lastRead) => lastRead ? Date.parse(lastRead) - DAY_MS : Date.now() - AUDIT_DAYS[provider] * DAY_MS;

/** What the audit trail says about each host: the first creation, and the deletion. */
function lifetimes(events) {
  const hosts = new Map();
  for (const { id, kind, at, by, ...about } of events.sort((a, b) => a.at.localeCompare(b.at))) {
    const host = hosts.get(id) ?? { ...given(about) };
    if (kind === 'deleted') Object.assign(host, { deletedAt: at, deletedBy: by });
    else if (!host.createdAt) Object.assign(host, given(about), { createdAt: at, createdBy: by });
    hosts.set(id, host);
  }
  return hosts;
}
/** Hosts the audit trail knows and the cloud no longer lists. */
const formerHosts = (provider, trail, listed) => [...trail].filter(([id]) => !listed.has(id)).map(([id, { title, zone, machineType, createdAt, createdBy, deletedAt, deletedBy }]) =>
  given({ id: `${provider}:${id}`, title, zone, machineType, state: deletedAt ? 'deleted' : 'missing', createdAt, createdBy, deletedAt, deletedBy }));

// ---- Google Cloud

async function readGoogle({ project }, run, lastRead) {
  const id = `gcp:${project}`;
  const ask = (...args) => run('gcloud', [...args, `--project=${project}`, '--format=json']);
  const since = await lastRead(id);
  // Before the hosts: one that is made afterwards is listed, and one that is deleted afterwards is missing until next time.
  const entries = await ask('logging', 'read', `logName="projects/${project}/logs/cloudaudit.googleapis.com%2Factivity" AND protoPayload.methodName=~"compute\\.instances\\.(insert|delete)$"`
    + (since ? ` AND timestamp>="${iso(auditFrom('gcp', since))}"` : ''), `--freshness=${AUDIT_DAYS.gcp}d`);
  const readAt = new Date().toISOString();
  const [instances, disks, rules, buckets] = await Promise.all([
    ask('compute', 'instances', 'list'), ask('compute', 'disks', 'list'), ask('compute', 'firewall-rules', 'list'), ask('storage', 'buckets', 'list'),
  ]);
  const written = await each(buckets, async ({ name }) => {
    const objects = await ask('storage', 'objects', 'list', `gs://${name}/**`).catch(error => { if (/matched no objects/.test(error.message)) return []; throw error; });
    return objects.reduce((latest, { update_time }) => Math.max(latest, Date.parse(update_time)), 0);
  });

  // An operation is written down when it starts and when it ends. Only one that ended well happened.
  const operations = new Map();
  for (const entry of entries) {
    const { id: key, first, last: end } = entry.operation ?? { id: entry.insertId, last: true };
    operations.set(key, { ...operations.get(key), ...(first ? { first: entry } : {}), ...(end ? { end: entry } : {}) });
  }
  const trail = lifetimes([...operations.values()].filter(({ end }) => end && !end.protoPayload.status?.code).map(({ first, end }) => {
    const { protoPayload: p, timestamp } = first ?? end;
    return {
      id: end.resource.labels.instance_id, kind: p.methodName.endsWith('.delete') ? 'deleted' : 'created', at: iso(timestamp), by: p.authenticationInfo.principalEmail?.split('@')[0],
      title: last(p.resourceName), zone: end.resource.labels.zone, machineType: last(p.request?.machineType),
    };
  }));
  const STATES = { RUNNING: 'running', TERMINATED: 'stopped', SUSPENDED: 'stopped' };
  const hosts = instances.map(vm => given({
    id: `gcp:${vm.id}`, title: vm.name, zone: last(vm.zone), machineType: last(vm.machineType), state: STATES[vm.status] ?? 'changing',
    labels: Object.entries(vm.labels ?? {}).map(pair => pair.join('=')).sort(),
    publicAddress: vm.networkInterfaces.some(nic => nic.accessConfigs?.some(access => access.natIP) || nic.ipv6AccessConfigs?.some(access => access.externalIpv6)),
    createdAt: iso(vm.creationTimestamp), createdBy: trail.get(vm.id)?.createdBy,
  }));
  const covers = rule => vm => vm.networkInterfaces.some(nic => nic.network === rule.network)
    && (!rule.targetTags || rule.targetTags.some(tag => vm.tags?.items?.includes(tag)))
    && (!rule.targetServiceAccounts || rule.targetServiceAccounts.some(robot => vm.serviceAccounts?.some(account => account.email === robot)));
  const openPorts = rules.filter(rule => rule.direction === 'INGRESS' && !rule.disabled && rule.allowed).flatMap(rule => {
    const on = instances.filter(covers(rule)).map(vm => `gcp:${vm.id}`);
    const named = [...several(rule.sourceRanges), ...several(rule.sourceTags).map(tag => `tag:${tag}`), ...several(rule.sourceServiceAccounts).map(robot => `account:${robot}`)];
    const sources = named.length ? named : ['0.0.0.0/0'];
    return on.length ? rule.allowed.flatMap(({ IPProtocol: protocol, ports = ['all'] }) => ports.map(port => ({
      id: `${id}:${rule.name}:${protocol}:${port}`, title: `${protocol} ${port} (${rule.name})`, protocol, ports: port, sources, openToEveryone: everyone(sources), hosts: on,
    }))) : [];
  });
  const bySelfLink = new Map(instances.map(vm => [vm.selfLink, vm]));
  const storage = [
    ...disks.map(disk => {
      const users = several(disk.users).map(link => bySelfLink.get(link)).filter(Boolean);
      return {
        id: `gcp:disk:${disk.id}`, title: disk.name, kind: 'disk', location: last(disk.zone ?? disk.region), sizeGb: Number(disk.sizeGb),
        outlivesHost: !users.some(vm => vm.disks.some(attached => attached.source === disk.selfLink && attached.autoDelete)), hosts: users.map(vm => `gcp:${vm.id}`),
      };
    }),
    ...buckets.map((bucket, n) => given({ id: `gcp:bucket:${bucket.name}`, title: bucket.name, kind: 'bucket', location: bucket.location, lastWrittenAt: written[n] ? iso(written[n]) : undefined, hosts: [] })),
  ];
  return { account: { id, title: `Google Cloud ${project}`, provider: 'gcp' }, readAt, hosts, formerHosts: formerHosts('gcp', trail, new Set(instances.map(vm => vm.id))), openPorts, storage };
}

// ---- Alibaba Cloud

async function readAlibaba({ profile, auditRegions }, run, lastRead) {
  const ask = (...args) => run('aliyun', [...args, '--profile', profile]);
  const { AccountId } = await ask('sts', 'GetCallerIdentity');
  const id = `aliyun:${AccountId}`;
  const moment = time => `${new Date(time).toISOString().slice(0, 19)}Z`;
  const from = moment(auditFrom('aliyun', await lastRead(id))), until = moment(Date.now());
  const events = [];
  for (const region of auditRegions) for (const name of ['RunInstances', 'CreateInstance', 'DeleteInstance', 'DeleteInstances']) {
    let token;
    do {
      const page = await ask('actiontrail', 'LookupEvents', '--region', region, '--LookupAttribute.1.Key', 'EventName', '--LookupAttribute.1.Value', name,
        '--StartTime', from, '--EndTime', until, '--MaxResults', '50', ...(token ? ['--NextToken', token] : []));
      events.push(...page.Events);
      token = page.NextToken;
    } while (token);
  }
  // A refused or rehearsed request has an error code.
  const trail = lifetimes(events.filter(event => !event.errorCode).flatMap(event => several(event.referencedResources?.['ACS::ECS::Instance']).map(instance => {
    const asked = event.requestParameters ?? {};
    const deleted = event.eventName.startsWith('Delete');
    return {
      id: instance, kind: deleted ? 'deleted' : 'created', at: iso(event.eventTime), by: event.userIdentity.userName?.split(':')[0] ?? event.userIdentity.type,
      zone: asked.ZoneId ?? event.acsRegion, ...(deleted ? {} : { title: asked.InstanceName, machineType: asked.InstanceType }),
    };
  })));

  const readAt = new Date().toISOString();
  const regions = (await ask('ecs', 'DescribeRegions')).Regions.Region.map(region => region.RegionId);
  const pages = async (what, pick) => (await each(regions, async region => {
    const items = [];
    for (let page = 1; ; page += 1) {
      const answer = await ask('ecs', what, '--RegionId', region, '--PageSize', '100', '--PageNumber', String(page));
      items.push(...pick(answer));
      if (items.length >= answer.TotalCount || !pick(answer).length) return items.map(item => ({ region, ...item }));
    }
  })).flat();
  const instances = await pages('DescribeInstances', answer => answer.Instances.Instance);
  const disks = await pages('DescribeDisks', answer => answer.Disks.Disk);
  const groups = [...new Map(instances.flatMap(vm => vm.SecurityGroupIds.SecurityGroupId.map(group => [group, vm.region])))];
  const rules = (await each(groups, async ([group, region]) => {
    const answer = await ask('ecs', 'DescribeSecurityGroupAttribute', '--RegionId', region, '--SecurityGroupId', group, '--Direction', 'ingress');
    if (answer.NextToken) throw new Error(`The rules of ${group} were not all read`);
    return several(answer.Permissions?.Permission).map(rule => ({ group, ...rule }));
  })).flat();
  const buckets = [];
  for (let marker; ;) {
    const answer = await ask('ossutil', 'api', 'list-buckets', '--output-format', 'json', ...(marker ? ['--marker', marker] : []));
    buckets.push(...several(answer.Buckets?.Bucket));
    if (String(answer.IsTruncated) !== 'true') break;
    if (!(marker = answer.NextMarker)) throw new Error('The buckets were not all read');
  }

  const STATES = { Running: 'running', Stopped: 'stopped' };
  const hosts = instances.map(vm => given({
    id: `aliyun:${vm.InstanceId}`, title: vm.InstanceName || vm.InstanceId, zone: vm.ZoneId, machineType: vm.InstanceType, state: STATES[vm.Status] ?? 'changing',
    labels: several(vm.Tags?.Tag).map(tag => `${tag.TagKey}=${tag.TagValue}`).sort(),
    publicAddress: several(vm.PublicIpAddress?.IpAddress).length > 0 || Boolean(vm.EipAddress?.IpAddress),
    createdAt: iso(vm.CreationTime), createdBy: trail.get(vm.InstanceId)?.createdBy,
  }));
  const openPorts = rules.filter(rule => rule.Policy === 'Accept').map(rule => {
    const protocol = rule.IpProtocol.toLowerCase(), [low, high] = rule.PortRange.split('/');
    const ports = rule.PortRangeListId ? `list:${rule.PortRangeListId}` : low === '-1' ? 'all' : low === high ? low : `${low}-${high}`;
    const source = rule.SourceCidrIp || rule.Ipv6SourceCidrIp || (rule.SourceGroupId && `group:${rule.SourceGroupId}`) || (rule.SourcePrefixListId && `list:${rule.SourcePrefixListId}`);
    return {
      id: `aliyun:${rule.SecurityGroupRuleId}`, title: `${protocol} ${ports} (${rule.group})`, protocol, ports, sources: [source], openToEveryone: everyone([source]),
      hosts: instances.filter(vm => vm.SecurityGroupIds.SecurityGroupId.includes(rule.group)).map(vm => `aliyun:${vm.InstanceId}`),
    };
  });
  const listed = new Set(instances.map(vm => vm.InstanceId));
  const storage = [
    ...disks.map(disk => {
      const attached = [...several(disk.Attachments?.Attachment), ...several(disk.MountInstances?.MountInstance)].map(attachment => attachment.InstanceId);
      const on = [...new Set(attached)].filter(instance => listed.has(instance));
      return {
        id: `aliyun:disk:${disk.DiskId}`, title: disk.DiskName || `${disk.Type} disk ${disk.DiskId}`, kind: 'disk', location: disk.ZoneId, sizeGb: disk.Size,
        outlivesHost: !(on.length && disk.DeleteWithInstance), hosts: on.map(instance => `aliyun:${instance}`),
      };
    }),
    ...buckets.map(bucket => ({ id: `aliyun:bucket:${bucket.Name}`, title: bucket.Name, kind: 'bucket', location: bucket.Region, hosts: [] })),
  ];
  return { account: { id, title: `Alibaba Cloud ${AccountId}`, provider: 'aliyun' }, readAt, hosts, formerHosts: formerHosts('aliyun', trail, listed), openPorts, storage };
}

const READERS = { gcp: readGoogle, aliyun: readAlibaba };
/** One reading of one configured account. `lastRead` says when the account was last read, given its identity. */
export async function readAccount(account, run, lastRead) {
  const reader = READERS[account.provider];
  if (!reader) throw new Error(`Unknown provider: ${account.provider}`);
  return reader(account, run, lastRead);
}
