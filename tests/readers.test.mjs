// The readers turn what the clouds answer into one reading. Every answer below is invented; addresses
// come from the ranges reserved for examples.
import assert from 'node:assert/strict';
import { mkdtempSync, readFileSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { Ontology, validator } from '@mdn-foundry/engine/packages/ontology/model.js';
import { document } from '../src/ontology.mjs';
import { register } from '../src/implementation.mjs';
import { configuredClouds } from '../scripts/environment.mjs';
import { print } from '../scripts/panorama.mjs';
import { allowed, patient, readAccount, readOnly } from '../scripts/read-clouds.mjs';

const contract = validator(new Ontology(document).actions.get('RecordCloudReading').parameters);
/** A reading the Ontology would take: the right shape, and whole. */
const accepted = async reading => {
  contract.parse(reading);
  assert.equal(await register().handlers.get('CloudReadingIsWhole')(reading, { objects: { readBatch: async () => [] } }), true);
  return reading;
};
/** A cloud that answers what it was told to, records what it was asked, and knows nothing else. */
const cloud = answers => {
  const asked = [];
  const run = async (program, args) => {
    const line = [program, ...args].join(' ');
    asked.push(line);
    const found = Object.entries(answers).find(([start]) => line.startsWith(start) || (start.startsWith('/') && new RegExp(start.slice(1, -1)).test(line)));
    if (!found) throw new Error(`unexpected question: ${line}`);
    const answer = typeof found[1] === 'function' ? found[1](line) : found[1];
    if (answer instanceof Error) throw answer;
    return structuredClone(answer);
  };
  return { asked, run };
};
const never = async () => undefined;

// ---- Google Cloud
const at = 'https://www.googleapis.com/compute/v1/projects/example';
const vm = (id, name, over) => ({
  id, name, status: 'RUNNING', zone: `${at}/zones/z-a`, machineType: `${at}/zones/z-a/machineTypes/e2-medium`, selfLink: `${at}/zones/z-a/instances/${name}`,
  creationTimestamp: '2026-01-01T01:00:00.500-08:00', tags: { fingerprint: 'x' }, serviceAccounts: [{ email: 'robot@example.invalid' }],
  networkInterfaces: [{ network: `${at}/global/networks/default`, accessConfigs: [{ name: 'External NAT' }] }], disks: [], ...over,
});
const firewall = (name, over) => ({ name, direction: 'INGRESS', disabled: false, priority: 1000, network: `${at}/global/networks/default`, sourceRanges: ['0.0.0.0/0'], allowed: [{ IPProtocol: 'tcp', ports: ['22'] }], ...over });
const audit = (method, id, name, when, over = {}) => ['first', 'last'].map(step => ({
  timestamp: new Date(Date.parse(when) + (step === 'last' ? 9000 : 0)).toISOString(), severity: 'NOTICE', operation: { id: `op-${method}-${id}`, [step]: true },
  resource: { labels: { instance_id: id, zone: 'z-a', project_id: 'example' } },
  protoPayload: {
    methodName: `v1.compute.instances.${method}`, resourceName: `projects/example/zones/z-a/instances/${name}`, authenticationInfo: { principalEmail: 'someone@example.invalid' },
    ...(step === 'first' && method === 'insert' ? { request: { machineType: `${at}/zones/z-a/machineTypes/e2-standard-16` } } : {}),
    ...(step === 'last' ? { status: over.status ?? {} } : {}),
  },
}));
const google = over => cloud({
  'gcloud logging read': [], 'gcloud compute instances list': [], 'gcloud compute disks list': [], 'gcloud compute firewall-rules list': [],
  'gcloud storage buckets list': [], ...over,
});
const readGoogle = (world, lastRead = never) => readAccount({ provider: 'gcp', project: 'example' }, world.run, lastRead);

test('gcp: hosts, with what the cloud says they are for and whether they have a public address', async () => {
  const world = google({ 'gcloud compute instances list': [
    vm('1', 'worker', { labels: { role: 'collector', env: 'test' }, networkInterfaces: [{ network: `${at}/global/networks/default`, accessConfigs: [{ natIP: '203.0.113.9' }] }] }),
    vm('2', 'lab', { status: 'TERMINATED' }), vm('3', 'starting', { status: 'STAGING' }), vm('4', 'asleep', { status: 'SUSPENDED' }),
    vm('5', 'six', { networkInterfaces: [{ network: `${at}/global/networks/default`, ipv6AccessConfigs: [{ externalIpv6: '2001:db8::9' }] }] }),
    vm('7', 'six-released', { networkInterfaces: [{ network: `${at}/global/networks/default`, ipv6AccessConfigs: [{ name: 'external-ipv6' }] }] }),
    vm('6', 'inner-six', { networkInterfaces: [{ network: `${at}/global/networks/default`, ipv6AccessType: 'INTERNAL', ipv6Address: 'fd00::9' }] }),
  ] });
  const reading = await accepted(await readGoogle(world));
  assert.deepEqual(reading.account, { id: 'gcp:example', title: 'Google Cloud example', provider: 'gcp' });
  assert.deepEqual(reading.hosts[0], { id: 'gcp:1', title: 'worker', zone: 'z-a', machineType: 'e2-medium', state: 'running', labels: ['env=test', 'role=collector'], publicAddress: true, createdAt: '2026-01-01T09:00:00.500Z' });
  assert.deepEqual(reading.hosts.map(h => [h.state, h.publicAddress]), [['running', true], ['stopped', false], ['changing', false], ['stopped', false], ['running', true], ['running', false], ['running', false]]);
  assert.ok(!/203\.0\.113\.9|2001:db8|fd00/.test(JSON.stringify(reading)), 'an address is never recorded');
});

test('gcp: the audit trail says who made and deleted hosts, also those that came and went unseen', async () => {
  const world = google({
    'gcloud compute instances list': [vm('1', 'worker')],
    'gcloud logging read': [
      ...audit('delete', '2', 'short-lived', '2026-01-02T00:20:00Z'), ...audit('insert', '2', 'short-lived', '2026-01-02T00:00:00Z'),
      ...audit('insert', '1', 'worker', '2026-01-01T09:00:00Z'), ...audit('delete', '3', 'older', '2026-01-03T00:00:00Z'),
      ...audit('insert', '4', 'vanished', '2026-01-03T00:00:00Z'), ...audit('insert', '5', 'refused', '2026-01-03T00:00:00Z', { status: { code: 8, message: 'QUOTA_EXCEEDED' } }),
      ...audit('delete', '1', 'worker', '2026-01-04T00:00:00Z', { status: { code: 9, message: 'protected' } }),
      audit('insert', '6', 'under-way', '2026-01-04T00:00:00Z')[0],
    ],
  });
  const reading = await accepted(await readGoogle(world));
  assert.deepEqual(reading.hosts.map(h => [h.id, h.createdBy]), [['gcp:1', 'someone']]);
  assert.deepEqual(reading.formerHosts, [
    { id: 'gcp:2', title: 'short-lived', zone: 'z-a', machineType: 'e2-standard-16', state: 'deleted', createdAt: '2026-01-02T00:00:00.000Z', createdBy: 'someone', deletedAt: '2026-01-02T00:20:00.000Z', deletedBy: 'someone' },
    { id: 'gcp:3', title: 'older', zone: 'z-a', state: 'deleted', deletedAt: '2026-01-03T00:00:00.000Z', deletedBy: 'someone' },
    { id: 'gcp:4', title: 'vanished', zone: 'z-a', machineType: 'e2-standard-16', state: 'missing', createdAt: '2026-01-03T00:00:00.000Z', createdBy: 'someone' },
  ], 'what failed, or has not finished, did not happen');
});

test('gcp: an audit entry that is written once, or that names nobody, still counts', async () => {
  const [, once] = audit('delete', '7', 'once', '2026-01-05T00:00:00Z');
  delete once.operation; once.insertId = 'x'; once.protoPayload.authenticationInfo = {};
  const refused = structuredClone(once);
  Object.assign(refused, { insertId: 'y', resource: { labels: { instance_id: '8', zone: 'z-a' } } }); refused.protoPayload.status = { code: 7 };
  const { formerHosts } = await accepted(await readGoogle(google({ 'gcloud logging read': [once, refused] })));
  assert.deepEqual(formerHosts, [{ id: 'gcp:7', title: 'once', zone: 'z-a', state: 'deleted', deletedAt: '2026-01-05T00:00:09.000Z' }]);
});

test('gcp: the audit trail is read before the hosts, and from a day before the last reading', async () => {
  const world = google({});
  const before = Date.now();
  const reading = await readGoogle(world, async id => { assert.equal(id, 'gcp:example'); return '2026-03-10T12:00:00.000Z'; });
  assert.match(world.asked[0], /^gcloud logging read .*timestamp>="2026-03-09T12:00:00.000Z"/);
  assert.ok(Date.parse(reading.readAt) >= before && Date.parse(reading.readAt) <= Date.now());
  const first = google({});
  await readGoogle(first);
  assert.doesNotMatch(first.asked[0], /timestamp/, 'the first time, everything that is kept');
  assert.match(first.asked[0], /--freshness=400d/);
});

test('gcp: what a firewall rule lets in, on the hosts it covers', async () => {
  const world = google({
    'gcloud compute instances list': [vm('1', 'worker', { tags: { items: ['web'] } }), vm('2', 'elsewhere', { networkInterfaces: [{ network: `${at}/global/networks/other` }] })],
    'gcloud compute firewall-rules list': [
      firewall('ssh'), firewall('ranges', { allowed: [{ IPProtocol: 'tcp', ports: ['80', '8000-8080'] }, { IPProtocol: 'icmp' }], sourceRanges: ['192.0.2.0/24', '198.51.100.7/32'] }),
      firewall('tagged', { targetTags: ['web'], sourceRanges: undefined, sourceTags: ['proxy'] }), firewall('other-tag', { targetTags: ['db'] }),
      firewall('robot', { targetServiceAccounts: ['robot@example.invalid'], sourceRanges: ['::/0'], allowed: [{ IPProtocol: 'all' }] }), firewall('other-robot', { targetServiceAccounts: ['x@example.invalid'] }),
      firewall('off', { disabled: true }), firewall('out', { direction: 'EGRESS' }), firewall('deny', { allowed: undefined, denied: [{ IPProtocol: 'tcp' }] }), firewall('nowhere', { network: `${at}/global/networks/empty` }),
    ],
  });
  const { openPorts } = await accepted(await readGoogle(world));
  assert.deepEqual(openPorts.map(p => [p.id.replace('gcp:example:', ''), p.protocol, p.ports, p.sources, p.openToEveryone, p.hosts]), [
    ['ssh:tcp:22', 'tcp', '22', ['0.0.0.0/0'], true, ['gcp:1']],
    ['ranges:tcp:80', 'tcp', '80', ['192.0.2.0/24', '198.51.100.7/32'], false, ['gcp:1']],
    ['ranges:tcp:8000-8080', 'tcp', '8000-8080', ['192.0.2.0/24', '198.51.100.7/32'], false, ['gcp:1']],
    ['ranges:icmp:all', 'icmp', 'all', ['192.0.2.0/24', '198.51.100.7/32'], false, ['gcp:1']],
    ['tagged:tcp:22', 'tcp', '22', ['tag:proxy'], false, ['gcp:1']],
    ['robot:all:all', 'all', 'all', ['::/0'], true, ['gcp:1']],
  ]);
});

test('gcp: disks and buckets, and when a bucket was last written to', async () => {
  const boot = `${at}/zones/z-a/disks/worker`, data = `${at}/zones/z-a/disks/data`;
  const world = google({
    'gcloud compute instances list': [vm('1', 'worker', { disks: [{ source: boot, autoDelete: true }, { source: data, autoDelete: false }] })],
    'gcloud compute disks list': [
      { id: '10', name: 'worker', sizeGb: '20', zone: `${at}/zones/z-a`, selfLink: boot, users: [`${at}/zones/z-a/instances/worker`] },
      { id: '11', name: 'data', sizeGb: '500', zone: `${at}/zones/z-a`, selfLink: data, users: [`${at}/zones/z-a/instances/worker`] },
      { id: '12', name: 'loose', sizeGb: '5', region: `${at}/regions/r`, selfLink: `${at}/regions/r/disks/loose` },
    ],
    'gcloud storage buckets list': [{ name: 'market', location: 'US' }, { name: 'empty', location: 'ASIA' }],
    'gcloud storage objects list gs://market/**': [{ update_time: '2026-01-01T00:00:00+0000' }, { update_time: '2026-01-03T02:00:00+0000' }, { update_time: '2026-01-02T00:00:00+0000' }],
    'gcloud storage objects list gs://empty/**': new Error('Command failed: ERROR: The following URLs matched no objects or files:\ngs://empty/**'),
  });
  const { storage } = await accepted(await readGoogle(world));
  assert.deepEqual(storage, [
    { id: 'gcp:disk:10', title: 'worker', kind: 'disk', location: 'z-a', sizeGb: 20, outlivesHost: false, hosts: ['gcp:1'] },
    { id: 'gcp:disk:11', title: 'data', kind: 'disk', location: 'z-a', sizeGb: 500, outlivesHost: true, hosts: ['gcp:1'] },
    { id: 'gcp:disk:12', title: 'loose', kind: 'disk', location: 'r', sizeGb: 5, outlivesHost: true, hosts: [] },
    { id: 'gcp:bucket:market', title: 'market', kind: 'bucket', location: 'US', lastWrittenAt: '2026-01-03T02:00:00.000Z', hosts: [] },
    { id: 'gcp:bucket:empty', title: 'empty', kind: 'bucket', location: 'ASIA', hosts: [] },
  ]);
});

// ---- Alibaba Cloud
const ecs = (id, over) => ({
  InstanceId: id, InstanceName: `name of ${id}`, Status: 'Running', ZoneId: 'r-1a', InstanceType: 'ecs.small', CreationTime: '2026-01-01T09:00Z', Tags: null,
  SecurityGroupIds: { SecurityGroupId: ['sg-1'] }, PublicIpAddress: { IpAddress: [] }, EipAddress: { IpAddress: '' }, ...over,
});
const permission = (id, over) => ({ SecurityGroupRuleId: id, Policy: 'Accept', Direction: 'ingress', IpProtocol: 'TCP', PortRange: '22/22', SourceCidrIp: '198.51.100.7/32', Ipv6SourceCidrIp: '', SourceGroupId: '', SourcePrefixListId: '', PortRangeListId: '', ...over });
const trail = (eventName, eventTime, ids, over = {}) => ({
  eventName, eventTime, acsRegion: 'r-1', userIdentity: { type: 'ram-user', userName: 'someone' }, referencedResources: { 'ACS::ECS::Instance': ids, 'ACS::ECS::Image': ['img'] },
  requestParameters: eventName === 'RunInstances' ? { InstanceName: 'made', InstanceType: 'ecs.big', ZoneId: 'r-1a' } : {}, ...over,
});
const all = items => line => { const page = Number(/--PageNumber (\d+)/.exec(line)[1]); return { TotalCount: items.length, page, items: items.slice((page - 1) * 100, page * 100) }; };
const instances = list => line => { const { TotalCount, items } = all(list)(line); return { TotalCount, Instances: { Instance: items } }; };
const disks = list => line => { const { TotalCount, items } = all(list)(line); return { TotalCount, Disks: { Disk: items } }; };
const alibaba = over => cloud({
  'aliyun sts GetCallerIdentity': { AccountId: '42' }, 'aliyun actiontrail LookupEvents': { Events: [] },
  'aliyun ecs DescribeRegions': { Regions: { Region: [{ RegionId: 'r-1' }, { RegionId: 'r-2' }] } },
  '/DescribeInstances --RegionId r-2/': instances([]), '/DescribeDisks --RegionId r-2/': disks([]),
  'aliyun ossutil api list-buckets': { Buckets: null }, ...over,
  ...(over['aliyun ecs DescribeInstances'] ? {} : { 'aliyun ecs DescribeInstances': instances([]) }), ...(over['aliyun ecs DescribeDisks'] ? {} : { 'aliyun ecs DescribeDisks': disks([]) }),
});
const readAlibaba = (world, lastRead = never) => readAccount({ provider: 'aliyun', profile: 'default', auditRegions: ['r-1'] }, world.run, lastRead);

test('aliyun: hosts of every region, page by page', async () => {
  const many = Array.from({ length: 101 }, (_, n) => ecs(`i-${n}`));
  many[0] = ecs('i-0', { Tags: { Tag: [{ TagKey: 'project', TagValue: 'x' }] }, PublicIpAddress: { IpAddress: ['203.0.113.9'] } });
  many[1] = ecs('i-1', { Status: 'Stopped' }); many[2] = ecs('i-2', { Status: 'Starting', EipAddress: { IpAddress: '203.0.113.10' } }); many[3] = ecs('i-3', { InstanceName: '' });
  const world = alibaba({ 'aliyun ecs DescribeInstances': instances(many), 'aliyun ecs DescribeSecurityGroupAttribute': { Permissions: { Permission: [] } } });
  const reading = await accepted(await readAlibaba(world));
  assert.deepEqual(reading.account, { id: 'aliyun:42', title: 'Alibaba Cloud 42', provider: 'aliyun' });
  assert.equal(reading.hosts.length, 101);
  assert.deepEqual(reading.hosts[0], { id: 'aliyun:i-0', title: 'name of i-0', zone: 'r-1a', machineType: 'ecs.small', state: 'running', labels: ['project=x'], publicAddress: true, createdAt: '2026-01-01T09:00:00.000Z' });
  assert.deepEqual(reading.hosts.slice(1, 4).map(h => [h.title, h.state, h.publicAddress]), [['name of i-1', 'stopped', false], ['name of i-2', 'changing', true], ['i-3', 'running', false]]);
  assert.ok(world.asked.some(line => /DescribeInstances --RegionId r-2/.test(line)), 'a region without hosts is asked too');
  assert.ok(!JSON.stringify(reading).includes('203.0.113.'), 'an address is never recorded');
});

test('aliyun: the audit trail says who made and deleted hosts', async () => {
  const pages = {
    RunInstances: [trail('RunInstances', '2026-01-01T00:00:00Z', ['i-1']), trail('RunInstances', '2026-01-02T00:00:00Z', ['i-2']), trail('RunInstances', '2026-01-02T00:00:40Z', ['i-2']),
      trail('RunInstances', '2026-01-03T00:00:00Z', [], { errorCode: 'DryRunOperation' }), trail('RunInstances', '2026-01-03T00:00:00Z', ['i-5'], { errorCode: 'NotEnoughBalance' }),
      trail('RunInstances', '2026-01-03T00:00:00Z', ['i-6'], { userIdentity: { type: 'assumed-role', userName: 'autoscaling:session' } })],
    CreateInstance: [], DeleteInstance: [trail('DeleteInstance', '2026-01-04T00:00:00Z', ['i-2']), trail('DeleteInstance', '2026-01-04T00:00:00Z', ['i-1'], { errorCode: 'Protected' })],
    DeleteInstances: [trail('DeleteInstances', '2026-01-05T00:00:00Z', ['i-3', 'i-4'], { userIdentity: { type: 'root-account' } })],
  };
  const world = alibaba({
    'aliyun actiontrail LookupEvents': line => {
      const events = pages[/LookupAttribute.1.Value (\w+)/.exec(line)[1]];
      return line.includes('--NextToken more') ? { Events: events.slice(2) } : events.length > 2 ? { Events: events.slice(0, 2), NextToken: 'more' } : { Events: events };
    },
    'aliyun ecs DescribeInstances': instances([ecs('i-1')]), 'aliyun ecs DescribeSecurityGroupAttribute': { Permissions: { Permission: [] } },
  });
  const reading = await accepted(await readAlibaba(world));
  assert.deepEqual(reading.hosts.map(h => [h.id, h.createdBy]), [['aliyun:i-1', 'someone']]);
  assert.deepEqual(reading.formerHosts, [
    { id: 'aliyun:i-2', title: 'made', zone: 'r-1a', machineType: 'ecs.big', state: 'deleted', createdAt: '2026-01-02T00:00:00.000Z', createdBy: 'someone', deletedAt: '2026-01-04T00:00:00.000Z', deletedBy: 'someone' },
    { id: 'aliyun:i-6', title: 'made', zone: 'r-1a', machineType: 'ecs.big', state: 'missing', createdAt: '2026-01-03T00:00:00.000Z', createdBy: 'autoscaling' },
    { id: 'aliyun:i-3', zone: 'r-1', state: 'deleted', deletedAt: '2026-01-05T00:00:00.000Z', deletedBy: 'root-account' },
    { id: 'aliyun:i-4', zone: 'r-1', state: 'deleted', deletedAt: '2026-01-05T00:00:00.000Z', deletedBy: 'root-account' },
  ]);
});

test('aliyun: the audit trail is read before the hosts, from a day before the last reading, or as far as it is kept', async () => {
  const world = alibaba({});
  await readAlibaba(world, async id => { assert.equal(id, 'aliyun:42'); return '2026-03-10T12:00:00.000Z'; });
  assert.match(world.asked[1], /actiontrail LookupEvents .*--StartTime 2026-03-09T12:00:00Z/);
  assert.ok(world.asked.findIndex(l => /DescribeInstances/.test(l)) > world.asked.findLastIndex(l => /LookupEvents/.test(l)));
  const first = alibaba({});
  await readAlibaba(first);
  const days = (Date.now() - Date.parse(/--StartTime (\S+)/.exec(first.asked[1])[1])) / 86_400_000;
  assert.ok(days > 88 && days < 90, `${days} days`);
});

test('aliyun: what a security group lets in, on the hosts in it', async () => {
  const world = alibaba({
    'aliyun ecs DescribeInstances': instances([ecs('i-1'), ecs('i-2', { SecurityGroupIds: { SecurityGroupId: ['sg-1', 'sg-2'] } })]),
    '/DescribeSecurityGroupAttribute .*sg-1/': { Permissions: { Permission: [permission('sgr-1'), permission('sgr-2', { IpProtocol: 'ALL', PortRange: '-1/-1', SourceCidrIp: '0.0.0.0/0' }), permission('sgr-3', { Policy: 'Drop' }),
      permission('sgr-4', { PortRange: '8000/8080', SourceCidrIp: '', Ipv6SourceCidrIp: '::/0' }), permission('sgr-5', { SourceCidrIp: '', SourceGroupId: 'sg-9' }), permission('sgr-6', { SourceCidrIp: '', SourcePrefixListId: 'pl-9', PortRangeListId: 'prl-9', PortRange: '' })] } },
    '/DescribeSecurityGroupAttribute .*sg-2/': { Permissions: { Permission: [permission('sgr-7')] } },
  });
  const { openPorts } = await accepted(await readAlibaba(world));
  assert.deepEqual(openPorts.map(p => [p.id, p.protocol, p.ports, p.sources, p.openToEveryone, p.hosts]), [
    ['aliyun:sgr-1', 'tcp', '22', ['198.51.100.7/32'], false, ['aliyun:i-1', 'aliyun:i-2']],
    ['aliyun:sgr-2', 'all', 'all', ['0.0.0.0/0'], true, ['aliyun:i-1', 'aliyun:i-2']],
    ['aliyun:sgr-4', 'tcp', '8000-8080', ['::/0'], true, ['aliyun:i-1', 'aliyun:i-2']],
    ['aliyun:sgr-5', 'tcp', '22', ['group:sg-9'], false, ['aliyun:i-1', 'aliyun:i-2']],
    ['aliyun:sgr-6', 'tcp', 'list:prl-9', ['list:pl-9'], false, ['aliyun:i-1', 'aliyun:i-2']],
    ['aliyun:sgr-7', 'tcp', '22', ['198.51.100.7/32'], false, ['aliyun:i-2']],
  ]);
});

test('aliyun: disks and buckets, whether the answer holds one or several', async () => {
  const world = alibaba({
    'aliyun ecs DescribeInstances': instances([ecs('i-1')]), 'aliyun ecs DescribeSecurityGroupAttribute': { Permissions: { Permission: [] } },
    'aliyun ecs DescribeDisks': disks([
      { DiskId: 'd-1', DiskName: '', Type: 'system', Size: 20, ZoneId: 'r-1a', InstanceId: 'i-1', Attachments: { Attachment: [{ InstanceId: 'i-1' }] }, DeleteWithInstance: true },
      { DiskId: 'd-2', DiskName: 'data', Size: 500, ZoneId: 'r-1a', InstanceId: '', Attachments: { Attachment: [] }, DeleteWithInstance: true },
      { DiskId: 'd-3', DiskName: 'shared', Size: 50, ZoneId: 'r-1a', InstanceId: '', MountInstances: { MountInstance: [{ InstanceId: 'i-1' }, { InstanceId: 'i-gone' }] }, DeleteWithInstance: false },
      { DiskId: 'd-4', DiskName: 'twice', Size: 5, ZoneId: 'r-1a', Attachments: { Attachment: [{ InstanceId: 'i-1' }] }, MountInstances: { MountInstance: [{ InstanceId: 'i-1' }] }, DeleteWithInstance: false },
    ]),
    'aliyun ossutil api list-buckets': { Buckets: { Bucket: { Name: 'market', Region: 'r-1' } } },
  });
  const { storage } = await accepted(await readAlibaba(world));
  assert.deepEqual(storage, [
    { id: 'aliyun:disk:d-1', title: 'system disk d-1', kind: 'disk', location: 'r-1a', sizeGb: 20, outlivesHost: false, hosts: ['aliyun:i-1'] },
    { id: 'aliyun:disk:d-2', title: 'data', kind: 'disk', location: 'r-1a', sizeGb: 500, outlivesHost: true, hosts: [] },
    { id: 'aliyun:disk:d-3', title: 'shared', kind: 'disk', location: 'r-1a', sizeGb: 50, outlivesHost: true, hosts: ['aliyun:i-1'] },
    { id: 'aliyun:disk:d-4', title: 'twice', kind: 'disk', location: 'r-1a', sizeGb: 5, outlivesHost: true, hosts: ['aliyun:i-1'] },
    { id: 'aliyun:bucket:market', title: 'market', kind: 'bucket', location: 'r-1', hosts: [] },
  ]);
  const paged = alibaba({ 'aliyun ossutil api list-buckets': line => line.includes('--marker b1') ? { Buckets: { Bucket: { Name: 'b2', Region: 'r-1' } }, IsTruncated: 'false' } : { Buckets: { Bucket: { Name: 'b1', Region: 'r-1' } }, IsTruncated: 'true', NextMarker: 'b1' } });
  assert.deepEqual((await readAlibaba({ ...paged, run: readOnly(paged.run) })).storage.map(s => s.title), ['b1', 'b2'], 'page by page');
  for (const truncated of ['true', true]) await assert.rejects(readAlibaba(alibaba({ 'aliyun ossutil api list-buckets': { Buckets: null, IsTruncated: truncated } })), /buckets/, 'a list that cannot be continued');
  const two = alibaba({ 'aliyun ossutil api list-buckets': { Buckets: { Bucket: [{ Name: 'a', Region: 'r-1' }, { Name: 'b', Region: 'r-1' }] } } });
  assert.deepEqual((await readAlibaba(two)).storage.map(s => s.title), ['a', 'b']);
});

// ---- Both
test('a reading that cannot be completed is not a reading', async () => {
  const broken = new Error('no answer');
  for (const question of ['gcloud logging read', 'gcloud compute instances list', 'gcloud compute disks list', 'gcloud compute firewall-rules list', 'gcloud storage buckets list'])
    await assert.rejects(readGoogle(google({ [question]: broken })), /no answer/, question);
  await assert.rejects(readGoogle(google({ 'gcloud storage buckets list': [{ name: 'b', location: 'US' }], 'gcloud storage objects list gs://b/**': broken })), /no answer/, 'a bucket that does not answer is not an empty one');
  for (const question of ['aliyun actiontrail LookupEvents', 'aliyun ecs DescribeRegions', '/DescribeInstances --RegionId r-2/', '/DescribeDisks --RegionId r-2/', 'aliyun ossutil api list-buckets'])
    await assert.rejects(readAlibaba(alibaba({ [question]: broken })), /no answer/, question);
  await assert.rejects(readAlibaba(alibaba({ 'aliyun ecs DescribeInstances': instances([ecs('i-1')]), 'aliyun ecs DescribeSecurityGroupAttribute': { NextToken: 'more', Permissions: { Permission: [] } } })), /sg-1/, 'rules that were not all read');
  await assert.rejects(readAccount({ provider: 'elsewhere' }, async () => [], never), /provider/);
});

test('a question is asked again when the connection failed, and only then', async () => {
  const waits = [];
  const asking = (...failures) => { let tries = 0; return { run: patient(async () => { const failure = failures[tries++]; if (failure) throw failure; return 'answer'; }, async ms => waits.push(ms)), tries: () => tries }; };
  for (const message of ['read tcp: connection reset by peer', 'i/o timeout', 'Request timed out', 'unexpected EOF', 'connection refused', 'network is unreachable', 'ErrorCode: Throttling.User', 'ServiceUnavailable', 'InternalError']) {
    const { run, tries } = asking(new Error(message), new Error(message));
    assert.equal(await run('gcloud', []), 'answer', message);
    assert.equal(tries(), 3);
  }
  assert.ok(waits.length === 18 && waits.every(ms => ms > 0));
  const killed = asking(Object.assign(new Error('Command failed'), { killed: true }));
  assert.equal(await killed.run('gcloud', []), 'answer', 'it took too long');
  for (const message of ['AccessDenied', 'Forbidden', 'The following URLs matched no objects', 'InvalidParameter']) {
    const { run, tries } = asking(new Error(message));
    await assert.rejects(run('gcloud', []), new RegExp(message));
    assert.equal(tries(), 1, message);
  }
  const { run, tries } = asking(...Array.from({ length: 5 }, () => new Error('connection reset by peer')));
  await assert.rejects(run('gcloud', []), /reset by peer/);
  assert.equal(tries(), 3, 'three times at most');
});

test('the clouds are only ever asked to list, describe or look up', async () => {
  for (const line of [
    'gcloud compute instances delete x', 'gcloud compute instances stop x', 'gcloud compute ssh x', 'gcloud compute firewall-rules update x', 'gcloud storage rm gs://x', 'gcloud storage cp a b', 'gcloud storage objects update x',
    'gcloud logging write x y', 'gcloud auth print-access-token', 'aliyun ecs DeleteInstance --InstanceId x', 'aliyun ecs RunCommand', 'aliyun ecs StopInstance', 'aliyun ossutil rm oss://x', 'aliyun ossutil api put-bucket-acl',
    'aliyun oss cp a b', 'aliyun sts AssumeRole', 'aliyun configure get', 'bash -c x', 'gcloud', '', 'gcloud compute instances list --impersonate-service-account=x', 'aliyun ecs DescribeInstances --endpoint elsewhere.invalid',
  ]) assert.equal(allowed(...(([program, ...args]) => [program, args])(line.split(' '))), false, line);
  let ran = 0;
  const run = readOnly(async () => { ran += 1; return []; });
  await assert.rejects(run('gcloud', ['compute', 'instances', 'delete', 'x']), /only reads/);
  assert.equal(ran, 0);

  // Everything the readers ask is on the list, or they could not work.
  const google2 = google({ 'gcloud storage buckets list': [{ name: 'b', location: 'US' }], 'gcloud storage objects list': [] });
  await readAccount({ provider: 'gcp', project: 'example' }, readOnly(google2.run), never);
  const alibaba2 = alibaba({ 'aliyun ecs DescribeInstances': instances([ecs('i-1')]), 'aliyun ecs DescribeSecurityGroupAttribute': { Permissions: { Permission: [] } } });
  await readAccount({ provider: 'aliyun', profile: 'default', auditRegions: ['r-1'] }, readOnly(alibaba2.run), never);
  assert.ok(google2.asked.length > 5 && alibaba2.asked.length > 9);
});

test('the cloud accounts are named only on this machine, and completely', () => {
  const file = join(mkdtempSync(join(tmpdir(), 'monday-clouds-')), 'clouds.json');
  assert.throws(() => configuredClouds(file), /Name the cloud accounts/);
  const named = [{ provider: 'gcp', project: 'example' }, { provider: 'aliyun', profile: 'default', auditRegions: ['r-1'] }];
  writeFileSync(file, JSON.stringify(named));
  assert.deepEqual(configuredClouds(file), named);
  for (const [account, missing] of [[{ provider: 'gcp' }, /project/], [{ provider: 'aliyun', profile: 'default' }, /auditRegions/], [{ provider: 'aliyun', profile: 'default', auditRegions: [] }, /auditRegions/], [{ provider: 'elsewhere' }, /provider/], [{}, /provider/]]) {
    writeFileSync(file, JSON.stringify([account]));
    assert.throws(() => configuredClouds(file), missing, JSON.stringify(account));
  }
  assert.match(readFileSync(new URL('../.gitignore', import.meta.url), 'utf8'), /^\.local\/$/m);
});

test('the panorama in words', () => {
  assert.equal(print([]), 'No cloud account has been read yet.');
  assert.equal(print([{
    title: 'Cloud', lastReadAt: '2026-01-02T03:04:05.000Z', unattached: [{ title: 'loose', sizeGb: 5, outlivesHost: true }], buckets: [{ title: 'b', lastWrittenAt: '2026-01-02T00:00:00.000Z' }, { title: 'c' }],
    hosts: [
      { title: 'a', state: 'running', machineType: 'small', zone: 'z', labels: ['role=x'], publicAddress: true, openToEveryone: ['tcp 22'], openToSome: ['tcp 80'], openInside: ['udp 1'], disks: [{ title: 'boot', sizeGb: 20, outlivesHost: false }, { title: 'data', sizeGb: 50, outlivesHost: true }] },
      { title: 's', state: 'stopped', zone: 'z', labels: [], publicAddress: false, openToEveryone: ['tcp 22'], openToSome: [], openInside: [], disks: [] },
    ],
    deleted: [{ title: 'old', deletedAt: '2026-01-01T00:00:00.000Z', deletedBy: 'someone' }, { title: 'older', deletedAt: '2025-12-31T00:00:00.000Z' }], missing: ['v1', 'v2', 'v3', 'v4', 'v5', 'v6'], cameAndWent: 2,
  }]), [
    'Cloud    as of 2026-01-02 03:04Z',
    '  running  a    small  z  role=x',
    '           open to the whole internet: tcp 22',
    '           open to some addresses: tcp 80',
    '           open inside its network: udp 1',
    '           disks: boot 20 GB (deleted with the host), data 50 GB',
    '  stopped  s    z',
    '           open to the whole internet: tcp 22 (no public address now)',
    '  disks without a host: loose 5 GB',
    '  bucket   b    last written 2026-01-02 00:00Z',
    '  bucket   c',
    '  deleted  old    2026-01-01 00:00Z by someone',
    '  deleted  older    2025-12-31 00:00Z by nobody on record',
    '  missing  6 that nobody is on record as deleting: v1, v2, v3, v4, v5 and 1 more',
    '  came and went in the last day: 2 that lived less than half a day',
  ].join('\n'));
});
