import assert from 'node:assert/strict';
import { test } from 'node:test';
import { Ontology } from '@mdn-foundry/engine/packages/ontology/model.js';
import { document } from '../src/ontology.mjs';
import { register } from '../src/implementation.mjs';

const model = new Ontology(document);
const { handlers } = register();
const store = (...records) => ({
  readBatch: async refs => refs.map(r => records.find(o => o.ref.type === r.type && o.ref.id === r.id)).filter(Boolean),
});
const call = (name, input, ...records) => handlers.get(name)(input, { objects: store(...records) });

// Invented accounts, hosts and addresses; 192.0.2.0/24 and 203.0.113.0/24 are reserved for examples.
const account = { id: 'gcp:example', title: 'gcp example', provider: 'gcp' };
const host = (id, over) => ({ id: `gcp:${id}`, title: `host ${id}`, zone: 'zone-a', state: 'running', labels: [], publicAddress: false, ...over });
const port = (id, hosts, over) => ({ id: `gcp:example:${id}`, title: id, protocol: 'tcp', ports: '22', sources: ['192.0.2.0/24'], openToEveryone: false, hosts, ...over });
const disk = (id, hosts, over) => ({ id: `gcp:disk:${id}`, title: id, kind: 'disk', location: 'zone-a', hosts, ...over });
const former = (id, over) => ({ id: `gcp:${id}`, state: 'deleted', ...over });
const reading = over => ({ account, readAt: '2026-01-02T00:00:00Z', hosts: [], formerHosts: [], openPorts: [], storage: [], ...over });

test('what runs where: every kind of object, and every relation between them', () => {
  for (const name of ['CloudAccount', 'Host', 'OpenPort', 'Storage']) assert.ok(model.objects.has(name), name);
  const relations = [...model.links.values()].filter(l => ['CloudAccount', 'Host', 'OpenPort', 'Storage'].includes(l.from.type))
    .map(l => [l.from.type, l.from.name, l.from.cardinality, l.to.type, l.to.name, l.to.cardinality].join(' '));
  assert.deepEqual(relations.sort(), [
    'Host account one CloudAccount hosts many',
    'OpenPort account one CloudAccount openPorts many',
    'OpenPort hosts many Host openPorts many',
    'Storage account one CloudAccount storage many',
    'Storage hosts many Host storage many',
  ]);
});

test('a host names no address, so the record cannot be used to reach it', () => {
  assert.deepEqual(Object.keys(model.object('Host').properties).filter(name => /ip|address/i.test(name)), ['publicAddress']);
  assert.equal(model.object('Host').properties.publicAddress.schema.type, 'boolean');
});

test('every object type is in one group, so each scene can be opened by itself', () => {
  assert.deepEqual(model.document.typeGroups.map(g => g.apiName), ['Research', 'Clouds']);
  for (const type of model.document.objectTypes)
    assert.deepEqual(type.groups, [['CloudAccount', 'Host', 'OpenPort', 'Storage'].includes(type.apiName) ? 'Clouds' : 'Research'], type.apiName);
});

test('a reading must be later than the one on record, and not from the future', async () => {
  const on = lastReadAt => ({ ref: { type: 'CloudAccount', id: account.id }, revision: 1, properties: { ...account, lastReadAt } });
  const later = (readAt, ...records) => call('CloudReadingIsLater', { account, readAt }, ...records);
  assert.equal(await later('2026-01-02T00:00:00Z'), true, 'the first reading');
  assert.equal(await later('2026-01-02T00:00:00Z', on('2026-01-01T23:59:59Z')), true);
  assert.equal(await later('2026-01-02T00:00:00Z', on('2026-01-02T00:00:00Z')), false, 'the same instant');
  assert.equal(await later('2026-01-02T00:00:00Z', on('2026-01-02T01:00:00+00:30')), false, 'instants are compared, not their spelling');
  assert.equal(await later(new Date(Date.now() + 3_600_000).toISOString()), false, 'a future reading would shut out every later one');
});

test('a reading is whole: it repeats nothing and names only its own hosts', async () => {
  const whole = (over, ...records) => call('CloudReadingIsWhole', reading(over), ...records);
  assert.equal(await whole({ hosts: [host('1'), host('2')], openPorts: [port('ssh', ['gcp:1', 'gcp:2'])], storage: [disk('d', ['gcp:1'])] }), true);
  assert.equal(await whole({}), true, 'an empty account is a whole reading');
  assert.equal(await whole({ hosts: [host('1'), host('1')] }), false, 'a host twice');
  assert.equal(await whole({ hosts: [host('1')], openPorts: [port('ssh', ['gcp:1']), port('ssh', ['gcp:1'])] }), false, 'a port twice');
  assert.equal(await whole({ hosts: [host('1')], openPorts: [port('ssh', ['gcp:1', 'gcp:1'])] }), false, 'one port naming a host twice');
  assert.equal(await whole({ storage: [disk('d', []), disk('d', [])] }), false, 'a disk twice');
  assert.equal(await whole({ hosts: [host('1')], openPorts: [port('ssh', ['gcp:2'])] }), false, 'a port on a host it did not read');
  assert.equal(await whole({ hosts: [host('1')], storage: [disk('d', ['gcp:2'])] }), false, 'a disk on a host it did not read');
  assert.equal(await whole({ hosts: [host('1')], formerHosts: [former('2')] }), true, 'hosts that are gone');
  assert.equal(await whole({ formerHosts: [former('1'), former('1')] }), false, 'a former host twice');
  assert.equal(await whole({ hosts: [host('1')], formerHosts: [former('1')] }), false, 'a host that both is there and is gone');
  assert.equal(await whole({ formerHosts: [former('1')], openPorts: [port('ssh', ['gcp:1'])] }), false, 'a port on a host that is gone');
  assert.equal(await whole({ formerHosts: [former('1')], storage: [disk('d', ['gcp:1'])] }), false, 'a disk on a host that is gone');
});

test('a reading of one account cannot touch another', async () => {
  const whole = (over, ...records) => call('CloudReadingIsWhole', reading(over), ...records);
  for (const id of ['aliyun:1', 'aliyun:gcp:1']) {
    assert.equal(await whole({ hosts: [{ ...host('1'), id }] }), false, `host ${id}`);
    assert.equal(await whole({ formerHosts: [{ ...former('1'), id }] }), false, `former host ${id}`);
    assert.equal(await whole({ openPorts: [{ ...port('ssh', []), id }] }), false, `port ${id}`);
    assert.equal(await whole({ storage: [{ ...disk('d', []), id }] }), false, `storage ${id}`);
  }
  assert.equal(await whole({ account: { ...account, id: 'aliyun:example' } }), false, 'an account of another provider');
  const taken = (type, id, accountId) => ({ ref: { type, id }, revision: 1, properties: { accountId } });
  assert.equal(await whole({ hosts: [host('1')] }, taken('Host', 'gcp:1', 'gcp:other')), false, 'a host of another account');
  assert.equal(await whole({ formerHosts: [former('1')] }, taken('Host', 'gcp:1', 'gcp:other')), false, 'a former host of another account');
  assert.equal(await whole({ openPorts: [port('ssh', [])] }, taken('OpenPort', 'gcp:example:ssh', 'gcp:other')), false, 'a port of another account');
  assert.equal(await whole({ storage: [disk('d', [])] }, taken('Storage', 'gcp:disk:d', 'gcp:other')), false, 'a disk of another account');
  assert.equal(await whole({ hosts: [host('1')] }, taken('Host', 'gcp:1', account.id)), true, 'its own');
});
