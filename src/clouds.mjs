// Where Monday runs: cloud accounts, the hosts and storage in them, and what is let in from outside.
// The cloud is the source of truth. A read-only reading of one whole account is the only writer.
import { criterion, instant, linkType, objectType, oneOf, parameters, predicate, property, ref, text } from './define.mjs';

const provider = oneOf('aliyun', 'gcp');
const cloudId = { type: 'string', pattern: '^(aliyun|gcp):[A-Za-z0-9][A-Za-z0-9._:-]{0,180}$' };
const texts = { type: 'array', items: text, uniqueItems: true };
const flag = { type: 'boolean' };
const THERE = ['running', 'stopped', 'changing'], GONE = ['deleted', 'missing'];

const objectTypes = [
  objectType('CloudAccount', 'Cloud Account', 'One account or project at a cloud provider', {
    provider: property('Provider', provider), lastReadAt: property('What is recorded under it was true at this instant', instant),
  }, cloudId),
  objectType('Host', 'Host', 'A machine in a Cloud Account', {
    accountId: property('Cloud Account', cloudId), zone: property('Where it is', text), machineType: property('Size', text, false),
    state: property('State when last read', oneOf(...THERE, ...GONE)),
    labels: property('What the cloud says it is for, as key=value', texts),
    publicAddress: property('Has a public address', flag),
    createdAt: property('Created at', instant, false), createdBy: property('Created by', text, false),
    deletedAt: property('Deleted at', instant, false), deletedBy: property('Deleted by', text, false),
  }, cloudId),
  objectType('OpenPort', 'Open Port', 'Traffic a rule of the cloud lets in to some Hosts; what a deny rule takes away is not subtracted', {
    accountId: property('Cloud Account', cloudId), protocol: property('Protocol', text), ports: property('Ports', text),
    sources: property('Where it may come from', texts), openToEveryone: property('Open to the whole internet', flag),
    state: property('State when last read', oneOf('open', 'closed')),
  }, cloudId),
  objectType('Storage', 'Storage', 'A bucket or a disk in a Cloud Account', {
    accountId: property('Cloud Account', cloudId), kind: property('Kind', oneOf('bucket', 'disk')), location: property('Where it is', text),
    sizeGb: property('Size in GB', { type: 'number', minimum: 0 }, false), lastWrittenAt: property('Last written at', instant, false),
    outlivesHost: property('A disk that is kept when its Host is deleted', flag, false),
    state: property('State when last read', oneOf('present', 'gone')),
  }, cloudId),
];

// A relation says what exists now. What is gone keeps its record and its account, and leaves these relations.
const linkTypes = [
  linkType('HostAccount', 'The Cloud Account a Host is in', ['Host', 'account', 'one'], ['CloudAccount', 'hosts', 'many']),
  linkType('OpenPortAccount', 'The Cloud Account whose rule it is', ['OpenPort', 'account', 'one'], ['CloudAccount', 'openPorts', 'many']),
  linkType('OpenPortHosts', 'The Hosts it lets traffic in to', ['OpenPort', 'hosts', 'many'], ['Host', 'openPorts', 'many']),
  linkType('StorageAccount', 'The Cloud Account it is in', ['Storage', 'account', 'one'], ['CloudAccount', 'storage', 'many']),
  linkType('StorageHosts', 'The Hosts a disk is attached to', ['Storage', 'hosts', 'many'], ['Host', 'storage', 'many']),
];

/** What a reading says about one object: the object's own schemas, so a reading cannot drift from what it writes. */
const seen = (type, required, optional = [], more = {}) => {
  const { properties } = objectTypes.find(t => t.apiName === type);
  const schemas = names => Object.fromEntries(names.map(name => [name, properties[name].schema]));
  return parameters({ ...schemas(required), ...more }, schemas(optional));
};
const list = items => ({ type: 'array', items });
const hosts = list(cloudId);
const account = seen('CloudAccount', ['id', 'title', 'provider']);
const contents = {
  hosts: list(seen('Host', ['id', 'title', 'zone', 'labels', 'publicAddress'], ['machineType', 'createdAt', 'createdBy'], { state: oneOf(...THERE) })),
  formerHosts: list(seen('Host', ['id'], ['title', 'zone', 'machineType', 'createdAt', 'createdBy', 'deletedAt', 'deletedBy'], { state: oneOf(...GONE) })),
  openPorts: list(seen('OpenPort', ['id', 'title', 'protocol', 'ports', 'sources', 'openToEveryone'], [], { hosts })),
  storage: list(seen('Storage', ['id', 'title', 'kind', 'location'], ['sizeGb', 'lastWrittenAt', 'outlivesHost'], { hosts })),
};
const reading = { account, readAt: instant, ...contents };

const functionTypes = [
  predicate('CloudReadingIsLater', 'Later than the reading on record, and not from the future', { account, readAt: instant }),
  predicate('CloudReadingIsWhole', 'Repeats nothing, names only its own Hosts, and touches no other account', { account, ...contents }),
  { apiName: 'RecordCloudReading', description: 'Record everything one Cloud Account holds', parameters: parameters(reading), returns: ref, edits: true },
];
const actionTypes = [{
  apiName: 'RecordCloudReading', description: 'Record everything one Cloud Account holds', parameters: parameters(reading), objectParameters: {},
  submissionCriteria: [
    criterion('CloudReadingIsLater', ['account', 'readAt'], 'This account has a later reading on record, or this one is from the future'),
    criterion('CloudReadingIsWhole', ['account', ...Object.keys(contents)], 'A reading repeats nothing, names only its own hosts, and touches no other account'),
  ],
  function: 'RecordCloudReading',
}];

export const clouds = { objectTypes, linkTypes, functionTypes, actionTypes };
