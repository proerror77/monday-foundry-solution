// Where Monday runs, as one answer: read from the Ontology, never from the clouds.
const DAY_MS = 86_400_000;
const SHORT_LIFE_MS = DAY_MS / 2;
/** Private addresses, and senders named by what they are inside the cloud. */
const inside = source => /^(10\.|192\.168\.|172\.(1[6-9]|2\d|3[01])\.|tag:|group:|account:)/.test(source);

// A property nobody recorded is absent in one kind of answer and null in another.
const given = object => Object.fromEntries(Object.entries(object).filter(([, value]) => (value ?? undefined) !== undefined));
const byTitle = (a, b) => a.title.localeCompare(b.title);
const disk = ({ properties: { title, sizeGb, outlivesHost } }) => ({ title, sizeGb, outlivesHost });
async function all(client, query) {
  const items = [];
  for (let cursor; ;) {
    const page = await client.query({ ...query, limit: 100, cursor });
    items.push(...page.items);
    if (!(cursor = page.cursor)) return items;
  }
}

export async function panorama(client, now = Date.now()) {
  const accounts = await all(client, { type: 'CloudAccount' });
  return (await Promise.all(accounts.map(async account => {
    const where = state => ({ type: 'Host', where: { accountId: account.ref.id, state } });
    const [hosts, storage, deleted, missing] = await Promise.all([
      client.linked(account.ref, 'hosts', 'Host'), client.linked(account.ref, 'storage', 'Storage'),
      all(client, { ...where('deleted'), filter: { op: 'gte', property: 'deletedAt', value: new Date(now - 90 * DAY_MS).toISOString() }, orderBy: [{ property: 'deletedAt', direction: 'desc' }] }),
      all(client, where('missing')),
    ]);
    const attached = new Set();
    const described = await Promise.all(hosts.map(async ({ ref, properties: p }) => {
      const [ports, disks] = await Promise.all([client.linked(ref, 'openPorts', 'OpenPort'), client.linked(ref, 'storage', 'Storage')]);
      for (const { ref: { id } } of disks) attached.add(id);
      const reach = ({ properties: { openToEveryone, sources } }) => openToEveryone ? 'everyone' : sources.every(inside) ? 'inside' : 'some';
      const open = to => ports.filter(port => reach(port) === to).map(({ properties: { protocol, ports: numbers } }) => `${protocol} ${numbers}`).sort();
      return given({
        title: p.title, state: p.state, zone: p.zone, machineType: p.machineType, labels: p.labels, publicAddress: p.publicAddress,
        openToEveryone: open('everyone'), openToSome: open('some'), openInside: open('inside'), disks: disks.map(disk).sort(byTitle),
      });
    }));
    const lived = ({ properties: p }) => p.createdAt ? Date.parse(p.deletedAt) - Date.parse(p.createdAt) : Infinity;
    return {
      id: account.ref.id, title: account.properties.title, lastReadAt: account.properties.lastReadAt,
      hosts: described.sort((a, b) => a.state.localeCompare(b.state) || byTitle(a, b)),
      unattached: storage.filter(s => s.properties.kind === 'disk' && !attached.has(s.ref.id)).map(disk).sort(byTitle),
      buckets: storage.filter(s => s.properties.kind === 'bucket').map(s => given({ title: s.properties.title, lastWrittenAt: s.properties.lastWrittenAt })).sort(byTitle),
      deleted: deleted.filter(host => lived(host) >= SHORT_LIFE_MS).map(({ properties: { title, zone, deletedAt, deletedBy } }) => given({ title, zone, deletedAt, deletedBy })),
      missing: missing.map(host => host.properties).sort((a, b) => (b.createdAt ?? '').localeCompare(a.createdAt ?? '')).map(host => host.title),
      cameAndWent: deleted.filter(host => lived(host) < SHORT_LIFE_MS && Date.parse(host.properties.deletedAt) >= now - DAY_MS).length,
    };
  }))).sort(byTitle);
}

/** Reads each configured account and records it. One that cannot be read whole is left as it was. */
export async function recordClouds(client, accounts, { read, run }) {
  const results = [];
  for (const account of accounts) {
    try {
      const reading = await read(account, run, async id => (await client.object('CloudAccount', id))?.properties.lastReadAt);
      await client.apply('RecordCloudReading', reading);
      results.push({ provider: account.provider, recorded: reading.account.id, reading });
    } catch (error) { results.push({ provider: account.provider, error }); }
  }
  return results;
}

export function print(view) {
  const minute = instant => `${instant.slice(0, 16).replace('T', ' ')}Z`;
  const disks = list => list.map(d => `${d.title} ${d.sizeGb} GB${d.outlivesHost ? '' : ' (deleted with the host)'}`).join(', ');
  const lines = [];
  for (const account of view) {
    lines.push('', `${account.title}    as of ${minute(account.lastReadAt)}`);
    for (const h of account.hosts) {
      lines.push(`  ${h.state.padEnd(8)} ${h.title}    ${[h.machineType, h.zone, ...h.labels].filter(Boolean).join('  ')}`);
      if (h.openToEveryone.length) lines.push(`           open to the whole internet: ${h.openToEveryone.join(', ')}${h.publicAddress ? '' : ' (no public address now)'}`);
      if (h.openToSome.length) lines.push(`           open to some addresses: ${h.openToSome.join(', ')}`);
      if (h.openInside.length) lines.push(`           open inside its network: ${h.openInside.join(', ')}`);
      if (h.disks.length) lines.push(`           disks: ${disks(h.disks)}`);
    }
    if (account.unattached.length) lines.push(`  disks without a host: ${disks(account.unattached)}`);
    for (const b of account.buckets) lines.push(`  bucket   ${b.title}${b.lastWrittenAt ? `    last written ${minute(b.lastWrittenAt)}` : ''}`);
    for (const d of account.deleted) lines.push(`  deleted  ${d.title}    ${minute(d.deletedAt)} by ${d.deletedBy ?? 'nobody on record'}`);
    const { missing: names, cameAndWent } = account, shown = names.slice(0, 5);
    if (names.length) lines.push(`  missing  ${names.length} that nobody is on record as deleting: ${shown.join(', ')}${names.length > shown.length ? ` and ${names.length - shown.length} more` : ''}`);
    if (cameAndWent) lines.push(`  came and went in the last day: ${cameAndWent} that lived less than half a day`);
  }
  return lines.join('\n').trim() || 'No cloud account has been read yet.';
}
