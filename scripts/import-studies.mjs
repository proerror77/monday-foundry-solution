// Imports studies that ran before this Ontology existed, in the order they happened. It looks at what is
// recorded and adds only what is missing, so running it again changes nothing, also after an upgrade.
import { existsSync, readdirSync, readFileSync } from 'node:fs';
import { isDeepStrictEqual } from 'node:util';

const folder = new URL('../evidence/', import.meta.url);
const load = url => JSON.parse(readFileSync(url, 'utf8'));
/** Studies whose reports are merged, so anyone can check them. */
export const evidence = load(new URL('2026-12-studies.json', folder));
/** Studies that are not published stay on this machine: `evidence/local/` is not in git. */
export function localEvidence() {
  const local = new URL('local/', folder);
  return existsSync(local) ? readdirSync(local).filter(name => name.endsWith('.json')).sort().map(name => load(new URL(name, local))) : [];
}

const ref = (type, id) => ({ type, id });
const show = value => JSON.stringify(value instanceof Set ? (value.size === 1 ? [...value][0] : [...value]) : value);
const pick = (record, ...names) => Object.fromEntries(names.filter(n => record[n] !== undefined).map(n => [n, record[n]]));

export async function importStudies(client, record = evidence) {
  /** What the record says for one input: a field, an id kept as a field, or the far ends of a relation. */
  const recorded = async (object, name, value) => {
    const { properties } = object;
    if (value?.type === undefined) return properties[name];
    if (properties[`${name}Id`] !== undefined) return new Set([properties[`${name}Id`]]);
    const link = name === 'exposure' && object.ref.type === 'HoldoutClaim' ? 'contradictedBy' : name;
    return new Set((await client.linked(object.ref, link, value.type)).map(item => item.ref.id));
  };
  /** Record it once. If it is already there it must say the same, apart from what moves on by itself. */
  const create = async (action, type, input, moves = []) => {
    const existing = await client.object(type, input.id);
    if (!existing) return client.apply(action, input);
    for (const [name, value] of Object.entries(input)) {
      if (moves.includes(name)) continue;
      const says = await recorded(existing, name, value), wanted = value?.type === undefined ? value : value.id;
      if (!(says instanceof Set ? says.has(wanted) : isDeepStrictEqual(says, wanted)))
        throw new Error(`${type} ${input.id}.${name} is recorded as ${show(says)}, not ${show(wanted)}`);
    }
  };
  const relate = async (action, input, [from, link, to]) => {
    if (!(await client.linked(from, link, to.type)).some(item => item.ref.id === to.id)) await client.apply(action, input);
  };
  const markets = new Map();
  for (const m of [record.market, ...(record.markets ?? [])]) if (m && !markets.has(m.id)) markets.set(m.id, m);

  for (const m of markets.values()) await create('RegisterMarket', 'Market', m);
  for (const costModel of record.costModels) await create('RegisterCostModel', 'CostModel', costModel);
  for (const hypothesis of record.hypotheses) await create('RegisterHypothesis', 'Hypothesis', hypothesis);

  for (const s of record.studies) {
    const study = ref('Study', s.id);
    const market = ref('Market', s.market ?? record.market.id);
    await create('RegisterStudy', 'Study', { ...pick(s, 'id', 'title', 'question', 'boundary', 'pullRequest', 'commitSha'), state: 'reported' }, ['state']);
    for (const id of s.tests) await relate('LinkStudyHypothesis', { study, hypothesis: ref('Hypothesis', id) }, [study, 'hypotheses', ref('Hypothesis', id)]);
    for (const dataset of s.datasets) {
      if (dataset.title) await create('RegisterDataset', 'Dataset', { ...pick(dataset, 'id', 'title', 'universe', 'firstDay', 'lastDay'), market });
      await relate('LinkStudyDataset', { study, dataset: ref('Dataset', dataset.id) }, [study, 'datasets', ref('Dataset', dataset.id)]);
    }
    for (const item of s.evidence) {
      await create('RegisterEvidence', 'Evidence', item);
      await relate('LinkStudyEvidence', { study, evidence: ref('Evidence', item.id) }, [study, 'evidence', ref('Evidence', item.id)]);
    }
    for (const id of s.buildsOn) await relate('LinkStudyBuildsOn', { study, earlier: ref('Study', id) }, [study, 'buildsOn', ref('Study', id)]);
    for (const { shownBy, ...look } of s.exposures) await create('ImportExposure', 'Exposure', { exposedSince: s.exposedSince, basis: s.basis, ...look, study, market });
    for (const { contradictedBy, ...claim } of s.disputedClaims ?? []) await create('RecordDisputedClaim', 'HoldoutClaim', { ...claim, study, market, exposure: ref('Exposure', contradictedBy) });
    for (const { exposure, hypothesis, costModel, ...finding } of s.findings)
      await create('RecordFinding', 'Finding', { ...finding, exposure: ref('Exposure', exposure), hypothesis: ref('Hypothesis', hypothesis), costModel: ref('CostModel', costModel) });
    for (const id of s.supersedes ?? []) {
      const earlier = await client.object('Study', id);
      if (earlier.properties.state !== 'superseded') await client.apply('SupersedeStudy', { study: earlier.ref, revision: earlier.revision, by: study });
    }
  }
}
