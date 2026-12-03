// Imports studies that ran before this Ontology existed, in the order they happened. Every request is
// derived from its content, so running it again changes nothing.
import { createHash } from 'node:crypto';
import { existsSync, readdirSync, readFileSync } from 'node:fs';

const folder = new URL('../evidence/', import.meta.url);
const load = url => JSON.parse(readFileSync(url, 'utf8'));
/** Studies whose reports are merged, so anyone can check them. */
export const evidence = load(new URL('2026-12-studies.json', folder));
/** Studies that are not published stay on this machine: `evidence/local/` is not in git. */
export function localEvidence() {
  const local = new URL('local/', folder);
  return existsSync(local) ? readdirSync(local).filter(name => name.endsWith('.json')).sort().map(name => load(new URL(name, local))) : [];
}

const pick = (record, ...names) => Object.fromEntries(names.filter(n => record[n] !== undefined).map(n => [n, record[n]]));

export async function importStudies(client, record = evidence) {
  const apply = (action, input) => client.apply(action, input, 'import:' + createHash('sha256').update(JSON.stringify([action, input])).digest('hex').slice(0, 40));
  const ref = (type, id) => ({ type, id });
  const market = ref('Market', record.market.id);

  await apply('RegisterMarket', record.market);
  for (const costModel of record.costModels) await apply('RegisterCostModel', costModel);
  for (const hypothesis of record.hypotheses) await apply('RegisterHypothesis', hypothesis);

  for (const s of record.studies) {
    const study = ref('Study', s.id);
    await apply('RegisterStudy', { ...pick(s, 'id', 'title', 'question', 'boundary', 'pullRequest', 'commitSha'), state: 'reported' });
    for (const id of s.tests) await apply('LinkStudyHypothesis', { study, hypothesis: ref('Hypothesis', id) });
    for (const dataset of s.datasets) {
      if (dataset.title) await apply('RegisterDataset', { ...pick(dataset, 'id', 'title', 'universe', 'firstDay', 'lastDay'), market });
      await apply('LinkStudyDataset', { study, dataset: ref('Dataset', dataset.id) });
    }
    for (const item of s.evidence) {
      await apply('RegisterEvidence', item);
      await apply('LinkStudyEvidence', { study, evidence: ref('Evidence', item.id) });
    }
    for (const id of s.buildsOn) await apply('LinkStudyBuildsOn', { study, earlier: ref('Study', id) });
    for (const { report, ...look } of s.exposures) await apply('ImportExposure', { exposedSince: s.exposedSince, basis: s.basis, ...look, study, market });
    for (const { contradictedBy, ...claim } of s.disputedClaims ?? []) await apply('RecordDisputedClaim', { ...claim, study, market, exposure: ref('Exposure', contradictedBy) });
    for (const { exposure, hypothesis, costModel, report, ...finding } of s.findings)
      await apply('RecordFinding', { ...finding, exposure: ref('Exposure', exposure), hypothesis: ref('Hypothesis', hypothesis), costModel: ref('CostModel', costModel) });
    for (const id of s.supersedes ?? []) {
      const earlier = await client.object('Study', id);
      if (earlier.properties.state !== 'superseded') await client.apply('SupersedeStudy', { study: earlier.ref, revision: earlier.revision, by: study });
    }
  }
}
