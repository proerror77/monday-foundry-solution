// Modular entry point for MondayV3 runtime handlers.
// Source of truth: imports V3_SOURCE_TYPES and V3_DOMAIN_RELATIONS directly — zero manual duplication!
// `scripts/build.mjs` bundles these modules into a deterministic, zero-import `solution-v3/package/implementation.mjs`.
import { EMBED_TEXT_LOCAL_DEFINITION } from '../ontology/functions.mjs';
import { V3_DOMAIN_RELATIONS } from '../ontology/index.mjs';
import { V3_SOURCE_TYPES } from '../resources/sources.mjs';
import { createEdits } from './edits.mjs';
import { guards } from './guards.mjs';
import { queries } from './queries.mjs';

export const edits = createEdits({ domainRelations: V3_DOMAIN_RELATIONS });
export { guards, queries };

const readOnlySourceProjection = {
  async assertCurrent() {},
  async apply() {
    throw new Error('MondayV3 read-only sources are fed strictly through Foundry Data Connections and Pipelines');
  },
};

export function register() {
  return {
    handlers: new Map(Object.entries({
      ...queries,
      ...guards,
      ...edits,
    })),
    functions: [
      {
        definition: EMBED_TEXT_LOCAL_DEFINITION,
        implementationId: 'monday-embed-text-local-64d-v1',
        handler: queries.embedTextLocal,
      },
    ],
    sources: new Map(V3_SOURCE_TYPES.map((type) => [`${type}Source`, readOnlySourceProjection])),
  };
}
