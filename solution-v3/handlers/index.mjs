// Modular entry point for MondayV3 runtime handlers.
// Source of truth: imports V3_SOURCE_TYPES and V3_DOMAIN_RELATIONS directly — zero manual duplication!
// `scripts/build.mjs` bundles these modules into a deterministic, zero-import `solution-v3/package/implementation.mjs`.
import { EMBED_TEXT_LOCAL_DEFINITION } from '../ontology/functions.mjs';
import { V3_DOMAIN_RELATIONS } from '../ontology/index.mjs';
import { V3_MACHINERY_TRANSITIONS } from '../ontology/machinery.mjs';
import { V3_SOURCE_TYPES } from '../resources/sources.mjs';
import { createEdits } from './edits.mjs';
import {
  FACTORY_ADMISSION_OUTCOMES,
  FACTORY_ELIMINATION_STAGES,
  FACTORY_RUN_STOP_REASONS,
  FACTOR_CATEGORIES,
  FACTOR_CONSUMER_KINDS,
  FACTOR_EXPRESSION_KINDS,
  FACTOR_STATUSES,
  FACTOR_VERSION_LIFECYCLE_STATES,
  FORBIDDEN_MONOLITHIC_SHARD_DIGESTS,
  canonicalizeJsonStringFactor,
  compareFactorAdmissionReviewEntries,
  compareFactorCombinedStateEvents,
  computeCanonicalFactorDefinitionDigest,
  computeFactorFactoryRunDigest,
  computeFactorVersionImmutabilityDigest,
  detectInlineMatrixOrWeightBlob,
  normalizeAdmissionOutcomeToLifecycleState,
  validateFactorDefinitionSpecJson,
  validateFactorExpressionAstJson,
  validateFactorFactoryBaselineContextJson,
  validateFactorFactoryCandidateLedgerJson,
  validateFactorHorizonMappingJson,
  validateFactorIncrementalValueJson,
  validateFactorTransformConfigJson,
  validateReferenceUriOnly,
} from './factor-assets-validator.mjs';
import {
  FACTOR_OPERATOR_ARITY,
  LIVE_BAR_FIELDS,
  LIVE_ROLLING_OPERATORS,
  LIVE_SNAPSHOT_FIELDS,
  LIVE_STATELESS_OPERATORS,
  RUST_FACTOR_AST_CONTRACT,
  validateFactorAst,
  validateStrategyConfigJson,
} from './factor-ast-validator.mjs';
import {
  AUTHORITATIVE_BOUNDARY_PRODUCERS,
  BOUNDARY_PROJECTION_VERSION,
  DEFAULT_BOUNDARY_PURGE_GAP_SECONDS,
  buildProtectedWindowBoundaryPayload,
  canonicalJsonBoundary,
  collectAllActiveDynamicBoundaryWindows,
  collectVerifiedBoundaryRestrictedDigests,
  computeProtectedWindowBoundaryDigest,
  hashRestrictedRefId,
  resolveDatasetBoundaryProjection,
  sha256HexBoundary,
  textReferencesRestrictedDigest,
  validateProtectedWindowBoundaryRecord,
  windowViolatesDynamicBoundaries,
} from './protected-window-boundary.mjs';
import { createGuards } from './guards.mjs';
import { queries } from './queries.mjs';

export const guards = createGuards({ machineryTransitions: V3_MACHINERY_TRANSITIONS });
export const edits = createEdits({ domainRelations: V3_DOMAIN_RELATIONS });
export {
  AUTHORITATIVE_BOUNDARY_PRODUCERS,
  BOUNDARY_PROJECTION_VERSION,
  DEFAULT_BOUNDARY_PURGE_GAP_SECONDS,
  FACTORY_ADMISSION_OUTCOMES,
  FACTORY_ELIMINATION_STAGES,
  FACTORY_RUN_STOP_REASONS,
  FACTOR_CATEGORIES,
  FACTOR_CONSUMER_KINDS,
  FACTOR_EXPRESSION_KINDS,
  FACTOR_OPERATOR_ARITY,
  FACTOR_STATUSES,
  FACTOR_VERSION_LIFECYCLE_STATES,
  FORBIDDEN_MONOLITHIC_SHARD_DIGESTS,
  LIVE_BAR_FIELDS,
  LIVE_ROLLING_OPERATORS,
  LIVE_SNAPSHOT_FIELDS,
  LIVE_STATELESS_OPERATORS,
  RUST_FACTOR_AST_CONTRACT,
  buildProtectedWindowBoundaryPayload,
  canonicalJsonBoundary,
  canonicalizeJsonStringFactor,
  collectAllActiveDynamicBoundaryWindows,
  collectVerifiedBoundaryRestrictedDigests,
  compareFactorAdmissionReviewEntries,
  compareFactorCombinedStateEvents,
  computeCanonicalFactorDefinitionDigest,
  computeFactorFactoryRunDigest,
  computeFactorVersionImmutabilityDigest,
  computeProtectedWindowBoundaryDigest,
  detectInlineMatrixOrWeightBlob,
  hashRestrictedRefId,
  normalizeAdmissionOutcomeToLifecycleState,
  queries,
  resolveDatasetBoundaryProjection,
  sha256HexBoundary,
  textReferencesRestrictedDigest,
  validateFactorAst,
  validateFactorDefinitionSpecJson,
  validateFactorExpressionAstJson,
  validateFactorFactoryBaselineContextJson,
  validateFactorFactoryCandidateLedgerJson,
  validateFactorHorizonMappingJson,
  validateFactorIncrementalValueJson,
  validateFactorTransformConfigJson,
  validateProtectedWindowBoundaryRecord,
  validateReferenceUriOnly,
  validateStrategyConfigJson,
  windowViolatesDynamicBoundaries,
};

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
