// Software & Capability: which tools, pipelines, services and operations can be called, and the receipts that prove a call.
import { count, domain, entity, field, history, instant, list, oneOf, ref, refs, sha256, text } from '../define.mjs';

export const capabilities = domain('Capability', '软件与能力', 'Which tools, pipelines, services and operations can be called, and how a call is proven', [
  entity('SoftwareArtifact', 'Software Artifact', 'An immutable container, code, model, dependency or pipeline, with its digest and provenance', {
    id: 'artifactRef',
    artifactKind: field('Kind', oneOf('container', 'code', 'model', 'dependency', 'pipeline'), true),
    version: field('Version', text, true), digest: field('Digest', sha256, true),
    storageRef: ref('StorageResource', 'artifacts', 'Where it is stored'), provenance: field('Where it came from'),
  }),
  entity('ServiceDefinition', 'Service Definition', 'A service, what it is for, and the capabilities it offers', {
    id: 'serviceId', title: 'name',
    purpose: field('Purpose', text, true), capabilityRefs: refs('ResourceCapability', 'services', 'Capabilities it offers'),
    version: field('Version'), repositoryRef: field('Repository'),
  }),
  entity('ResourceCapability', 'Resource Capability', 'One operation that can be called: its contract, binding, permissions, cost and health. Without a real binding it is not callable', {
    id: 'capabilityId',
    semanticOperation: field('Business operation, such as AllocateGpu or SubmitTrainingRun', text, true), version: field('Contract version', text, true),
    providerAdapterRef: ref('ProviderAdapterBinding', 'capabilities', 'Adapter that implements it', 'ResourceCapabilityImplementedBy'),
    endpointRid: field('Compute endpoint, Function, Source or Data Connection it is bound to'),
    resourceSelector: field('Resources it needs: kind, provider, account or scope, region, environment, hardware'),
    inputSchema: field('Input contract'), outputSchema: field('Output contract, with the receipt it expects'),
    executionMode: field('Execution mode', oneOf('sync', 'async_callback', 'async_readback'), true),
    requiredPermissions: field('Permissions it requires', list(text)),
    safetyClass: field('What it can affect', oneOf('read_only', 'sandbox_compute', 'external_mutation', 'live_financial_operation'), true),
    costPolicyRef: field('Cost, quota and approval policy'), idempotency: field('Request identity, input digest, external operation id, and retry, cancel and recovery'),
    resultVerification: field('How a result is verified: callback, status query, resource ids, digests, timeout and reconciliation'),
    availabilityState: field('Availability', oneOf('available', 'unavailable', 'unknown'), true), lastProbedAt: field('Last probed at', instant),
  }),
  entity('ProviderAdapterBinding', 'Provider Adapter Binding', 'A version of an adapter to a provider, how it executes, and what it may do', {
    id: 'adapterId',
    providerRef: ref('CloudProvider', 'adapters', 'Provider'), runnerRef: field('Who runs it'), adapterVersion: field('Version', text, true),
    executionMethod: field('Method', oneOf('api', 'cli', 'service'), true), allowedOperations: field('Operations it may perform', list(text)),
    networkPolicyRef: field('Network policy'),
    credentialBindingRefs: refs('CredentialBinding', 'adapters', 'Authorization', 'ProviderAdapterBindingAuthorizedBy'),
  }),
  entity('ExecutionReceipt', 'Execution Receipt', 'What an authoritative executor says happened to one operation. A request alone is never one', {
    id: 'receiptId',
    operationId: field('Operation', text, true), externalId: field('What the executor calls it'), providerRef: history('CloudProvider', 'Provider'),
    status: field('Status', text, true), sequence: field('Order among the receipts of its operation', count),
    observedAt: field('Observed at', instant, true), payloadDigest: field('Digest of the payload', sha256),
    artifactRefs: refs('SoftwareArtifact', 'receipts', 'Artifacts it names'), verifiedSource: field('Source that was verified'),
  }),
]);
