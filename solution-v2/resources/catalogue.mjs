// The resource catalogue: the types discovery feeds, the providers and adapters it reads through, and the contract of
// each operation an Agent may one day call. It names no account, project or address. Those come from discovery on the
// operator's workstation and stay out of this repository.

/**
 * The types the catalogue feeds, and what a complete discovery sets when it no longer sees one of them. A missing
 * resource is unknown, never released or stopped: absence is not evidence of either.
 */
export const CATALOGUE = {
  CloudProvider: {},
  CloudAccount: { status: 'unknown' },
  CloudScope: { lifecycleStatus: 'unknown' },
  CloudRegion: {},
  InfrastructureResource: { observedState: 'unknown' },
  ComputePool: { availability: 'unknown' },
  ComputeInstance: { runtimeStatus: 'unknown', health: 'unknown' },
  StorageResource: {},
  ResourceQuota: {},
  CredentialBinding: { rotationState: 'unknown' },
  ProviderAdapterBinding: {},
  ResourceCapability: { availabilityState: 'unknown' },
};

export const PROVIDERS = {
  gcp: { name: 'Google Cloud', providerKind: 'public_cloud', supportedResourceKinds: ['gce_instance', 'gcs_bucket', 'compute_quota', 'gce_accelerator'] },
  colab: { name: 'Google Colab', providerKind: 'colab', supportedResourceKinds: ['colab_runtime', 'colab_compute_units'] },
  aliyun: { name: 'Alibaba Cloud', providerKind: 'public_cloud', supportedResourceKinds: ['ecs_instance'] },
};

/** How each provider is reached. `verifiedWith` is the CLI version the contracts below were checked against. */
export const ADAPTERS = {
  gcp: {
    program: 'gcloud', name: 'gcloud', title: 'Google Cloud CLI', verifiedWith: '550.0.0', supportedRange: '>=550.0.0 <551.0.0', runner: 'operator workstation',
    credential: { name: 'gcloud', title: 'gcloud credentials of the operator workstation', secretRef: 'workstation:gcloud-credential-store' },
  },
  colab: {
    program: 'colab', name: 'colab-cli', title: 'Google Colab CLI', verifiedWith: '0.8.0', supportedRange: '>=0.8.0 <0.9.0', runner: 'operator workstation',
    credential: { name: 'adc', title: 'Application Default Credentials of the operator workstation', secretRef: 'workstation:application-default-credentials' },
  },
  aliyun: {
    program: 'aliyun', name: 'aliyun-cli', title: 'Alibaba Cloud CLI', verifiedWith: '3.5.1', supportedRange: '>=3.5.1 <4.0.0', runner: 'operator workstation',
    credential: { name: 'aliyun', title: 'Alibaba Cloud CLI profile of the operator workstation', secretRef: 'workstation:aliyun-cli-profile' },
  },
};

const SEMVER_RE = /^(\d+)\.(\d+)\.(\d+)$/;

/** Parses strict `MAJOR.MINOR.PATCH` semver strings; returns undefined on unparseable input. */
export function parseSemver(version) {
  if (typeof version !== 'string') return undefined;
  const m = SEMVER_RE.exec(version.trim());
  if (!m) return undefined;
  return { major: Number(m[1]), minor: Number(m[2]), patch: Number(m[3]), raw: m[0] };
}

/**
 * Evaluates a detected CLI version against `ADAPTERS[provider].verifiedWith`:
 * - For `>= 1.0.0` (e.g. `gcloud 550.0.0`): same major version and `>= verifiedWith` (`>=550.0.0 <551.0.0`).
 * - For `0.x` pre-1.0 (e.g. `colab 0.8.0`): same `0.minor` and `patch >= verifiedWith.patch` (`>=0.8.0 <0.9.0`).
 * Records both `detectedVersion` and `verifiedWith` and emits a non-fatal warning on compatible drift.
 */
export function checkAdapterVersion(provider, detectedVersion) {
  const adapter = ADAPTERS[provider];
  if (!adapter) throw new Error(`Unknown adapter provider: ${provider}`);
  const base = parseSemver(adapter.verifiedWith);
  const detected = parseSemver(detectedVersion);
  const supportedRange = adapter.supportedRange ?? (base.major === 0
    ? `>=${base.raw} <0.${base.minor + 1}.0`
    : `>=${base.raw} <${base.major + 1}.0.0`);

  if (!detected) {
    return {
      compatible: false,
      exactMatch: false,
      detectedVersion: detectedVersion ?? undefined,
      verifiedWith: adapter.verifiedWith,
      supportedRange,
      reason: `Unparseable ${adapter.name} version "${detectedVersion ?? 'unknown'}" (verifiedWith ${adapter.verifiedWith}, supported ${supportedRange})`,
    };
  }
  const exactMatch = detected.raw === base.raw;
  const compatible = base.major === 0
    ? (detected.major === 0 && detected.minor === base.minor && detected.patch >= base.patch)
    : (detected.major === base.major && (detected.minor > base.minor || (detected.minor === base.minor && detected.patch >= base.patch)));

  if (!compatible) {
    return {
      compatible: false,
      exactMatch: false,
      detectedVersion: detected.raw,
      verifiedWith: adapter.verifiedWith,
      supportedRange,
      reason: `${adapter.name} version ${detected.raw} is outside supported range ${supportedRange} (verifiedWith ${adapter.verifiedWith})`,
    };
  }
  return {
    compatible: true,
    exactMatch,
    detectedVersion: detected.raw,
    verifiedWith: adapter.verifiedWith,
    supportedRange,
    ...(exactMatch ? {} : {
      warning: `Detected ${adapter.name} ${detected.raw} differs from verifiedWith ${adapter.verifiedWith} (compatible within ${supportedRange})`,
    }),
  };
}

const object = (properties, required = Object.keys(properties)) => ({ type: 'object', additionalProperties: false, required, properties });
const text = { type: 'string' };
const session = { type: 'string', pattern: '^[a-z0-9][a-z0-9-]{0,39}$', description: 'Session name: the ComputeLease id' };
const jobId = { type: 'string', pattern: '^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$', description: 'ComputeJob id' };
const environmentSpecId = { type: 'string', pattern: '^[A-Za-z0-9][A-Za-z0-9._:/-]{0,119}$', description: 'ResearchEnvironmentSpec id' };
const receipt = object({ receiptId: text, externalId: text, status: text, observedAt: text });

/**
 * One operation each. `executor` names what runs it today; an operation without one is a contract only and is never
 * callable. The Colab operations follow the architecture, section 4.6.
 */
export const CAPABILITIES = [
  {
    provider: 'gcp', operation: 'DiscoverCloudResources', title: 'Discover Google Cloud resources', version: '1.0.0', executor: 'discovery',
    safetyClass: 'read_only', executionMode: 'sync', requiredPermissions: ['resourcemanager.projects.get', 'resourcemanager.projects.getIamPolicy', 'billing.resourceAssociations.list', 'compute.instances.list', 'compute.regions.get', 'compute.projects.get', 'compute.acceleratorTypes.list', 'storage.buckets.list'],
    resourceSelector: 'provider gcp; the projects and regions onboarded on the operator workstation',
    input: object({ project: text, regions: { type: 'array', items: text } }), output: object({ runId: text, complete: { type: 'boolean' } }),
    idempotency: 'Read only. A repeat appends a new run and changes nothing at the provider',
    resultVerification: 'Every command is kept with its exit code and the SHA-256 of its output. Output that does not parse yields no fact. A resource a complete run no longer sees is unknown',
  },
  {
    provider: 'colab', operation: 'DiscoverComputeCapabilities', title: 'Discover Colab compute', version: '1.0.0', executor: 'discovery',
    safetyClass: 'read_only', executionMode: 'sync', requiredPermissions: ['openid', 'userinfo.email', 'colaboratory'],
    resourceSelector: 'provider colab; the Google account the workstation credential reaches',
    input: object({}), output: object({ runId: text, complete: { type: 'boolean' } }),
    idempotency: 'Read only. A repeat appends a new run and changes nothing at the provider',
    resultVerification: 'CLI version, account, assigned runtimes and compute-unit balance as the CLI prints them. What does not parse yields no fact',
  },
  {
    provider: 'colab', operation: 'AllocateCompute', title: 'Allocate a Colab runtime', version: '1.0.0', executor: 'colab-compute',
    safetyClass: 'sandbox_compute', executionMode: 'sync', requiredPermissions: ['userinfo.email', 'colaboratory'],
    resourceSelector: 'a Colab compute pool: CPU, GPU or TPU, standard or high memory',
    input: object({ session, accelerator: { enum: ['NONE', 'T4', 'L4', 'G4', 'H100', 'A100', 'V5E1', 'V6E1'] }, highMemory: { type: 'boolean' } }),
    output: object({ endpoint: text, accelerator: text, shape: text, receipt }),
    idempotency: 'The session name is the lease id. A session of that name that is already assigned is this allocation; a second one is never requested',
    resultVerification: '`colab sessions` lists the endpoint with the hardware asked for; otherwise the lease fails and nothing is assumed',
  },
  {
    provider: 'colab', operation: 'PrepareResearchEnvironment', title: 'Prepare a research environment on a Colab runtime', version: '1.0.0', executor: 'colab-compute',
    safetyClass: 'sandbox_compute', executionMode: 'async_readback', requiredPermissions: ['userinfo.email', 'colaboratory'],
    resourceSelector: 'an allocated Colab runtime and a ResearchEnvironmentSpec',
    input: object({ session, environmentSpecId, lockfileDigest: text, scriptPath: text }), output: object({ environmentDigest: text, receipt }),
    idempotency: 'Installing the locked dependencies again changes nothing; the digest of what is installed is compared with the spec',
    resultVerification: 'Executed via `colab exec -s <session> -f <scriptPath> --env MONDAY_ENV_SPEC=... --env MONDAY_LOCKFILE_DIGEST=...`; a digest that differs from the spec fails the environment',
  },
  {
    provider: 'colab', operation: 'SubmitComputeJob', title: 'Run an approved job on a Colab runtime', version: '1.0.0', executor: 'colab-compute',
    safetyClass: 'sandbox_compute', executionMode: 'async_readback', requiredPermissions: ['userinfo.email', 'colaboratory'],
    resourceSelector: 'a prepared Colab research environment',
    input: object({ session, jobId, scriptPath: text, scriptDigest: text, inputDigest: text }), output: object({ status: { enum: ['accepted', 'running', 'succeeded', 'failed', 'canceled'] }, receipt }),
    idempotency: 'The job id is the request id. A job already accepted under it is not started again',
    resultVerification: 'Executed via `colab exec -s <session> -f <scriptPath> --env MONDAY_JOB_ID=... --env MONDAY_SCRIPT_DIGEST=... --env MONDAY_INPUT_DIGEST=...` after verifying local script SHA-256; accepted is not success',
  },
  {
    provider: 'colab', operation: 'ReadComputeJobStatus', title: 'Read the state of a Colab job', version: '1.0.0', executor: 'colab-compute',
    safetyClass: 'read_only', executionMode: 'sync', requiredPermissions: ['userinfo.email', 'colaboratory'],
    resourceSelector: 'an assigned Colab runtime',
    input: object({ session, jobId }, ['session']), output: object({ status: text, jobId: text, lastExecutionAt: text }, ['status']),
    idempotency: 'Read only',
    resultVerification: 'What `colab status` and `colab log` print for the session; a session the server no longer lists is unknown',
  },
  {
    provider: 'colab', operation: 'CollectArtifacts', title: 'Collect the artifacts of a Colab job', version: '1.0.0', executor: 'colab-compute',
    safetyClass: 'read_only', executionMode: 'sync', requiredPermissions: ['userinfo.email', 'colaboratory'],
    resourceSelector: 'an assigned Colab runtime and the paths a job declared',
    input: object({
      session,
      paths: { type: 'array', items: text },
      expectedDigests: { type: 'object', additionalProperties: text },
    }), output: object({ artifacts: { type: 'array', items: object({ path: text, sha256: text }) } }),
    idempotency: 'Downloading again yields the same digests or a mismatch',
    resultVerification: 'Each file is hashed where it lands; a digest the job did not declare is rejected',
  },
  {
    provider: 'colab', operation: 'CancelComputeJob', title: 'Cancel a Colab job', version: '1.0.0', executor: 'colab-compute',
    safetyClass: 'sandbox_compute', executionMode: 'sync', requiredPermissions: ['userinfo.email', 'colaboratory'],
    resourceSelector: 'an assigned Colab runtime running a job of this lease',
    input: object({ session, jobId }), output: object({ receipt }),
    idempotency: 'Cancelling a job that has ended changes nothing',
    resultVerification: 'The kernel restarts and `colab status` shows the runtime idle',
  },
  {
    provider: 'colab', operation: 'ReleaseCompute', title: 'Release a Colab runtime', version: '1.0.0', executor: 'colab-compute',
    safetyClass: 'sandbox_compute', executionMode: 'sync', requiredPermissions: ['userinfo.email', 'colaboratory'],
    resourceSelector: 'a Colab runtime allocated to this lease, never another',
    input: object({ session }), output: object({ receipt }),
    idempotency: 'Releasing a runtime that is gone changes nothing',
    resultVerification: '`colab sessions` no longer lists the endpoint, and `colab usage` shows the rate it stopped costing',
  },
  {
    provider: 'aliyun', operation: 'DiscoverCloudResources', title: 'Discover Alibaba Cloud resources', version: '1.0.0', executor: 'discovery',
    safetyClass: 'read_only', executionMode: 'sync', requiredPermissions: ['sts:GetCallerIdentity', 'ecs:DescribeInstances'],
    resourceSelector: 'provider aliyun; strictly allowlisted ECS instances (bybit-100usd-paper-tokyo only; non-allowlisted instances excluded fail-closed)',
    input: object({ regions: { type: 'array', items: text }, instanceNames: { type: 'array', items: text } }), output: object({ runId: text, complete: { type: 'boolean' } }),
    idempotency: 'Read only. A repeat appends a new run and changes nothing at the provider',
    resultVerification: 'Every command is kept with its exit code and SHA-256 digest. Strictly allowlists bybit-100usd-paper-tokyo, excludes non-allowlisted instances fail-closed, and strips/redacts all public and private IP addresses',
  },
];
