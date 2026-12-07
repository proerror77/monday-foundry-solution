// What V2 takes from Foundry instead of building it again. Each entry names the engine modules and services it uses, so a
// check can prove that the pinned engine has them. Being there does not mean being configured or permitted.
export const NATIVE = [
  { capability: 'Ontology schema, type groups and Agent profiles', use: 'Domains, objects, relations and discoverable operations', schema: ['typeGroups', 'agentProfiles', 'structTypes'] },
  { capability: 'Machinery models, execution and process logs', use: 'lifecycles, related subprocesses, conditions and metrics', modules: ['ontology/process-definition.js', 'runtime/machinery-execution.js'] },
  { capability: 'Automate and cognitive workflow', use: 'rules on committed events and object conditions; reviewed proposals', modules: ['runtime/automation.js', 'runtime/cognitive-workflow.js'], services: ['save_rule'] },
  { capability: 'Action effects, Source webhooks and inbound listeners', use: 'governed dispatch, callbacks and receipts', modules: ['runtime/action-webhooks.js', 'runtime/inbound-listeners.js'] },
  { capability: 'Resource Catalog', use: 'native identities of resources and their dependencies', modules: ['runtime/resource-catalog.js'], services: ['list_resources', 'resource_lineage'] },
  { capability: 'Compute Registry', use: 'external models, optimizers and GPU jobs, called synchronously or with a callback', modules: ['runtime/compute-registry.js'], services: ['set_compute_endpoint_status'] },
  { capability: 'Data Connections and Pipelines', use: 'governed connections, input snapshots and lineage', modules: ['runtime/data-connections.js', 'runtime/pipelines.js'], services: ['register_data_connection', 'capture_input_snapshot', 'register_pipeline', 'run_pipeline', 'trace_object_lineage'] },
  { capability: 'Time series', use: 'readings beside the objects they belong to', modules: ['runtime/time-series-sync.js'], services: ['ingest_time_series', 'read_time_series'] },
  { capability: 'Scenario and review', use: 'candidate configurations, portfolio risk trials and independent approval, without real side effects', modules: ['runtime/scenario-evaluation.js'] },
  { capability: 'Decision policy and decision loop', use: 'decisions and what was observed after them', schema: ['decisionPolicies'] },
  { capability: 'Solution packages and installation', use: 'V2 delivered and reviewed as its own Solution', modules: ['runtime/installation.js', 'runtime/solution-packages.js'], services: ['install_solution_package'] },
  { capability: 'Resource reservations and provider budgets', use: 'reserved resources and budgets; never instead of native risk or cloud IAM', modules: ['runtime/resource-reservations.js'] },
];
