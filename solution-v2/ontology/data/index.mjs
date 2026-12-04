// Data Resource: where data is, whether it may be used, its versions, quality and the history of who looked at it.
// Market detail, order books, feature matrices and training data stay in their stores; only their identities are here.
import { count, domain, entity, field, flag, instant, lifecycle, list, oneOf, ref, refs, sha256, text } from '../define.mjs';

export const data = domain('Data', '数据资源', 'Where data is, whether it may be used, its versions, quality and the history of who looked at it', [
  entity('DataSource', 'Data Source', 'Where data comes from: vendor, owner, license, connection, reach and update frequency', {
    id: 'dataSourceId',
    vendor: field('Vendor'), dataOwner: field('Owner of the data', text, true), license: field('License'),
    connectionRid: field('Data Connection or Source'), accessScope: field('Who may reach it'), updateFrequency: field('How often it is updated'),
  }),
  entity('Dataset', 'Dataset', 'A business dataset: asset class, venue, granularity, schema and who maintains it', {
    id: 'datasetId',
    dataSourceRef: ref('DataSource', 'datasets', 'Source', 'DataSourceProvides'),
    assetClass: field('Asset class'), venue: field('Venue'), granularity: field('Granularity'), schemaRef: field('Schema'), maintainer: field('Who maintains it'),
  }),
  entity('DatasetVersion', 'Dataset Version', 'An immutable snapshot: what it covers, as of when, its hash, where it is stored and where it came from', {
    id: 'snapshotId',
    datasetRef: ref('Dataset', 'versions', 'Dataset', 'DatasetHasVersion'),
    coverageFrom: field('Covers from', instant), coverageTo: field('Covers until', instant), asOf: field('As of', instant, true),
    version: field('Version', text, true), hash: field('Hash', sha256, true),
    storageRef: ref('StorageResource', 'datasetVersions', 'Where it is stored'), lineage: field('Lineage'),
  }),
  entity('DataQualityReport', 'Data Quality Report', 'Completeness, duplicates, gaps, order, anomalies, clocks and coverage of one snapshot', {
    id: 'reportId',
    datasetVersionRef: ref('DatasetVersion', 'qualityReports', 'Snapshot', 'DatasetVersionAssessedBy'),
    completeness: field('Completeness'), duplicates: field('Duplicates', count), missing: field('Missing', count), outOfOrder: field('Out of order', count),
    anomalies: field('Anomalies'), clockConsistency: field('Clock consistency'), coverage: field('Coverage'),
    result: field('Result', oneOf('pass', 'fail'), true), reportRef: field('Report'),
  }),
  entity('DataUsagePolicy', 'Data Usage Policy', 'What a dataset may be used for, where it may reside, whether it may be traded on, how long it is kept', {
    id: 'policyId',
    datasetRefs: refs('Dataset', 'usagePolicies', 'Datasets it governs'),
    purposes: field('Purposes it may be used for', list(text)), residency: field('Where it may reside'), tradingPermitted: field('May be traded on', flag),
    retention: field('How long it is kept'), researchRestrictions: field('Limits on research access'),
  }),
  entity('ValidationSplit', 'Validation Split', 'Train, validation and holdout ranges of one snapshot, the rule that made them, and whether they are frozen', {
    id: 'splitId',
    datasetVersionRef: ref('DatasetVersion', 'splits', 'Snapshot', 'ValidationSplitReferences'),
    role: field('Role', oneOf('train', 'validation', 'holdout'), true), rangeFrom: field('From', instant, true), rangeTo: field('Until', instant, true),
    rule: field('Rule that made it'), frozen: field('Frozen', flag, true),
  }),
  entity('DataExposureRecord', 'Data Exposure Record', 'Who used which snapshot, over which range, for which Study or Experiment, and why. Never removed', {
    id: 'exposureId',
    principalRef: field('Principal in Foundry IAM', text, true),
    studyRef: ref('Study', 'exposures', 'Study'), experimentRef: ref('Experiment', 'exposures', 'Experiment'),
    datasetVersionRef: ref('DatasetVersion', 'exposures', 'Snapshot'), splitRef: ref('ValidationSplit', 'exposures', 'Split'),
    rangeFrom: field('From', instant, true), rangeTo: field('Until', instant, true), purpose: field('Purpose', text, true), exposedAt: field('Exposed at', instant, true),
  }),
  entity('DataPreparationRequest', 'Data Preparation Request', 'Data preparation that needs another team, an approval, or tracking over time', {
    id: 'requestId',
    studyRef: ref('Study', 'dataPreparations', 'Study'), datasetRef: ref('Dataset', 'preparations', 'Dataset'),
    requestedBy: field('Requested by', text, true), qualityReportRef: ref('DataQualityReport', 'preparations', 'Acceptance report'),
    state: lifecycle('Where the preparation stands', ['Requested', 'AwaitingPermission', 'Preparing', 'QualityReview', 'Accepted', 'Rejected']),
  }),
]);
