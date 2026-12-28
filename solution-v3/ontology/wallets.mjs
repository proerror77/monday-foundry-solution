// GMGN snapshots are research summaries. Raw transactions stay in the evidence archive.
import { count, entity, field, flag, instant, key, number, oneOf, reqRef, sha256, sharedField, shortText, text, ui } from './define.mjs';

const slug = { type: 'string', pattern: '^[a-z0-9_-]{1,48}$' };
const shared = {
  snapshotId: field('不可变研究快照编号', slug, true, ui('快照编号', '研究快照')),
  cohortClass: field('该快照内唯一的筛选分类', slug, true, ui('分类', '研究快照')),
  evidenceUri: field('原始数据和筛选规则的证据引用', text, true, ui('证据地址', '研究快照')),
  evidenceSha256: sharedField('evidenceDigest', true, ui('证据摘要', '研究快照')),
  knownAt: sharedField('knownAt', true, ui('系统获知时间', '研究快照')),
  sourceSystem: sharedField('sourceSystem', true, ui('数据来源', '研究快照')),
  interfaces: {
    EvidenceBacked: {
      properties: { evidenceDigest: 'evidenceSha256', knownAt: 'knownAt', sourceSystem: 'sourceSystem' },
      links: {}, actions: {},
    },
  },
};
const measurements = {
  chain: field('区块链', oneOf('sol', 'bsc'), true, ui('链', '钱包')),
  wallet: field('链上公开地址', shortText, true, ui('钱包地址', '钱包')),
  risk: field('筛查时是否命中风险标签', flag, true, ui('命中风险标签', '筛选')),
  pnl7d: field('近七天已实现盈亏（美元）', number, false, ui('近七天盈亏', '筛选')),
  pnl30d: field('近三十天已实现盈亏（美元）', number, false, ui('近三十天盈亏', '筛选')),
  pnlAll: field('可见历史已实现盈亏（美元）', number, false, ui('历史盈亏', '筛选')),
  buy30d: field('近三十天买入次数', count, false, ui('买入次数', '筛选')),
  sell30d: field('近三十天卖出次数', count, false, ui('卖出次数', '筛选')),
  pairs: field('样本内可核对的完整买卖对数', count, false, ui('完整买卖对数', '行为样本')),
  medianSeconds: field('样本持仓时长中位数（秒）', { ...number, minimum: 0 }, false, ui('持仓中位秒数', '行为样本')),
  behavior: field('样本行为标签，不代表可复制的收益', shortText, false, ui('行为分类', '行为样本')),
};
export const walletEntities = [
  entity('WalletCohort', '钱包分组', '同一不可变快照内按筛选结果划分的钱包集合', { id: 'cohortId', ...shared }),
  entity('WalletProfile', '钱包画像', '按链、地址和快照唯一标识的描述性钱包研究摘要', {
    id: 'profileId', ...shared, ...measurements,
    cohortRef: reqRef('WalletCohort', 'members', '研究快照内唯一的钱包分组', 'WalletProfileCohort', ui('所属分组', '研究快照')),
  }),
];
const properties = {
  snapshotId: slug, classification: slug, title: text, knownAt: instant, evidenceUri: text, evidenceSha256: sha256,
  profiles: {
    type: 'array', minItems: 1, maxItems: 100,
    items: {
      type: 'object', additionalProperties: false, required: ['chain', 'wallet', 'risk'],
      properties: Object.fromEntries(Object.entries(measurements).map(([name, prop]) => [name, prop.schema])),
    },
  },
};
const parameters = { type: 'object', additionalProperties: false, required: Object.keys(properties), properties };
const dependencies = { objectTypes: ['WalletProfile', 'WalletCohort'], linkTypes: ['WalletProfileCohort'] };
const apiName = 'RegisterWalletProfiles';
const description = '登记同一研究快照的一个分组及最多一百个钱包画像，原样重放不产生修订';
export const walletGuard = {
  apiName: 'CanRegisterWalletProfiles', description: '检查钱包快照的写入权限、地址、证据和行为摘要', parameters,
  dependencies, returns: { type: 'boolean' }, typeClasses: [{ kind: 'function-kind', name: 'submission-guard' }],
};
export const walletAction = {
  apiName, description, parameters, objectParameters: {}, function: apiName,
  submissionCriteria: [{
    function: walletGuard.apiName,
    arguments: Object.fromEntries(parameters.required.map(parameter => [parameter, { parameter }])),
    message: '请核对研究权限、证据摘要、钱包地址和样本指标。',
  }],
  typeClasses: [{ kind: 'domain', name: 'research' }],
};
export const walletEdit = {
  apiName, description, parameters, dependencies, edits: true,
  returns: { type: 'object', required: ['type', 'id'], additionalProperties: false, properties: { type: oneOf('WalletCohort'), id: key } },
};
