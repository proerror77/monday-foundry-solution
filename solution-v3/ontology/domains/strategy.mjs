// 域 3：策略剧本编译与前线 Rust 派发控制域（3 个核心对象）
// PlaybookProgram（绑定 Rust 4 大通用执行原语，彻底告别按币对写死的死脚本） -> TradingMandate（期望态驻场令） <-> ExecutionReceipt（宿主机验签观测回执）
import { timeSeriesJsonSchema } from '@mdn-foundry/engine/packages/ontology/time-series.js';
import {
  count, derivedField, domain, entity, field, flag, history, inlineTimeSeries, lifecycle, list,
  oneOf, ref, refs, reqRef, sharedField, structField, text, timeSeriesRef, ui, valueField,
} from '../define.mjs';
import { reviewableImpl } from '../interfaces.mjs';

export const strategyDomain = domain(
  'Strategy',
  '策略剧本与前线派发',
  'Ontology 大脑编译生成的通用策略剧本（驱动 Rust 4 大高速执行原语内核）、前线 ECS 驻场作战令与宿主机独立验签回执',
  [
    entity('PlaybookProgram', '策略剧本程序', 'Ontology 编译生成、可直接打包为 monday.runtime_bundle.v1 驱动 Rust 4 大通用高速执行原语的参数化规则与模型程序（零硬编码币对死脚本）', {
      id: 'programId',
      bitemporal: true,
      studyRef: ref('Study', 'programs', '孵化该策略剧本的源头投研课题', 'PlaybookProgramStudy', ui('源头投研课题', '关联关系')),
      baselineProgramRef: ref('PlaybookProgram', 'challengers', '本剧本挑战的现役 Champion 基准剧本（设置后盲测放行须通过配对超额与回撤比门禁）', 'PlaybookProgramBaseline', ui('挑战基准剧本 (Champion)', '关联关系')),
      primaryEvaluationRef: ref('EvaluationReport', 'promotedPrograms', '准入绑定的独立盲测评估报告', 'PlaybookProgramEvaluation', ui('准入评估报告', '关联关系')),
      targetUnderlyingRefs: refs('Underlying', 'programs', '剧本作用的标的集合', 'PlaybookProgramUnderlyings', ui('目标标的集合', '关联关系')),
      addressedDirectiveRefs: refs('LearningDirective', 'addressingPrograms', '已显式遵守的历史决策教训集合', 'PlaybookProgramDirectives', ui('已遵守历史教训', '关联关系')),
      archetype: field('绑定的 Rust 通用高速执行原语内核', oneOf(
        'TargetExposure',
        'ContinuousQuoting',
        'SynchronizedMultiLeg',
        'AtomicOnchain',
      ), true, ui('Rust 执行原语内核', '剧本内核', { prominent: true })),
      paradigm: field('适用交易范式', oneOf(
        'trend_alpha', 'cross_arb_carry', 'hft_microstructure', 'onchain_mev', 'prediction_parity', 'risk_rebalance',
      ), true, ui('交易范式', '剧本内核')),
      strategyFamily: field('策略家族标识（用于同家族基准锚点可比性校验，防止跨家族错误绑定 baselineProgramRef）', text, false, ui('策略家族', '剧本内核')),
      isBaselineAnchor: field('是否显式声明为基准对照锚点剧本（非锚点挑战者在已有基准时必须绑定 baselineProgramRef）', flag, false, ui('基准对照锚点', '剧本内核')),
      upstreamHealth: field('上游数据快照、训练模型与独立评估健康状态（失效时自动沿图传染并阻断下游晋升）', oneOf(
        'healthy', 'model_invalidated', 'data_stale', 'evaluation_failed',
      ), false, ui('上游血缘健康态', '剧本内核', { prominent: true })),
      mandateCount: derivedField(
        '当前加载该剧本的前线驻场作战令数量',
        count,
        { op: 'linked', path: [{ link: 'mandates' }], aggregate: 'count' },
        ui('在役作战令数量', '剧本内核'),
      ),
      objective: field('核心经济逻辑与收益来源说明', text, true, ui('策略逻辑与收益来源', '策略规格')),
      applicableRegimes: field('允许激活该剧本的市场体制白名单（体制滑出时大脑自动挂起）', list(oneOf(
        'normal', 'trending', 'mean_reverting', 'toxic_flow_spike', 'chain_congested', 'pre_resolution_jump',
      )), false, ui('适用市场体制白名单', '策略规格')),
      executionRules: structField('高频毒流护栏、库存偏斜惩罚、多腿失败毫秒自救与链上竞价规则', 'PlaybookExecutionSpec', true, ui('执行护栏与应急规则', '策略规格')),
      modelArtifactResourceId: field('绑定的 Foundry 原生 ModelArtifact 资源 ID（Colab GPU / ACK 训练产出）', text, false, ui('绑定模型产物 ID', '编译与产物摘要')),
      factorAstJson: field('可由 Rust factor-dsl 直接执行的 FactorAst (Terminal/Call) 公式语法树 JSON（严禁混放策略配置）', text, false, ui('因子 AST 表达式', '编译与产物摘要')),
      strategyConfigJson: field('策略非公式参数配置 JSON（与可执行因子 AST 严格单列，如持有期、阈值、仓位倍数与模型超参）', text, false, ui('策略配置参数 JSON', '编译与产物摘要')),
      codeDigest: valueField('Rust 执行内核二进制或规则版本 SHA-256', 'Sha256Digest', true, ui('代码版本 SHA-256', '编译与产物摘要')),
      parameterDigest: valueField('参数与成本契约 SHA-256', 'Sha256Digest', false, ui('参数契约 SHA-256', '编译与产物摘要')),
      bundleDigest: valueField('签发 monday.runtime_bundle.v1 摘要', 'Sha256Digest', false, ui('运行包 SHA-256', '编译与产物摘要')),
      sealedEvaluationConclusion: field('独立评估官签发的无泄漏盲测裁定结论（不暴露盲测明细指标，供风控与派发门禁核验）', oneOf(
        'meets_objectives', 'does_not_meet', 'inconclusive',
      ), false, ui('独立盲测结论', '独立盲测签章')),
      sealedEvaluationHash: valueField('独立评估官签发的无泄漏盲测放行 SHA-256 摘要（写入 monday.runtime_bundle.v1）', 'Sha256Digest', false, ui('盲测放行凭证哈希', '独立盲测签章')),
      sealedEvaluationEvidenceDigest: valueField('签发盲测放行凭证时绑定的独立评估证据 SHA-256 摘要', 'Sha256Digest', false, ui('盲测报告证据哈希', '独立盲测签章')),
      sealedEvaluationAttestedBy: field('签发盲测放行凭证的独立评估主体', text, false, ui('盲测签发主体', '独立盲测签章')),
      sealedEvaluationAttestedAt: valueField('签发盲测放行凭证的 UTC 时间', 'UtcTimestamp', false, ui('盲测签发时间', '独立盲测签章')),
      knownAt: sharedField('knownAt', false, ui('系统获知时间', '时间与证据')),
      interfaces: {
        EvidenceBacked: {
          properties: {
            evidenceDigest: 'codeDigest',
            knownAt: 'knownAt',
          },
          links: {},
          actions: {},
        },
        Reviewable: reviewableImpl('reviews'),
      },
    }),

    entity('ExecutionReceipt', '前线执行回执', '前线 ECS 上的 Rust 守护进程（monday-executor / Shadow 监控器）验签执行后回写的不可伪造观测态凭证（防止大脑与前线脑裂）', {
      id: 'receiptId',
      mandateRef: history('TradingMandate', '所属前线驻场作战令主键（仅保留 history 标量主键，不建随时间无限扇出的关系边；最新回执指针由 TradingMandateLastReceipt 维护）', 'ExecutionReceiptMandate', ui('所属驻场作战令', '关联锚点')),
      operationId: field('宿主机受控操作标识（如 monday-executor:ActivateStrategy）', text, true, ui('受控操作指令', '回执状态', { prominent: true })),
      status: field('宿主机实测运行状态', text, true, ui('实测运行状态', '回执状态', { prominent: true })),
      sequence: field('单调递增回执序号', count, true, ui('回执序号', '回执状态')),
      providerRef: field('云厂商与节点命名空间（如 aliyun-tyo-ecs）', text, true, ui('宿主机节点域', '宿主机身份')),
      externalId: field('前线 systemd 单元或运行会话标识', text, true, ui('进程/服务单元名', '宿主机身份')),
      computeEndpointResourceId: field('关联的 Foundry 原生 ComputeEndpoint 资源 ID', text, false, ui('计算端点资源 ID', '宿主机身份')),
      observedAt: sharedField('eventAt', true, ui('宿主机回报时间', '时间与证据', { prominent: true })),
      verifiedSource: sharedField('sourceSystem', true, ui('验签来源系统', '时间与证据')),
      payloadDigest: sharedField('evidenceDigest', true, ui('宿主机实测配置 SHA-256', '时间与证据')),
      evidenceDigest: valueField('宿主机脱敏执行证据规范化 JSON 的 SHA-256', 'Sha256Digest', false, ui('脱敏执行证据 SHA-256', '时间与证据')),
      interfaces: {
        EvidenceBacked: {
          // The interface requires a digest even for receipts that predate host evidence.
          properties: {
            evidenceDigest: 'payloadDigest',
            sourceSystem: 'verifiedSource',
            knownAt: 'observedAt',
          },
          links: {},
          actions: {},
        },
      },
    }),

    entity('TradingMandate', '前线驻场作战令', 'Ontology 大脑下派给前端云 ECS Rust 引擎的驻场指令单（绑定剧本、授权市场子图、保证金账户、硬风控契约及期望态 vs 观测态闭环）', {
      id: 'mandateId',
      bitemporal: true,
      programRef: reqRef('PlaybookProgram', 'mandates', '加载的策略剧本程序', 'TradingMandateProgram', ui('加载策略剧本', '关联关系')),
      portfolioRef: reqRef('Portfolio', 'mandates', '归属投资组合', 'TradingMandatePortfolio', ui('归属投资组合', '关联关系')),
      marginAccountRefs: refs('MarginAccount', 'mandates', '授权调用的保证金账户或链上钱包', 'TradingMandateMarginAccounts', ui('授权保证金账户', '关联关系')),
      targetMarketRefs: refs('Market', 'mandates', '授权实时订阅与执行的具体市场/盘口集合', 'TradingMandateMarkets', ui('授权目标市场', '关联关系')),
      riskPolicyRef: reqRef('RiskPolicy', 'mandates', '强制绑定的硬风控契约', 'TradingMandateRiskPolicy', ui('绑定硬风控契约', '关联关系')),
      lastReceiptRef: ref('ExecutionReceipt', 'mandates', '最新前线执行回执', 'TradingMandateLastReceipt', ui('最新执行回执', '关联关系')),
      lastTelemetryRef: ref('ExecutionTelemetry', 'latestForMandates', '最新执行质量遥测指针（O(1) 1:1 指针，防历史遥测边扇出）', 'TradingMandateLastTelemetry', ui('最新执行遥测', '关联关系')),
      state: lifecycle('前线驻场作战令状态机（支持 Shadow 侦察 -> Paper 实战 -> LiveGuarded 实盘及体制/毒流自动挂起）', [
        'Draft',
        'ShadowProbing',
        'PaperSimulating',
        'AwaitingApproval',
        'Authorized',
        'Activating',
        'LiveGuarded',
        'PausedByRegimeOrRisk',
        'SuspensionRequested',
        'Suspended',
        'RetirementRequested',
        'Retired',
        'ActivationFailed',
      ], ui('生命周期阶段', '运行与对齐态', { prominent: true })),
      environment: field('驻场执行档位', oneOf('shadow', 'paper', 'live_small', 'live'), true, ui('运行环境档位', '运行与对齐态', { prominent: true })),
      desiredState: field('大脑期望运行态', oneOf('active', 'suspended', 'retired'), true, ui('期望运行态', '运行与对齐态')),
      observedState: field('前线实测回读运行态', oneOf('active', 'suspended', 'retired', 'unknown'), true, ui('实测回读态', '运行与对齐态')),
      syncDriftStatus: field('大脑期望态与前线观测态、配置摘要及心跳的新鲜对齐状态', oneOf(
        'in_sync', 'state_mismatch', 'digest_mismatch', 'heartbeat_lost', 'unknown',
      ), false, ui('状态对齐与心跳', '运行与对齐态', { prominent: true })),
      heartbeatAgeSeconds: field('前线最新心跳距今秒数（超过 120 秒判定失联）', count, false, ui('心跳延迟 (秒)', '运行与对齐态')),
      allocatedCapital: structField('授权动用资金或测算本金上限', 'MoneyAmount', true, ui('授权资金上限', '资金与派发配置')),
      computeEndpointResourceId: field('派驻的 Foundry 原生前端 ECS ComputeEndpoint 资源 ID', text, true, ui('派驻计算节点', '资金与派发配置')),
      candidateBundleResourceId: field('签发的 Foundry 原生 CandidateBundle 资源 ID', text, false, ui('候选发布包 ID', '资金与派发配置')),
      requestedBy: field('发起或最后变更该作战令的主体身份', text, true, ui('指令签发人', '资金与派发配置')),
      configDigest: valueField('编译后的运行配置与风控包 SHA-256 摘要', 'Sha256Digest', true, ui('期望配置 SHA-256', '资金与派发配置')),
      observedDigest: valueField('前线宿主机实测运行的配置/签名包 SHA-256 摘要（与 configDigest 失配触发漂移告警）', 'Sha256Digest', false, ui('实测运行 SHA-256', '资金与派发配置')),
      riskState: field('风控健康摘要', text, false, ui('风控健康摘要', '风控与毒流监测')),
      blockingRegimeCount: derivedField(
        '授权市场中最新体制为毒流、拥堵或结算前跳变的数量',
        count,
        {
          op: 'linked', path: [{ link: 'targetMarkets' }], aggregate: 'count',
          where: { op: 'in', field: 'lastRegimeState', values: ['toxic_flow_spike', 'chain_congested', 'pre_resolution_jump'] },
        },
        ui('最新异常体制数', '风控与毒流监测'),
      ),
      reviewCount: derivedField(
        '挂载在该作战令上的异常复核工单数',
        count,
        { op: 'linked', path: [{ link: 'reviews' }], aggregate: 'count' },
        ui('关联异常工单数', '风控与毒流监测'),
      ),
      riskProfile: structField('该作战令当前承载的多维风险向量', 'RiskVectorSpec', false, ui('多维风险敞口', '风控与毒流监测')),
      netBpsSeriesRef: timeSeriesRef('绑定 Foundry 原生滚动净收益曲线（bps）', ui('滚动净收益时序 (bps)', '风控与毒流监测')),
      markout16sSeries: inlineTimeSeries('近期成交后 16 秒逆向选择 Markout 时序（bps）', ui('16s Markout 采样时序', '风控与毒流监测')),
      markout16sAvg5: derivedField(
        '5 窗口滚动平均 16 秒 Markout（低于 0 表示遭受毒流逆向收割）',
        timeSeriesJsonSchema,
        { op: 'timeseries', property: 'markout16sSeries', aggregate: 'avg', window: { size: 5, step: 1 } },
        ui('5 窗口滚动 16s Markout', '风控与毒流监测'),
      ),
      observedAt: sharedField('eventAt', false, ui('最近心跳时间', '时间与证据')),
      retiredAt: valueField('作战令正式退役归档时间', 'UtcTimestamp', false, ui('退役归档时间', '时间与证据', {
        visibleWhenField: 'state',
        visibleWhenEquals: 'Retired',
      })),
      interfaces: {
        RiskBearing: { properties: { riskState: 'state' }, links: {}, actions: {} },
        Reviewable: reviewableImpl('reviews'),
      },
    }),
  ],
);
