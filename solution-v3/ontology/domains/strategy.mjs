// 域 3：可执行剧本编译与前线 Rust 派发控制域（3 个核心对象）
// PlaybookProgram（绑定 Rust 4 大通用执行原语，彻底告别按币对写死的死脚本） -> TradingMandate（期望态驻场令） <-> ExecutionReceipt（宿主机验签观测回执）
import { timeSeriesJsonSchema } from '@mdn-foundry/engine/packages/ontology/time-series.js';
import {
  count, derivedField, domain, entity, field, history, inlineTimeSeries, lifecycle, list,
  oneOf, ref, refs, reqRef, sharedField, structField, text, timeSeriesRef, valueField,
} from '../define.mjs';
import { reviewableImpl } from '../interfaces.mjs';

export const strategyDomain = domain(
  'Strategy',
  '可执行剧本与前线派发',
  'Ontology 大脑编译生成的通用可执行剧本（驱动 Rust 4 大高速执行原语内核）、前线 ECS 驻场作战令与宿主机独立验签回执',
  [
    entity('PlaybookProgram', '可执行剧本程序', 'Ontology 编译生成、可直接打包为 monday.runtime_bundle.v1 驱动 Rust 4 大通用高速执行原语的参数化规则与模型程序（零硬编码币对死脚本）', {
      id: 'programId',
      bitemporal: true,
      archetype: field('绑定的 Rust 通用高速执行原语内核', oneOf(
        'TargetExposure',
        'ContinuousQuoting',
        'SynchronizedMultiLeg',
        'AtomicOnchain',
      ), true),
      paradigm: field('适用交易范式', oneOf(
        'trend_alpha', 'cross_arb_carry', 'hft_microstructure', 'onchain_mev', 'prediction_parity', 'risk_rebalance',
      ), true),
      targetUnderlyingRefs: refs('Underlying', 'programs', '剧本作用的标的原语集合', 'PlaybookProgramUnderlyings'),
      addressedDirectiveRefs: refs('LearningDirective', 'addressingPrograms', '已显式遵守的历史决策教训集合', 'PlaybookProgramDirectives'),
      objective: field('核心经济逻辑与收益来源说明', text, true),
      factorAstJson: field('可由 Rust factor-dsl 直接执行的公式/公允价语法树 JSON（适用时）', text),
      executionRules: structField('高频毒流护栏、库存偏斜惩罚、多腿失败毫秒自救与链上竞价规则', 'PlaybookExecutionSpec', true),
      applicableRegimes: field('允许激活该剧本的市场体制白名单（体制滑出时大脑自动挂起）', list(oneOf(
        'normal', 'trending', 'mean_reverting', 'toxic_flow_spike', 'chain_congested', 'pre_resolution_jump',
      ))),
      modelArtifactResourceId: field('绑定的 Foundry 原生 ModelArtifact 资源 ID（Colab GPU / ACK 训练产出）', text),
      codeDigest: valueField('Rust 执行内核二进制或规则版本 SHA-256', 'Sha256Digest', true),
      parameterDigest: valueField('参数与成本契约 SHA-256', 'Sha256Digest'),
      bundleDigest: valueField('签发 monday.runtime_bundle.v1 摘要', 'Sha256Digest'),
      upstreamHealth: field('上游数据快照、训练模型与独立评估健康状态（失效时自动沿图传染并阻断下游晋升）', oneOf(
        'healthy', 'model_invalidated', 'data_stale', 'evaluation_failed',
      )),
      sealedEvaluationConclusion: field('独立评估官签发的无泄漏盲测裁定结论（不暴露盲测明细指标，供风控与派发门禁核验）', oneOf(
        'meets_objectives', 'does_not_meet', 'inconclusive',
      )),
      sealedEvaluationHash: valueField('独立评估官签发的无泄漏盲测放行 SHA-256 摘要（写入 monday.runtime_bundle.v1）', 'Sha256Digest'),
      sealedEvaluationEvidenceDigest: valueField('签发盲测放行凭证时绑定的独立评估证据 SHA-256 摘要', 'Sha256Digest'),
      sealedEvaluationAttestedBy: field('签发盲测放行凭证的独立评估主体', text),
      sealedEvaluationAttestedAt: valueField('签发盲测放行凭证的 UTC 时间', 'UtcTimestamp'),
      knownAt: sharedField('knownAt', false),
      mandateCount: derivedField(
        '当前加载该剧本的前线驻场作战令数量',
        count,
        { op: 'linked', path: [{ link: 'mandates' }], aggregate: 'count' },
      ),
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

    entity('ExecutionReceipt', '宿主机验签执行回执', '前线 ECS 上的 Rust 守护进程（monday-executor / Shadow 监控器）验签执行后回写的不可伪造观测态凭证（防止大脑与前线脑裂）', {
      id: 'receiptId',
      mandateRef: history('TradingMandate', '所属前线驻场作战令主键（仅保留 history 标量主键，不建随时间无限扇出的关系边；最新回执指针由 TradingMandateLastReceipt 维护）', 'ExecutionReceiptMandate'),
      operationId: field('宿主机受控操作标识（如 monday-executor:ActivateStrategy）', text, true),
      externalId: field('前线 systemd 单元或运行会话标识', text, true),
      providerRef: field('云厂商与节点命名空间（如 aliyun-tyo-ecs）', text, true),
      computeEndpointResourceId: field('关联的 Foundry 原生 ComputeEndpoint 资源 ID', text),
      status: field('宿主机实测运行状态', text, true),
      sequence: field('单调递增回执序号', count, true),
      observedAt: sharedField('eventAt', true),
      payloadDigest: sharedField('evidenceDigest', true),
      verifiedSource: sharedField('sourceSystem', true),
      interfaces: {
        EvidenceBacked: {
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

    entity('TradingMandate', '前线驻场作战令', 'Ontology 大脑下派给前端云 ECS Rust 引擎的驻场指令单（绑定剧本、授权市场子图、隔离保证金账户、硬风控契约及期望态 vs 观测态闭环）', {
      id: 'mandateId',
      bitemporal: true,
      programRef: reqRef('PlaybookProgram', 'mandates', '加载的可执行剧本程序', 'TradingMandateProgram'),
      portfolioRef: reqRef('Portfolio', 'mandates', '归属投资组合', 'TradingMandatePortfolio'),
      marginAccountRefs: refs('MarginAccount', 'mandates', '授权调用的隔离保证金账户或链上钱包', 'TradingMandateMarginAccounts'),
      targetMarketRefs: refs('Market', 'mandates', '授权实时订阅与执行的具体市场/池子集合', 'TradingMandateMarkets'),
      riskPolicyRef: reqRef('RiskPolicy', 'mandates', '强制绑定的硬风控契约', 'TradingMandateRiskPolicy'),
      lastReceiptRef: ref('ExecutionReceipt', 'mandates', '最新宿主机验签执行回执', 'TradingMandateLastReceipt'),
      lastTelemetryRef: ref('ExecutionTelemetry', 'latestForMandates', '最新微观执行质量与毒流遥测指针（O(1) 1:1 指针，防历史遥测边扇出）', 'TradingMandateLastTelemetry'),
      computeEndpointResourceId: field('派驻的 Foundry 原生前端 ECS ComputeEndpoint 资源 ID', text, true),
      candidateBundleResourceId: field('签发的 Foundry 原生 CandidateBundle 资源 ID', text),
      environment: field('驻场执行档位', oneOf('shadow', 'paper', 'live_small', 'live'), true),
      desiredState: field('大脑期望运行态', oneOf('active', 'suspended', 'retired'), true),
      observedState: field('前线实测回读运行态', oneOf('active', 'suspended', 'retired', 'unknown'), true),
      allocatedCapital: structField('授权动用资金或测算本金上限', 'MoneyAmount', true),
      configDigest: valueField('编译后的运行配置与风控包 SHA-256 摘要', 'Sha256Digest', true),
      observedDigest: valueField('前线宿主机实测运行的配置/签名包 SHA-256 摘要（与 configDigest 失配触发漂移告警）', 'Sha256Digest'),
      syncDriftStatus: field('大脑期望态与前线观测态、配置摘要及心跳的新鲜对齐状态', oneOf(
        'in_sync', 'state_mismatch', 'digest_mismatch', 'heartbeat_lost', 'unknown',
      )),
      heartbeatAgeSeconds: field('前线最新心跳距今秒数（超过 120 秒判定失联）', count),
      requestedBy: field('发起或最后变更该作战令的主体身份', text, true),
      observedAt: sharedField('eventAt', false),
      riskProfile: structField('该作战令当前承载的多维风险向量', 'RiskVectorSpec'),
      riskState: field('风控健康摘要', text),
      netBpsSeriesRef: timeSeriesRef('绑定 Foundry 原生滚动净收益曲线（bps）'),
      markout16sSeries: inlineTimeSeries('近期成交后 16 秒逆向选择 Markout 时序（bps）'),
      markout16sAvg5: derivedField(
        '5 窗口滚动平均 16 秒 Markout（低于 0 表示遭受毒流逆向收割）',
        timeSeriesJsonSchema,
        { op: 'timeseries', property: 'markout16sSeries', aggregate: 'avg', window: { size: 5, step: 1 } },
      ),
      reviewCount: derivedField(
        '挂载在该作战令上的异常复核工单数',
        count,
        { op: 'linked', path: [{ link: 'reviews' }], aggregate: 'count' },
      ),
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
      ]),
      interfaces: {
        RiskBearing: { properties: { riskState: 'state' }, links: {}, actions: {} },
        Reviewable: reviewableImpl('reviews'),
      },
    }),
  ],
);
