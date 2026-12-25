// Pure, zero-import JavaScript validator matching the exact Rust `FactorAst` (`Terminal` / `Call`)
// serde contract in `proerror77/monday`:
//   File:   rust_hft/research-core/factor-dsl/src/lib.rs
//   Commit: c2f5a2c53bd16e0cfa977c56c56f4a228fb086e2
//   Lines:  12-15 (limits), 75-144 (FactorTerminal, FactorOperator, FactorAst enums),
//           146-190 (FactorAst::validate), 192-327 (validate_live_formula & live_evaluation_steps)
//
// Exact Rust serde representation (default externally-tagged serde enums):
//   FactorTerminal::Field(String)     -> { "Field": "<non-empty string>" }
//   FactorTerminal::Constant(String)  -> { "Constant": "<string>" }
//   FactorOperator (unit variants)    -> "Add" | "Sub" | "Mul" | "Div" | "Abs" | "Log" | "Rank"
//                                      | "ZScore" | "Delta" | "Mean" | "Std"
//                                      | "GreaterThan" | "LessThan" | "IfElse"
//   FactorAst::Terminal(t)            -> { "Terminal": <FactorTerminal> }
//   FactorAst::Call { operator, args} -> { "Call": { "operator": <FactorOperator>, "args": [<FactorAst>, ...] } }
//
// Strictly rejects raw strategy configuration objects masquerading as `FactorAst` (`策略配置单列`).

export const RUST_FACTOR_AST_CONTRACT = Object.freeze({
  repo: 'proerror77/monday',
  commit: 'c2f5a2c53bd16e0cfa977c56c56f4a228fb086e2',
  file: 'rust_hft/research-core/factor-dsl/src/lib.rs',
  lines: {
    limits: '12-15',
    factorTerminal: '75-79',
    factorOperator: '81-135',
    factorAst: '137-144',
    validate: '160-190',
    validateLiveFormula: '192-327',
  },
  maxDepth: 64,
  maxNodes: 10_000,
  maxLiveHistoryRows: 10_001,
  maxLiveEvaluationSteps: 1_000_000,
  maxRollingWindow: 10_000,
});

export const FACTOR_OPERATOR_ARITY = Object.freeze({
  Abs: 1,
  Log: 1,
  Rank: 1,
  Add: 2,
  Sub: 2,
  Mul: 2,
  Div: 2,
  ZScore: 2,
  Delta: 2,
  Mean: 2,
  Std: 2,
  GreaterThan: 2,
  LessThan: 2,
  IfElse: 3,
});

export const LIVE_SNAPSHOT_FIELDS = new Set([
  'best_bid',
  'best_ask',
  'mid_price',
  'spread',
  'spread_bps',
  'bid_size',
  'ask_size',
  'book_imbalance',
  'bid_depth_top5',
  'ask_depth_top5',
  'book_imbalance_top5',
  'weighted_book_imbalance_top5',
  'near_depth_concentration_skew_top5',
  'vwap_center_deviation_top5_bps',
]);

export const LIVE_BAR_FIELDS = new Set([
  'open',
  'high',
  'low',
  'close',
  'volume',
  'trade_count',
  'bar_return',
]);

export const LIVE_STATELESS_OPERATORS = new Set([
  'Add',
  'Sub',
  'Mul',
  'Abs',
  'GreaterThan',
  'LessThan',
  'IfElse',
]);

export const LIVE_ROLLING_OPERATORS = new Set(['Delta', 'ZScore']);

const STRATEGY_CONFIG_SMELL_KEYS = new Set([
  'archetype', 'paradigm', 'horizonHours', 'predThreshold', 'maxStd', 'topK',
  'depths_bps', 'slot_mult', 'min_depth_by_regime', 'legFailurePolicy',
  'toxicityGuardMode', 'cb_mode', 'catastrophic_sl_bps', 'leverage',
  'allocation', 'allocatedCapital', 'riskPolicyRef', 'strategyFamily',
  'hyperparameters', 'arms', 'armName', 'feeBps', 'slippageBps',
]);

function isPlainObjectAst(val) {
  return val !== null && typeof val === 'object' && !Array.isArray(val);
}

// Exact Rust `f64::from_str` finite decimal syntax (no leading/trailing whitespace,
// no hex/binary/octal prefixes like 0x/0b/0o, no underscores, no NaN/inf).
const RUST_FINITE_FLOAT_RE = /^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][+-]?\d+)?$/;
// Exact Rust `usize::from_str` syntax (optional leading '+', ASCII digits only, no whitespace).
const RUST_USIZE_RE = /^\+?[0-9]+$/;

function parseFiniteRustFloat(raw) {
  if (typeof raw !== 'string' || !RUST_FINITE_FLOAT_RE.test(raw)) return null;
  const n = Number(raw);
  return Number.isFinite(n) ? n : null;
}

function parseRustRollingWindow(astNode) {
  if (!isPlainObjectAst(astNode) || !isPlainObjectAst(astNode.Terminal)) return null;
  const raw = astNode.Terminal.Constant;
  if (typeof raw !== 'string' || !RUST_USIZE_RE.test(raw)) return null;
  const w = Number(raw);
  if (!Number.isSafeInteger(w) || w < 1 || w > RUST_FACTOR_AST_CONTRACT.maxRollingWindow) return null;
  return w;
}

function computeLiveValidation(root) {
  let eventDomain = null;

  const validateLiveNode = (node) => {
    if (Object.hasOwn(node, 'Terminal')) {
      const term = node.Terminal;
      if (Object.hasOwn(term, 'Constant')) {
        if (parseFiniteRustFloat(term.Constant) === null) {
          return { ok: false, code: 'invalid_live_constant', error: `formula constant is not a finite f64: ${term.Constant}` };
        }
        return { ok: true, historyRows: 1 };
      }
      const field = term.Field;
      let current = null;
      if (LIVE_SNAPSHOT_FIELDS.has(field)) current = 'Snapshot';
      else if (LIVE_BAR_FIELDS.has(field)) current = 'Bar';
      else return { ok: false, code: 'unsupported_live_field', error: `unsupported live field: ${field}` };
      if (eventDomain !== null && eventDomain !== current) {
        return { ok: false, code: 'mixed_event_domains', error: 'formula mixes snapshot and bar fields' };
      }
      eventDomain = current;
      return { ok: true, historyRows: 1 };
    }

    const { operator, args } = node.Call;
    if (LIVE_ROLLING_OPERATORS.has(operator)) {
      const valRes = validateLiveNode(args[0]);
      if (!valRes.ok) return valRes;
      const winNodeRes = validateLiveNode(args[1]);
      if (!winNodeRes.ok) return winNodeRes;
      const w = parseRustRollingWindow(args[1]);
      if (w === null) {
        return { ok: false, code: 'invalid_rolling_window', error: 'rolling window must be a positive integer no larger than 10000' };
      }
      const historyRows = valRes.historyRows + (operator === 'Delta' ? w : w - 1);
      if (historyRows > RUST_FACTOR_AST_CONTRACT.maxLiveHistoryRows) {
        return {
          ok: false,
          code: 'history_too_long',
          error: `live formula requires more than ${RUST_FACTOR_AST_CONTRACT.maxLiveHistoryRows} history rows`,
        };
      }
      return { ok: true, historyRows };
    }

    if (LIVE_STATELESS_OPERATORS.has(operator)) {
      let historyRows = 1;
      for (const arg of args) {
        const res = validateLiveNode(arg);
        if (!res.ok) return res;
        if (res.historyRows > historyRows) historyRows = res.historyRows;
      }
      if (historyRows > RUST_FACTOR_AST_CONTRACT.maxLiveHistoryRows) {
        return {
          ok: false,
          code: 'history_too_long',
          error: `live formula requires more than ${RUST_FACTOR_AST_CONTRACT.maxLiveHistoryRows} history rows`,
        };
      }
      return { ok: true, historyRows };
    }

    return { ok: false, code: 'unsupported_live_operator', error: `unsupported live operator: ${operator}` };
  };

  const liveRes = validateLiveNode(root);
  if (!liveRes.ok) return liveRes;
  if (eventDomain === null) {
    return { ok: false, code: 'missing_event_domain', error: 'formula must reference a snapshot or bar field' };
  }

  const evalSteps = (node, historyRows) => {
    if (Object.hasOwn(node, 'Terminal')) return historyRows;
    const { operator, args } = node.Call;
    const ownSteps = operator === 'ZScore'
      ? historyRows * (parseRustRollingWindow(args[1]) ?? Number.POSITIVE_INFINITY)
      : historyRows;
    if (!Number.isSafeInteger(ownSteps)) return null;
    let children = 0;
    if (LIVE_ROLLING_OPERATORS.has(operator)) {
      const childSteps = evalSteps(args[0], historyRows);
      if (childSteps === null) return null;
      children = childSteps;
    } else {
      for (const arg of args) {
        const s = evalSteps(arg, historyRows);
        if (s === null) return null;
        children += s;
        if (!Number.isSafeInteger(children)) return null;
      }
    }
    const total = ownSteps + children;
    return Number.isSafeInteger(total) ? total : null;
  };

  const steps = evalSteps(root, liveRes.historyRows);
  if (steps === null || steps > RUST_FACTOR_AST_CONTRACT.maxLiveEvaluationSteps) {
    return {
      ok: false,
      code: 'evaluation_too_expensive',
      error: `live formula exceeds ${RUST_FACTOR_AST_CONTRACT.maxLiveEvaluationSteps} bounded evaluation steps`,
    };
  }

  return {
    ok: true,
    capability: {
      eventDomain,
      historyRows: liveRes.historyRows,
      evaluationSteps: steps,
    },
  };
}

/**
 * Validates an executable `FactorAst` (JSON string or parsed object) strictly against the
 * `proerror77/monday` Rust `FactorAst` (`Terminal` / `Call`) serde contract.
 */
export function validateFactorAst(rawInput, { requireLiveCapability = false } = {}) {
  let root = rawInput;
  if (typeof rawInput === 'string') {
    const trimmed = rawInput.trim();
    if (!trimmed) {
      return { ok: false, code: 'empty_factor_ast', error: 'factorAstJson must be a non-empty JSON string matching Rust FactorAst' };
    }
    try {
      root = JSON.parse(trimmed);
    } catch (err) {
      return { ok: false, code: 'invalid_json', error: `factorAstJson is not valid JSON: ${err.message}` };
    }
  }
  if (!isPlainObjectAst(root)) {
    return { ok: false, code: 'invalid_root_type', error: 'FactorAst root must be a JSON object with exactly one enum variant key ("Terminal" or "Call")' };
  }

  // Iterative traversal with cycle detection (mirrors Rust FactorAst::validate)
  const stack = [{ node: root, depth: 1, ancestors: new Set() }];
  let nodeCount = 0;
  let maxDepth = 0;
  const operators = new Set();
  const fields = new Set();

  while (stack.length > 0) {
    const { node, depth, ancestors } = stack.pop();
    if (depth > RUST_FACTOR_AST_CONTRACT.maxDepth) {
      return {
        ok: false,
        code: 'ast_too_deep',
        error: `factor AST exceeds the maximum depth of ${RUST_FACTOR_AST_CONTRACT.maxDepth}`,
      };
    }
    if (depth > maxDepth) maxDepth = depth;
    nodeCount += 1;
    if (nodeCount > RUST_FACTOR_AST_CONTRACT.maxNodes) {
      return {
        ok: false,
        code: 'ast_too_large',
        error: `factor AST exceeds the maximum size of ${RUST_FACTOR_AST_CONTRACT.maxNodes} nodes`,
      };
    }
    if (!isPlainObjectAst(node)) {
      return { ok: false, code: 'invalid_node_type', error: 'Every FactorAst node must be a JSON object' };
    }
    if (ancestors.has(node)) {
      return { ok: false, code: 'cycle_detected', error: 'FactorAst must be an acyclic tree (cycle detected)' };
    }

    const keys = Object.keys(node);
    if (keys.some((k) => STRATEGY_CONFIG_SMELL_KEYS.has(k))) {
      return {
        ok: false,
        code: 'strategy_config_in_factor_ast',
        error: `Strategy configuration object cannot be placed inside factorAstJson (use strategyConfigJson instead; forbidden keys: ${keys.filter((k) => STRATEGY_CONFIG_SMELL_KEYS.has(k)).join(', ')})`,
      };
    }
    if (keys.length !== 1 || (keys[0] !== 'Terminal' && keys[0] !== 'Call')) {
      return {
        ok: false,
        code: 'invalid_ast_variant',
        error: `FactorAst node must have exact single variant key "Terminal" or "Call", got [${keys.join(', ')}]`,
      };
    }

    if (keys[0] === 'Terminal') {
      const term = node.Terminal;
      if (!isPlainObjectAst(term)) {
        return { ok: false, code: 'invalid_terminal_payload', error: 'FactorAst::Terminal payload must be an object with single key "Field" or "Constant"' };
      }
      const termKeys = Object.keys(term);
      if (termKeys.length !== 1 || (termKeys[0] !== 'Field' && termKeys[0] !== 'Constant')) {
        return {
          ok: false,
          code: 'invalid_terminal_variant',
          error: `FactorTerminal must have exact single variant key "Field" or "Constant", got [${termKeys.join(', ')}]`,
        };
      }
      if (termKeys[0] === 'Field') {
        const fieldName = term.Field;
        if (typeof fieldName !== 'string' || !fieldName.trim() || fieldName.length > 160) {
          return { ok: false, code: 'invalid_field_identifier', error: 'FactorTerminal::Field must be a non-empty string (<= 160 chars)' };
        }
        fields.add(fieldName);
      } else {
        const constVal = term.Constant;
        if (typeof constVal !== 'string' || parseFiniteRustFloat(constVal) === null) {
          return { ok: false, code: 'invalid_constant_literal', error: `FactorTerminal::Constant must be a finite numeric string (Rust f64), got ${JSON.stringify(constVal)}` };
        }
      }
      continue;
    }

    // Call variant
    const call = node.Call;
    if (!isPlainObjectAst(call)) {
      return { ok: false, code: 'invalid_call_payload', error: 'FactorAst::Call payload must be an object { operator, args }' };
    }
    const callKeys = Object.keys(call).sort();
    if (callKeys.length !== 2 || callKeys[0] !== 'args' || callKeys[1] !== 'operator') {
      return {
        ok: false,
        code: 'invalid_call_shape',
        error: `FactorAst::Call must have exact keys ["args", "operator"], got [${callKeys.join(', ')}]`,
      };
    }
    const op = call.operator;
    if (typeof op !== 'string' || !Object.hasOwn(FACTOR_OPERATOR_ARITY, op)) {
      return {
        ok: false,
        code: 'unknown_operator',
        error: `Unsupported FactorOperator ${JSON.stringify(op)} (allowed exact Rust serde variants: ${Object.keys(FACTOR_OPERATOR_ARITY).join(', ')})`,
      };
    }
    if (!Array.isArray(call.args)) {
      return { ok: false, code: 'invalid_call_args', error: `FactorAst::Call.args for ${op} must be an array` };
    }
    const expectedArity = FACTOR_OPERATOR_ARITY[op];
    if (call.args.length !== expectedArity) {
      return {
        ok: false,
        code: 'arity_mismatch',
        error: `operator arity mismatch for ${op}: expected ${expectedArity}, got ${call.args.length}`,
      };
    }
    operators.add(op);
    const nextAncestors = new Set(ancestors);
    nextAncestors.add(node);
    for (let i = call.args.length - 1; i >= 0; i -= 1) {
      stack.push({ node: call.args[i], depth: depth + 1, ancestors: nextAncestors });
    }
  }

  let liveCapability = null;
  if (requireLiveCapability) {
    const liveRes = computeLiveValidation(root);
    if (!liveRes.ok) {
      return {
        ok: false,
        code: liveRes.code,
        error: liveRes.error,
        nodeCount,
        maxDepth,
        operators: [...operators].sort(),
        fields: [...fields].sort(),
      };
    }
    liveCapability = liveRes.capability;
  }

  return {
    ok: true,
    code: 'ok',
    error: null,
    contract: RUST_FACTOR_AST_CONTRACT,
    nodeCount,
    maxDepth,
    operators: [...operators].sort(),
    fields: [...fields].sort(),
    liveCapability,
  };
}

/**
 * Validates separate strategy configuration JSON (`策略配置单列`), ensuring it is a valid
 * JSON object and is NOT a raw FactorAst node accidentally placed in strategyConfigJson.
 */
export function validateStrategyConfigJson(rawInput) {
  if (rawInput === undefined || rawInput === null) {
    return { ok: true, code: 'omitted', error: null };
  }
  let parsed = rawInput;
  if (typeof rawInput === 'string') {
    const trimmed = rawInput.trim();
    if (!trimmed) {
      return { ok: false, code: 'empty_strategy_config', error: 'strategyConfigJson must be a non-empty JSON object when provided' };
    }
    try {
      parsed = JSON.parse(trimmed);
    } catch (err) {
      return { ok: false, code: 'invalid_json', error: `strategyConfigJson is not valid JSON: ${err.message}` };
    }
  }
  if (!isPlainObjectAst(parsed)) {
    return { ok: false, code: 'invalid_strategy_config_type', error: 'strategyConfigJson must be a JSON object' };
  }
  const keys = Object.keys(parsed);
  if (keys.length === 0) {
    return { ok: false, code: 'empty_strategy_config_object', error: 'strategyConfigJson must contain at least one strategy configuration field' };
  }
  if (keys.length === 1 && (keys[0] === 'Terminal' || keys[0] === 'Call')) {
    return {
      ok: false,
      code: 'factor_ast_in_strategy_config',
      error: 'Executable FactorAst node must be stored in factorAstJson, not strategyConfigJson',
    };
  }
  return { ok: true, code: 'ok', error: null, keys: keys.sort() };
}
