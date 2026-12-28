// The R28 producer and FactorVersion guard must use the same executable formulas.
function clipFactorAst(expr, loStr, hiStr) {
  const hiConst = { Terminal: { Constant: String(hiStr) } };
  const loConst = { Terminal: { Constant: String(loStr) } };
  const upperClipped = {
    Call: {
      operator: 'IfElse',
      args: [
        { Call: { operator: 'GreaterThan', args: [expr, hiConst] } },
        hiConst,
        expr,
      ],
    },
  };
  return {
    Call: {
      operator: 'IfElse',
      args: [
        { Call: { operator: 'LessThan', args: [upperClipped, loConst] } },
        loConst,
        upperClipped,
      ],
    },
  };
}

const R28_RET_CLIP_BPS = {
  1: 1000,
  4: 1500,
  12: 2000,
  24: 2500,
  72: 3500,
  168: 5000,
};

const R28_OI_CLIP_BPS = {
  4: 1500,
  24: 2500,
  72: 3500,
};

/**
 * Builds canonical Rust `FactorAst` (`Terminal`/`Call`) for ALL 15 Rust-DSL-compatible R28 raw factors,
 * including exact clipping via `IfElse`/`GreaterThan`/`LessThan`.
 */
export function buildRustFactorAstForR28Slug(canonicalSlug) {
  const logRetMatch = /^r28_ret_(\d+)h$/.exec(canonicalSlug);
  if (logRetMatch) {
    const lag = Number(logRetMatch[1]);
    const clip = R28_RET_CLIP_BPS[lag];
    const rawExpr = {
      Call: {
        operator: 'Mul',
        args: [
          { Terminal: { Constant: '10000' } },
          {
            Call: {
              operator: 'Delta',
              args: [
                { Call: { operator: 'Log', args: [{ Terminal: { Field: 'close' } }] } },
                { Terminal: { Constant: String(lag) } },
              ],
            },
          },
        ],
      },
    };
    return clip ? clipFactorAst(rawExpr, -clip, clip) : rawExpr;
  }
  const oiRetMatch = /^r28_oi_ret_(\d+)h$/.exec(canonicalSlug);
  if (oiRetMatch) {
    const lag = Number(oiRetMatch[1]);
    const clip = R28_OI_CLIP_BPS[lag];
    const rawExpr = {
      Call: {
        operator: 'Mul',
        args: [
          { Terminal: { Constant: '10000' } },
          {
            Call: {
              operator: 'Delta',
              args: [
                { Call: { operator: 'Log', args: [{ Terminal: { Field: 'open_interest' } }] } },
                { Terminal: { Constant: String(lag) } },
              ],
            },
          },
        ],
      },
    };
    return clip ? clipFactorAst(rawExpr, -clip, clip) : rawExpr;
  }
  if (canonicalSlug === 'r28_fund_last_bps') {
    const rawExpr = {
      Call: {
        operator: 'Mul',
        args: [
          { Terminal: { Field: 'funding_last' } },
          { Terminal: { Constant: '10000' } },
        ],
      },
    };
    return clipFactorAst(rawExpr, -50, 50);
  }
  if (canonicalSlug === 'r28_fund_cum_24h' || canonicalSlug === 'r28_fund_cum_72h') {
    const win = canonicalSlug === 'r28_fund_cum_24h' ? 24 : 72;
    const clip = win === 24 ? 150 : 400;
    const fbBps = {
      Call: {
        operator: 'Mul',
        args: [
          { Terminal: { Field: 'funding_bar' } },
          { Terminal: { Constant: '10000' } },
        ],
      },
    };
    const sumExpr = {
      Call: {
        operator: 'Mul',
        args: [
          { Call: { operator: 'Mean', args: [fbBps, { Terminal: { Constant: String(win) } }] } },
          { Terminal: { Constant: String(win) } },
        ],
      },
    };
    return clipFactorAst(sumExpr, -clip, clip);
  }
  const premBpsClipped = clipFactorAst(
    {
      Call: {
        operator: 'Mul',
        args: [
          { Terminal: { Field: 'premium' } },
          { Terminal: { Constant: '10000' } },
        ],
      },
    },
    -150,
    150,
  );
  if (canonicalSlug === 'r28_prem_bps') {
    return premBpsClipped;
  }
  if (canonicalSlug === 'r28_prem_ma_24h') {
    return {
      Call: {
        operator: 'Mean',
        args: [premBpsClipped, { Terminal: { Constant: '24' } }],
      },
    };
  }
  if (canonicalSlug === 'r28_prem_diff_24h') {
    return {
      Call: {
        operator: 'Sub',
        args: [
          premBpsClipped,
          { Call: { operator: 'Mean', args: [premBpsClipped, { Terminal: { Constant: '24' } }] } },
        ],
      },
    };
  }
  return null;
}
