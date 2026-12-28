// Descriptive research on one page of GMGN activity. Never infer an executable fill.
const assumptions = Object.freeze({
  ticketUsd: 100, slippagePerSide: 0.01, feePerSide: 0.003, fixedUsdPerSide: 0.10,
  delaySeconds: 30, barSeconds: 30,
});

function quantity(value) {
  // Comparing rounded floats can silently match different on-chain token quantities.
  if (typeof value !== 'string' || !/^\d+(?:\.\d+)?$/.test(value) || !/[1-9]/.test(value)) return null;
  const [whole, fraction = ''] = value.split('.');
  return whole.replace(/^0+(?=\d)/, '') + '.' + fraction.replace(/0+$/, '');
}

function singleLotPairs(rows) {
  const tokens = new Map();
  for (const row of rows) {
    if (!tokens.has(row.token)) tokens.set(row.token, []);
    tokens.get(row.token).push(row);
  }
  const pairs = [];
  for (const events of tokens.values()) {
    events.sort((a, b) => a.ts - b.ts);
    const txs = new Set();
    const duplicates = new Set();
    for (const { tx } of events) {
      if (txs.has(tx)) duplicates.add(tx);
      txs.add(tx);
    }
    // Adjacent legs only. A transfer, partial fill or tied timestamp breaks the pair.
    for (let i = 1; i < events.length; i++) {
      const buy = events[i - 1], sell = events[i];
      if (buy.side !== 'buy' || sell.side !== 'sell' || buy.flag !== 1 || sell.flag !== 1) continue;
      if (events[i - 2]?.ts === buy.ts || buy.ts >= sell.ts || sell.ts === events[i + 1]?.ts) continue;
      if (duplicates.has(buy.tx) || duplicates.has(sell.tx)) continue;
      if (!quantity(buy.amount) || quantity(buy.amount) !== quantity(sell.amount)) continue;
      if (!(buy.usd > 0 && sell.usd > 0 && Number.isFinite(sell.usd / buy.usd))) continue;
      pairs.push({ buy, sell });
    }
  }
  return pairs.sort((a, b) => b.sell.ts - a.sell.ts || a.sell.token.localeCompare(b.sell.token));
}

function delayedBar(ts) {
  const { barSeconds, delaySeconds } = assumptions;
  return Math.ceil((ts + delaySeconds) / barSeconds) * barSeconds;
}

async function pricePair(provider, chain, { buy, sell }) {
  const entry = delayedBar(buy.ts), exit = delayedBar(sell.ts);
  const pair = {
    token: buy.token, buyTx: buy.tx, sellTx: sell.tx, buyTs: buy.ts, sellTs: sell.ts,
    holdSeconds: sell.ts - buy.ts, grossReturn: sell.usd / buy.usd - 1,
    entryBarTs: entry, exitBarTs: exit,
  };
  if (entry === exit) return { ...pair, status: 'same_bar' };
  const { barSeconds, slippagePerSide, feePerSide, fixedUsdPerSide, ticketUsd } = assumptions;
  const bars = async (from, to) => (await provider('bars', {
    chain, token: buy.token, from: from - barSeconds, to: to + barSeconds,
  })).rows;
  const rows = exit - entry + 2 * barSeconds <= 1800
    ? await bars(entry, exit)
    : [...await bars(entry, entry), ...await bars(exit, exit)];
  function priceAt(ts) {
    const matches = rows.filter(bar => bar.ts === ts);
    if (matches.length !== 1) return null;
    const { open, volume } = matches[0];
    return Number.isFinite(volume) && volume > 0 && Number.isFinite(open) && open > 0 ? open : null;
  }
  const entryOpen = priceAt(entry), exitOpen = priceAt(exit);
  if (!entryOpen || !exitOpen) return { ...pair, status: 'missing' };
  const ratio = exitOpen / entryOpen;
  if (!Number.isFinite(ratio)) throw new Error('Invalid GMGN bar price ratio');
  const stressedReturn = ratio * (1 - slippagePerSide) / (1 + slippagePerSide)
    * (1 - feePerSide) / (1 + feePerSide) - 1 - 2 * fixedUsdPerSide / ticketUsd;
  return { ...pair, status: 'observed', entryOpen, exitOpen, proxyReturn: ratio - 1, stressedReturn };
}

const mean = values => values.length ? values.reduce((a, b) => a + b, 0) / values.length : null;

export async function analyzeWallet(provider, { chain, wallet, maxPairs = 3 }) {
  if (!['sol', 'bsc'].includes(chain)) throw new Error('Unsupported chain');
  if (!Number.isInteger(maxPairs) || maxPairs < 1 || maxPairs > 5) throw new Error('maxPairs must be 1..5');
  if (typeof wallet !== 'string' || !wallet) throw new Error('Missing wallet');
  if (chain === 'bsc') wallet = wallet.toLowerCase();
  const profits = {};
  for (const period of ['7d', '30d', 'all']) {
    const { rows } = await provider('profits', { chain, wallets: [wallet], period });
    if (rows.length !== 1 || rows[0].wallet !== wallet) throw new Error('GMGN profit wallet mismatch');
    profits[period] = rows[0];
  }
  const { rows } = await provider('activity', { chain, wallet });
  const times = rows.map(row => row.ts);
  const eligible = singleLotPairs(rows);
  const pairs = [];
  for (const pair of eligible.slice(0, maxPairs)) pairs.push(await pricePair(provider, chain, pair));
  const observed = pairs.filter(p => p.status === 'observed');
  const stressed = observed.map(p => p.stressedReturn).sort((a, b) => a - b);
  return {
    chain, wallet, researchOnly: true, executable: false, profits, assumptions,
    activity: {
      events: rows.length, firstTs: times.length ? Math.min(...times) : null,
      lastTs: times.length ? Math.max(...times) : null, eligiblePairs: eligible.length,
    },
    coverage: {
      sampled: pairs.length, observed: observed.length,
      missing: pairs.filter(p => p.status === 'missing').length,
      sameBar: pairs.filter(p => p.status === 'same_bar').length,
    },
    summary: {
      meanGrossReturn: mean(observed.map(p => p.grossReturn)),
      meanProxyReturn: mean(observed.map(p => p.proxyReturn)),
      meanStressedReturn: mean(stressed),
      meanStressedWithoutBest: mean(stressed.slice(0, -1)),
    },
    pairs,
    limitations: [
      'One recent page. Only unambiguous single-buy, single-sell cycles qualify.',
      'Returns are fractions. Means use only pairs with both delayed bar prices.',
      'Bar opens cannot establish fills, historical liquidity or statistical significance.',
      'Research only. No trading authorization.',
    ],
  };
}
