// Synthetic unit and isolated pipeline fixtures only.
export function paperCheckpoint() {
  const startedAt = '2026-01-01T00:00:00.000Z', openedAt = '2026-01-01T00:00:15.000Z', closedAt = '2026-01-01T00:02:00.000Z';
  return {
    runId: 'test-window', policyDigest: 'a'.repeat(64), evidenceDigest: 'b'.repeat(64), startedAt, through: closedAt,
    terminal: false, accepted: false, scans: 9, validScans: 9, coverage: 9 / 5760, maxGapMs: 15000, gaps: 0,
    strategies: ['cross-perp', 'cash-and-carry'].map((strategyId, i) => ({
      strategyId, signals: 0, roundTrips: 0, netUsdt: 0, benchmarkRoundTrips: 1, benchmarkNetUsdt: -0.08,
      unresolved: 0, benchmarkUnresolved: 0, open: false,
      latest: {
        id: String(i).repeat(64), strategyId, benchmark: true, detectedAt: startedAt, openedAt, closedAt, quantityEth: 0.01,
        estimatedEdgeBps: -35, estimatedFeesBps: 24, estimatedSlippageBps: 4,
        grossUsdt: -0.02, feesUsdt: 0.05, slippageUsdt: 0.01, netUsdt: -0.08,
        legs: ['buy', 'sell'].map((side, j) => ({
          side, venue: i || j ? 'bybit' : 'binance', product: i && !j ? 'spot' : 'perpetual', symbol: 'ETHUSDT',
          entryPrice: j ? 2000 : 2001, exitPrice: j ? 2001 : 2000, entryAt: openedAt, exitAt: closedAt,
          entryEventAt: openedAt, entrySizeEth: 2, exitSizeEth: 2, entryBid: 2000, entryAsk: 2001,
          entryBidSizeEth: 2, entryAskSizeEth: 2,
        })),
      },
    })),
  };
}
