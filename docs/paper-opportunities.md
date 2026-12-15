# MondayV2 2.3.0 paper opportunities

A forward paper run reads public books. The append-only journal owns the quotes,
policy digest and simulated decisions. Only a replayed checkpoint enters the Trading
Domain. A checkpoint can describe negative results and rejected windows.

## Ownership and navigation

| Trading object | Source and writer | Reader |
|---|---|---|
| PaperSession | Journal verifier through PaperSessionSource | Window reviewer |
| SearcherStrategy | Per-policy counters through SearcherStrategySource | Strategy reviewer |
| TradingOpportunity | Representative signal or labelled control through TradingOpportunitySource | Research analyst |
| TradingRoute | Simulated path through TradingRouteSource | Route reviewer |
| OpportunityLeg | Modelled entry and exit through OpportunityLegSource | Liquidity reviewer |
| MarketState | Venue, native symbol and product through MarketStateSource | Quote reviewer |
| OrderBookSnapshot | Entry bid, ask and displayed size through OrderBookSnapshotSource | Capacity reviewer |
| ExecutionCostEstimate | Pre-trade assumptions through ExecutionCostEstimateSource | Cost reviewer |
| OpportunitySimulation | Forward timestamps through OpportunitySimulationSource | Replay verifier |
| OpportunityOutcome | Profit and cost attribution through OpportunityOutcomeSource | Strategy reviewer |

For an AMM, use the existing pool-specific Instrument. Its poolId identifies the
liquidity pool within the venue's network and protocol deployment. The paper
book strategies create no pool observations.

Each checkpoint has a distinct evidence digest. The runId groups checkpoints
without accumulating graph edges on a standing object. Each checkpoint holds two
search summaries and at most one completed example per strategy. Inspect the
benchmark flag before counting a signal. Read complete history from the journal.
Never sum cumulative counters across checkpoints.

Follow PaperSession.searchers, SearcherStrategy.opportunities and
TradingOpportunity.routes. A route has legs and simulations. A leg has
marketStates and each market state has books. TradingOpportunity.costEstimates
holds the assumptions. OpportunitySimulation.outcomes holds the paper result.

## Ingestion and review

1. Replay the journal through verifyPaperMarket. Wait for a valid starting scan.
2. Pass the result to paperManifest, then collectDomain for Trading. Stop on any
   invalid section. The manifest is partial and cannot retire standing resources.
3. Register only PAPER_TYPES via ensureDomainPipelines with the Trading Domain.
   Use the existing inventory reader and the standard read-only connections.
4. Ingest through the inventory store and native pipelines. Check indexed
   properties, source builds and links after RelateDomainRecords.
5. Verify ReviewPaperSessionEvidence on terminal checkpoints. ReviewPaperSession
   records one pending OperationalReview per digest. An accepted observation
   window and a rejected window both require review.

The acceptance field describes sample coverage under the verifier's frozen policy.
No paper checkpoint creates ledger orders, live fills, deployment approvals or
changes to a risk limit.
