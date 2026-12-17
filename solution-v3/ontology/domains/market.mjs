// Market Core Domain: Asset, BlockchainNetwork, AssetRepresentation,
// ExecutionVenue, ProtocolDeployment, Instrument, Market, MarketObservation.
// Unified across CEX, DEX/AMM, and Prediction Markets with bitemporal rules
// and native TimeSeries attached directly to Market.
import { timeSeriesJsonSchema } from '@mdn-foundry/engine/packages/ontology/time-series.js';
import {
  count, derivedField, domain, entity, field, history, inlineTimeSeries, oneOf,
  ref, refs, reqRef, sharedField, structField, text, timeSeriesRef, valueField,
} from '../define.mjs';

export const marketDomain = domain(
  'Market',
  '市场内核',
  'Canonical multi-venue assets, chains, venues, instruments, markets, and point-in-time observations',
  [
    entity('Asset', 'Asset', 'Canonical asset identified by source identity; symbol alone never implies cross-chain fungibility', {
      symbol: valueField('Display symbol', 'AssetCode', true),
      assetClass: field('Asset class aligned with rust_hft AssetClass', oneOf(
        'crypto', 'tokenized_security', 'equity', 'etf', 'pre_ipo', 'rwa', 'prediction_market', 'fiat',
      ), true),
    }),

    entity('BlockchainNetwork', 'Blockchain Network', 'Distinct ledger and execution environment with explicit finality semantics', {
      chainId: valueField('Namespaced chain identifier', 'ChainId', true),
      networkFamily: field('Ledger family', oneOf('evm', 'solana', 'move', 'other'), true),
      finalityProfile: field('Finality profile matching hft-evm-chain-feed', oneOf('l1_finalized', 'l2_rollup', 'pos_checkpoint', 'slot_finalized', 'other')),
    }),

    entity('AssetRepresentation', 'Asset Representation', 'Venue or network unit with independent custody, transfer, and redemption rules', {
      assetRef: reqRef('Asset', 'representations', 'Underlying asset'),
      networkRef: ref('BlockchainNetwork', 'representations', 'Issuing network when on-chain'),
      nativeId: valueField('Native token contract, mint, or venue currency ID', 'EntityKey', true),
      kind: field('Representation form', oneOf('custodial', 'native', 'wrapped', 'bridged', 'token', 'other'), true),
      decimals: field('Decimal places in atomic units', { ...count, maximum: 36 }),
    }),

    entity('ExecutionVenue', 'Execution Venue', 'Unified CEX, DEX, broker, or chain execution venue aligned with rust_hft VenueId', {
      id: 'venueId',
      bitemporal: true,
      venueCode: sharedField('venueCode', true),
      kind: field('Venue category', oneOf('exchange', 'broker', 'chain', 'prediction_clob'), true),
      exchangeModel: field('Operating model', oneOf('cex', 'dex', 'hybrid'), true),
      networkFamily: field('Network family when on-chain', oneOf('evm', 'solana', 'move', 'other')),
      chainId: valueField('Execution chain ID when on-chain', 'ChainId'),
      settlementChainId: valueField('Settlement chain ID when distinct from execution chain', 'ChainId'),
      protocolId: valueField('Protocol deployment identifier', 'EntityKey'),
      deploymentVersion: field('Protocol deployment version', text),
      settlementModel: field('How trades settle', oneOf('internal_ledger', 'on_chain', 'clearing', 'hybrid')),
      custodyModel: field('Asset custody model', oneOf('custodial', 'self_custody', 'smart_contract', 'hybrid')),
      rulesVersion: field('Rules or capability version', text),
      status: field('Venue status', oneOf('active', 'restricted', 'closed', 'unknown'), true),
    }),

    entity('ProtocolDeployment', 'Protocol Deployment', 'Immutable smart-contract protocol deployment on one network', {
      networkRef: reqRef('BlockchainNetwork', 'deployments', 'Execution network'),
      venueRef: ref('ExecutionVenue', 'deployments', 'Logical execution venue'),
      protocolId: valueField('Protocol identifier (e.g. uniswap_v3, uniswap_v4, orca_whirlpool)', 'EntityKey', true),
      factoryAddress: valueField('Factory or program address', 'EntityKey'),
      version: field('Protocol version', text),
    }),

    entity('Instrument', 'Instrument', 'Unified tradable instrument covering spot, perp, future, AMM pool, and event contract', {
      id: 'instrumentId',
      bitemporal: true,
      venueRef: reqRef('ExecutionVenue', 'instruments', 'Owning execution venue'),
      instrumentKey: sharedField('instrumentKey', true),
      symbol: field('Native symbol on the venue', text, true),
      marketMechanism: field('Matching or pricing mechanism', oneOf('order_book', 'amm', 'hybrid', 'rfq', 'auction', 'other'), true),
      productKind: field('Product kind aligned with rust_hft ProductType', oneOf('spot', 'perpetual', 'future', 'option', 'event_contract', 'tokenized_security', 'other'), true),
      pricingModel: field('Price formation model', oneOf('order_book', 'amm_curve', 'oracle', 'index', 'hybrid')),
      baseAssetRef: ref('Asset', 'baseInstruments', 'Base asset'),
      quoteAssetRef: ref('Asset', 'quoteInstruments', 'Quote asset'),
      poolId: valueField('Pool ID or contract address for AMM instruments', 'EntityKey'),
      derivativeSpec: structField('Derivative contract specification', 'DerivativeSpec'),
      predictionSpec: structField('Prediction market outcome & adjudication terms', 'PredictionSpec'),
      rulesVersion: field('Venue instrument rules version', text),
      status: field('Instrument trading status', oneOf('trading', 'halted', 'delisted', 'unknown'), true),
    }),

    entity('Market', 'Market', 'Concrete tradable market joining venue, instrument, asset units, and native live TimeSeries', {
      id: 'marketId',
      bitemporal: true,
      venueRef: reqRef('ExecutionVenue', 'markets', 'Execution venue'),
      instrumentRef: reqRef('Instrument', 'markets', 'Tradable instrument'),
      deploymentRef: ref('ProtocolDeployment', 'markets', 'On-chain protocol deployment when applicable'),
      baseUnitRef: ref('AssetRepresentation', 'baseMarkets', 'Base asset representation'),
      quoteUnitRef: ref('AssetRepresentation', 'quoteMarkets', 'Quote asset representation'),
      poolId: valueField('Pool identifier within deployment', 'EntityKey'),
      feePpm: field('Pool or maker/taker fee in parts per million', { ...count, maximum: 1_000_000 }),
      priceSeriesRef: timeSeriesRef('External high-resolution mid/trade price series in QuestDB or Foundry TimeSeries'),
      spreadBpsSeries: inlineTimeSeries('Recent sampled top-of-book spread series in bps'),
      spreadBpsAvg5: derivedField(
        '5-sample rolling average spread in bps derived natively by the engine',
        timeSeriesJsonSchema,
        { op: 'timeseries', property: 'spreadBpsSeries', aggregate: 'avg', window: { size: 5, step: 1 } },
      ),
    }),

    entity('MarketObservation', 'Market Observation', 'Point-in-time public quote, trade, swap, or orderbook sample independent of strategy decisions', {
      id: 'observationId',
      marketRef: { ...history('Market', 'Observed market (high-cardinality history key)'), required: true },
      eventAt: sharedField('eventAt', true),
      knownAt: sharedField('knownAt', true),
      evidenceDigest: sharedField('evidenceDigest', true),
      sourceSystem: sharedField('sourceSystem', true),
      observationKind: field('Kind of market observation', oneOf('trade', 'swap', 'quote', 'top_of_book'), true),
      nativeEventId: field('Native trade/event locator (txHash:logIndex or tradeId)', text),
      side: field('Taker side when known', oneOf('buy', 'sell', 'unknown')),
      price: valueField('Observed exact-decimal price', 'DecimalString'),
      bidPrice: valueField('Best bid exact-decimal price when top_of_book/quote', 'DecimalString'),
      askPrice: valueField('Best ask exact-decimal price when top_of_book/quote', 'DecimalString'),
      size: structField('Observed size or top-of-book capacity with explicit asset unit', 'MoneyAmount'),
      inputAmount: structField('Quoted or swapped input amount for AMM observations', 'MoneyAmount'),
      outputAmount: structField('Quoted or swapped output amount for AMM observations', 'MoneyAmount'),
      blockNumber: valueField('Quoted or finalized block height when on-chain', 'AtomicUnits'),
      blockHash: field('Block hash when on-chain (EVM 0x 32-byte hex or Solana Base58)', {
        type: 'string',
        pattern: '^(?:0x[0-9a-fA-F]{64}|[1-9A-HJ-NP-Za-km-z]{32,44})$',
      }),
      slot: field('Observed ledger slot height for slot-based chains (e.g. Solana)', count),
      commitment: field('On-chain finality or commitment level when observed', oneOf('processed', 'confirmed', 'finalized')),
      interfaces: {
        PointInTimeObservation: {
          properties: {
            eventAt: 'eventAt',
            knownAt: 'knownAt',
            evidenceDigest: 'evidenceDigest',
            sourceSystem: 'sourceSystem',
          },
          links: {},
          actions: {},
        },
      },
    }),
  ],
);
