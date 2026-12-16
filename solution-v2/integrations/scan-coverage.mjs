// One row is [sequence, observation.latest] from the retained scan journal.
// Coverage is local to the supplied interval. Unknown reads never produce quotes.
import { lstatSync, readFileSync } from 'node:fs';
import { isDeepStrictEqual as equal } from 'node:util';
import { marketFacts, validateScan } from './market-facts.mjs';
import { poolRoundtripMarkets, poolRoundtripPlan, poolRoundtripSource } from './market-opportunities.mjs';

function check(ok, reason) {
  if (!ok) throw new Error('Invalid market facts: ' + reason);
}

// The reader may fail after any RPC batch, including the final block check.
function checkUnknown(network, scan, end) {
  const { reason, receipts, block, suggestedGasPriceWei } = network;
  const partial = block === undefined ? {} : { block, suggestedGasPriceWei };
  check(equal(network, { ...poolRoundtripSource(network.market), status: 'unknown', reason, receipts, ...partial })
    && typeof reason === 'string' && /^[a-z][a-z0-9_]{0,63}$/.test(reason)
    && Array.isArray(receipts) && receipts.length <= 4, 'unknown network');
  let previous = end - scan.elapsedMs;
  for (const receipt of receipts) {
    const { knownAt, requestSha256, responseSha256 } = receipt;
    const time = Date.parse(knownAt);
    check(equal(receipt, { knownAt, requestSha256, responseSha256 })
      && time >= previous && time <= end && new Date(time).toISOString() === knownAt
      && [requestSha256, responseSha256].every(h => typeof h === 'string' && /^[a-f0-9]{64}$/.test(h)), 'unknown receipt');
    previous = time;
  }
  if (block !== undefined || suggestedGasPriceWei !== undefined) {
    const { hash, number, baseFeeWei, timestampMs } = block;
    check(receipts.length && equal(block, { hash, number, baseFeeWei, timestampMs })
      && Number.isSafeInteger(timestampMs) && timestampMs >= 0 && timestampMs % 1000 === 0 && timestampMs <= end
      && typeof hash === 'string' && /^0x[a-f0-9]{64}$/.test(hash) && BigInt(hash) > 0n
      && typeof number === 'string' && /^0x(0|[1-9a-f][0-9a-f]{0,63})$/.test(number)
      && typeof baseFeeWei === 'string' && /^(0|[1-9][0-9]{0,77})$/.test(baseFeeWei)
      && typeof suggestedGasPriceWei === 'string' && /^[1-9][0-9]{0,77}$/.test(suggestedGasPriceWei), 'unknown block');
  }
}

export function scanFacts({ scans, candidates, routes, snapshot, paper }) {
  check(!candidates && !routes, 'scan and individual route files cannot be combined');
  const stat = lstatSync(scans);
  check(stat.isFile() && stat.size <= 16 * 1024 * 1024, 'scan export');
  const coverage = { scans: 0, observedNetworks: 0, unknownNetworks: 0, routes: 0,
    reasons: { no_pool_edge: 0, gas_exceeds_edge: 0, requires_cost_validation: 0 } };
  const routeTuples = [];
  let previous = -Infinity;
  for (const line of readFileSync(scans, 'utf8').trim().split(/\r?\n/)) {
    const row = JSON.parse(line);
    check(Array.isArray(row) && row.length === 2, 'scan tuple');
    const [sequence, { networks, ...scan }] = row;
    const pending = new Set(poolRoundtripMarkets);
    check(Array.isArray(networks) && networks.length === pending.size, 'scan networks');
    const end = validateScan(sequence, scan, { unavailable: networks.every(n => n.status === 'unknown') });
    check(!coverage.scans || (sequence === coverage.lastSequence + 1 && end > previous), 'scan sequence or clock');
    previous = end;
    coverage.firstSequence ??= sequence;
    coverage.lastSequence = sequence;
    coverage.scans++;
    for (const { routes: paths, ...network } of networks) {
      check(pending.delete(network.market) && Array.isArray(paths), 'scan network identity');
      if (network.status === 'unknown') {
        check(paths.length === 0, 'unknown routes');
        checkUnknown(network, scan, end);
        coverage.unknownNetworks++;
        continue;
      }
      const plan = poolRoundtripPlan();
      check(network.status === 'observed' && paths.length === plan.length, 'incomplete routes');
      for (const route of paths) {
        const index = plan.findIndex(({ principal, fees }) => String(principal) === route.principalWethWei && equal(fees, route.feesPpm));
        check(index >= 0 && Object.hasOwn(coverage.reasons, route.reason), 'route identity');
        plan.splice(index, 1);
        routeTuples.push([sequence, scan, network, route]);
        coverage.reasons[route.reason]++;
      }
      coverage.observedNetworks++;
    }
  }
  coverage.routes = routeTuples.length;
  // marketFacts recomputes every outcome before we report any counts.
  if (!coverage.routes && !snapshot && !paper) return { coverage };
  return { coverage, manifest: marketFacts({ routeTuples, snapshot, paper }) };
}
