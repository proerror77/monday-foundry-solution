# GMGN wallet research in a Monday session

Use the local MCP server alongside the existing MondayV3 research connector.
It does not change the Ontology, configure a remote worker, or provide a trading tool.
The local client runs GMGN queries with the current user's configured CLI.

## Connect

Use Node 22.13 or later and an authenticated `gmgn-cli` on PATH. The provider was tested with GMGN CLI 1.6.6.

```sh
npm ci
gmgn-cli config --check
node --test tests/gmgn-*.test.mjs
```

Add this server to the research client's MCP configuration. Replace the two absolute paths.
Allow 320 seconds for a bounded analysis. The provider waits 700 ms before each CLI request. Each request times out after 20 seconds.

```toml
[mcp_servers.monday_gmgn_research]
command = "/absolute/path/to/node"
args = ["/absolute/path/to/research-pipeline/gmgn/server.mjs"]
tool_timeout_sec = 320
```

Keep the GMGN key in the existing CLI configuration. Do not pass credentials as tool arguments.
Restart the client and confirm it lists exactly these three GMGN tools.

| Tool | Input | Result |
| --- | --- | --- |
| `gmgn_discover_wallets` | `chain` sol or bsc, `source` smartmoney or kol, optional event limit 1–100 | Unique addresses, event counts and latest observed trade times |
| `gmgn_wallet_profits` | Same chain, 1–10 distinct `wallets`, `period` 7d, 30d or all | Realized and unrealized USD, period cost basis and trade counts |
| `gmgn_analyze_wallet` | Same chain, one `wallet`, optional `maxPairs` 1–5, default 3 | Three P&L windows, recent paired trades, coverage and cost sensitivity |

Example research request

> Discover 30 recent Solana Smart Money events. Compare 30-day profits for the first three distinct addresses. Analyze the first address with two pairs. Give the chain, wallet, observed time, coverage, stressed return and result digest. Flag missing evidence. Do not place an order.

## Read results

- The digest covers the UTF-8 bytes of JavaScript `JSON.stringify(result)`. Capture the returned envelope to retain evidence. The server stores no history.
- GMGN may return fewer rows than requested. Windows overlap. Feed inclusion does not establish independent profitability.
- Analysis uses one activity page. Only equal-quantity adjacent opening buys and closing sells within a token qualify.
- Shift both legs forward 30 seconds, then round up to a 30-second boundary. Exclude same-bar, absent and zero-volume quotes from the means.
- On a hypothetical USD 100 ticket, charge each leg 1% slippage, 0.3% fees and USD 0.10 fixed cost. Report fractional returns.
- Check the result without the best pair. Null means insufficient data. Quotes do not prove historical depth, actual fills or significance.
- On `GMGN_RATE_LIMITED`, respect the provider wait. Reuse completed results. A failed tool call does not indicate zero P&L.
- Invalid numeric data rejects the whole batch. Split the batch to isolate affected addresses. Do not substitute zero.
- This workflow does not authorize a release, write research decisions or send orders. Use the existing research approval flow separately.
