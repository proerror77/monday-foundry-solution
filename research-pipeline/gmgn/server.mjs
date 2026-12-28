import { createHash } from 'node:crypto';
import { pathToFileURL } from 'node:url';
import { McpServer } from '@modelcontextprotocol/server';
import { StdioServerTransport } from '@modelcontextprotocol/server/stdio';
import { z } from 'zod';
import { analyzeWallet } from './analysis.mjs';
import { assertAddress, createProvider } from './provider.mjs';

const chain = z.enum(['sol', 'bsc']);
const address = z.string().min(32).max(44);
const codes = new Set(['GMGN_INVALID_INPUT', 'GMGN_INVALID_RESPONSE', 'GMGN_RATE_LIMITED', 'GMGN_UNAVAILABLE']);
const annotations = { readOnlyHint: true, destructiveHint: false, openWorldHint: true };

function response(payload) {
  return { content: [{ type: 'text', text: JSON.stringify({ researchOnly: true, executable: false, ...payload }) }] };
}

function read(provider, handler) {
  return async (input, ctx) => {
    const { signal } = ctx.mcpReq;
    const query = (operation, params) => {
      signal.throwIfAborted();
      return provider(operation, params, signal);
    };
    try {
      const result = await handler(query, input);
      const evidenceSha256 = createHash('sha256').update(JSON.stringify(result)).digest('hex');
      return response({ observedAt: new Date().toISOString(), evidenceSha256, result });
    } catch (cause) {
      // Never return a CLI message, stderr, argv or local paths.
      const error = { code: codes.has(cause?.code) ? cause.code : 'GMGN_UNAVAILABLE' };
      if (error.code === 'GMGN_RATE_LIMITED') {
        const wait = cause.retryAfterSeconds;
        if (Number.isInteger(wait) && wait > 0 && wait <= 86400) error.retryAfterSeconds = wait;
      }
      return { isError: true, ...response({ error }) };
    }
  };
}

export function createResearchServer(provider = createProvider()) {
  const server = new McpServer({ name: 'monday-gmgn-research', version: '1.0.0' }, {
    instructions: 'Read-only GMGN research. Discover recent addresses, compare realized P&L, then inspect selected wallets. Report coverage and limitations. Never infer fills or trading approval. Respect rate limits.',
  });

  server.registerTool('gmgn_discover_wallets', {
    description: 'Find wallets in a recent Smart Money or KOL feed. The limit counts requested events, not unique wallets.',
    annotations,
    inputSchema: z.strictObject({ chain, source: z.enum(['smartmoney', 'kol']), limit: z.int().min(1).max(100).optional() }),
  }, read(provider, async (query, { chain, source, limit = 100 }) => ({
    chain, source, ...await query('discover', { chain, source, limit }),
  })));

  server.registerTool('gmgn_wallet_profits', {
    description: 'Compare GMGN wallet P&L and cost basis in USD for one period. Overlapping windows do not establish steady profits.',
    annotations,
    inputSchema: z.strictObject({ chain, wallets: z.array(address).min(1).max(10), period: z.enum(['7d', '30d', 'all']) }),
  }, read(provider, async (query, { chain, wallets, period }) => ({
    chain, period, ...await query('profits', { chain, wallets: wallets.map(w => assertAddress(chain, w)), period }),
  })));

  server.registerTool('gmgn_analyze_wallet', {
    description: 'Inspect one recent activity page. Estimate delayed returns on up to five matched pairs using 30-second bars. These proxies cannot verify fills.',
    annotations,
    inputSchema: z.strictObject({ chain, wallet: address, maxPairs: z.int().min(1).max(5).optional() }),
  }, read(provider, (query, { chain, wallet, maxPairs }) => analyzeWallet(query, {
    chain, wallet: assertAddress(chain, wallet), maxPairs,
  })));

  return server;
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  await createResearchServer().connect(new StdioServerTransport());
}
