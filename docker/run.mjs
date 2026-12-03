// Starts one engine role. The database password comes from a mounted secret, so it never appears in
// `docker inspect` or in a child process environment listing on the host.
import { readFileSync } from 'node:fs';

const [role] = process.argv.slice(2);
if (!['gateway', 'worker', 'indexer', 'bootstrap'].includes(role)) throw new Error('Select gateway, worker, indexer or bootstrap');
if (process.env.MONDAY_IMAGE_BUILD !== process.env.MONDAY_BUILD) throw new Error('This image was built from other inputs. Run `npm run local -- up`.');
const user = role === 'bootstrap' ? 'monday_admin' : 'monday_runtime';
const password = readFileSync(`/run/secrets/${user}_password`, 'utf8').trim();
process.env.DATABASE_URL = `postgres://${user}:${encodeURIComponent(password)}@postgres:5432/monday`;
process.env.EIGOS_PG_SCHEMA = 'eigos_monday';
process.env.EIGOS_SOLUTION_MANIFEST = '/app/solution/manifest.json';

await import(role === 'bootstrap' ? './bootstrap.mjs' : '@mdn-foundry/engine/apps/engine.js');
