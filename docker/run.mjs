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

if (role === 'bootstrap') {
  await import('./bootstrap.mjs');
} else if (role === 'gateway') {
  const [
    { loadInstallation },
    { configuredDataConnectionOptions },
    { startGateway },
    { createHostApp },
    { attachFieldLevelEditPolicySupport },
  ] = await Promise.all([
    import('@mdn-foundry/engine/packages/runtime/installation.js'),
    import('@mdn-foundry/engine/packages/runtime/data-connections.js'),
    import('@mdn-foundry/engine/apps/gateway/start.js'),
    import('@mdn-foundry/engine/apps/gateway/host.js'),
    import('./edit-policy-service.mjs'),
  ]);
  const installation = await loadInstallation(process.env.EIGOS_SOLUTION_MANIFEST);
  const connOpts = configuredDataConnectionOptions();
  await startGateway(installation, (config, db, capabilities, options) => {
    const finalize = attachFieldLevelEditPolicySupport(capabilities, db);
    const hostOpts = connOpts
      ? { ...options, dataConnections: { ...connOpts, ...options?.dataConnections, allowLocalHttp: true } }
      : options;
    const host = createHostApp(config, db, capabilities, installation.model.document.id, undefined, undefined, hostOpts);
    return finalize(host);
  });
} else if (role === 'worker') {
  const [
    { loadInstallation },
    { checkInstallation, openInstallation },
    { assertOwnerIsolation },
    { configuredDataConnectionOptions },
    { createWorker },
  ] = await Promise.all([
    import('@mdn-foundry/engine/packages/runtime/installation.js'),
    import('@mdn-foundry/engine/packages/runtime/open-installation.js'),
    import('@mdn-foundry/engine/packages/runtime/owner-isolation.js'),
    import('@mdn-foundry/engine/packages/runtime/data-connections.js'),
    import('@mdn-foundry/engine/apps/worker/start.js'),
  ]);
  const installation = await loadInstallation(process.env.EIGOS_SOLUTION_MANIFEST);
  const { db, metadata } = openInstallation(installation);
  await assertOwnerIsolation(db);
  const capabilities = installation.assemble(db);
  await checkInstallation(installation, metadata, capabilities);
  const connOpts = configuredDataConnectionOptions();
  const worker = createWorker(
    db,
    metadata,
    capabilities,
    installation.driver(),
    process.env,
    connOpts ? { dataConnections: { ...connOpts, allowLocalHttp: true } } : undefined,
  );
  process.on('SIGTERM', () => { void worker.stop(); });
  process.on('SIGINT', () => { void worker.stop(); });
  try {
    await worker.run();
  } finally {
    await db.close();
  }
} else {
  await import('@mdn-foundry/engine/apps/engine.js');
}
