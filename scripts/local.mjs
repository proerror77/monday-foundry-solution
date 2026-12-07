#!/usr/bin/env node
import { environment } from './environment.mjs';

const [command, ...args] = process.argv.slice(2);
// One environment per project. V2 is its own release: MONDAY_SOLUTION=solution-v2/package, in its own project.
const local = environment(process.env.MONDAY_PROJECT, process.env.MONDAY_PORT && Number(process.env.MONDAY_PORT));
const solution = process.env.MONDAY_SOLUTION ?? 'solution';
const usage = `npm run local -- <command>

  up                         start, or upgrade in place; an upgrade is backed up first
  down                       stop; the ledger stays
  status | logs [service]
  token <principal>          a one-hour token for the workbench
  backup                     back up the ledger and prove that it restores
  restore <file.dump>        replace the ledger with a backup; what it replaces is backed up first
  reset --yes [--no-backup]  back up, then delete this environment's ledger, secrets and key`;
const keep = async options => { const { file, objects } = await local.backup(options); console.log(`Backed up ${objects} objects, proven to restore:\n${file}`); };

switch (command) {
  case 'up':
    if (local.outdated(solution) && await local.hasLedger()) await keep({ last: true });
    await local.up({ solution });
    console.log(`\nOntology:  ${local.base}\nWorkbench: ${local.base}/workbench/\nToken:     npm run -s local -- token operator`);
    break;
  case 'down': local.down(); break;
  case 'status': local.compose(['ps', '--all']); break;
  case 'logs': local.compose(['logs', '--tail', '80', ...args]); break;
  case 'token': if (!args[0]) throw new Error(usage); console.log(await local.token(args[0])); break;
  case 'backup': await keep(); break;
  case 'restore': {
    if (!args[0]) throw new Error(usage);
    const { replaced } = await local.restore(args[0]);
    if (replaced) console.log(`The ledger it replaced is kept in\n${replaced}`);
    break;
  }
  case 'reset':
    if (args[0] !== '--yes') throw new Error('This deletes the local ledger and key. Repeat with --yes.');
    if (!args.includes('--no-backup') && await local.hasLedger()) await keep({ last: true });
    local.reset(); break;
  default: console.log(usage); process.exitCode = command ? 1 : 0;
}
