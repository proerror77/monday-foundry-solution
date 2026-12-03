#!/usr/bin/env node
import { environment } from './environment.mjs';

const [command, ...args] = process.argv.slice(2);
const local = environment();
const usage = 'npm run local -- up | down | status | logs [service] | token <principal> | reset --yes';
switch (command) {
  case 'up':
    await local.up();
    console.log(`\nOntology:  ${local.base}\nWorkbench: ${local.base}/workbench/\nToken:     npm run -s local -- token operator`);
    break;
  case 'down': local.down(); break;
  case 'status': local.compose(['ps', '--all']); break;
  case 'logs': local.compose(['logs', '--tail', '80', ...args]); break;
  case 'token': if (!args[0]) throw new Error(usage); console.log(await local.token(args[0])); break;
  case 'reset':
    if (args[0] !== '--yes') throw new Error('This deletes the local database and key. Repeat with --yes.');
    local.reset(); break;
  default: console.log(usage); process.exitCode = command ? 1 : 0;
}
