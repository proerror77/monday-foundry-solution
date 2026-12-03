#!/usr/bin/env node
// What a study, an agent or a person asks before and after looking at data.
import { fileURLToPath } from 'node:url';
import { environment } from './environment.mjs';

const usage = `npm run -s ontology -- <command>

  window  <market> <first-day> <last-day>              who has looked at, or reserved, these days
  study   <id> <question>                              register a planned study
  claim   <study> <claim-id> <market> <first> <last>   reserve untouched days before scoring them
  look    <study> <look-id> <market> <first> <last> <role>
                                                       declare a look before taking it
          roles: development walk_forward_oos out_of_sample holdout_scored diagnostic
  tried   <hypothesis>                                 what has been found about a hypothesis
  import                                               import the recorded studies

  load-trading [folder]                                make the trading system what its tables say (.local/trading)
  trading                                              what it holds in all, what is running it, what is not safe

A refusal exits with status 1: do not look.`;

const [command, ...args] = process.argv.slice(2);
const local = environment(process.env.MONDAY_PROJECT, process.env.MONDAY_PORT && Number(process.env.MONDAY_PORT));
const market = id => ({ type: 'Market', id });
const study = id => ({ type: 'Study', id });
const need = count => { if (args.length < count) { console.error(usage); process.exit(2); } };

try {
  switch (command) {
    case 'window': {
      need(3);
      const [id, firstDay, lastDay] = args;
      const report = await (await local.client('research-agent')).call('MarketDayReport', { market: market(id), firstDay, lastDay });
      console.log(JSON.stringify(report, null, 2));
      if (!report.untouched) process.exitCode = 1;
      break;
    }
    case 'study': {
      need(2);
      const [id, ...question] = args;
      await (await local.client('study-runner')).apply('RegisterStudy', { id, title: id, question: question.join(' '), boundary: 'out_of_boundary_diagnostic', state: 'planned' });
      console.log(`registered ${id}`);
      break;
    }
    case 'claim': {
      need(5);
      const [by, id, on, firstDay, lastDay] = args;
      await (await local.client('study-runner')).apply('ClaimUntouchedHoldout', { id, title: id, study: study(by), market: market(on), firstDay, lastDay, statement: `${on} ${firstDay}..${lastDay} is untouched` });
      console.log(`${by} holds ${on} ${firstDay}..${lastDay}`);
      break;
    }
    case 'look': {
      need(6);
      const [by, id, on, firstDay, lastDay, role] = args;
      await (await local.client('study-runner')).apply('RecordExposure', { id, title: id, study: study(by), market: market(on), firstDay, lastDay, role });
      console.log(`declared: ${by} looks at ${on} ${firstDay}..${lastDay} as ${role}`);
      break;
    }
    case 'tried': {
      need(1);
      const reader = await local.client('operator');
      for (const finding of await reader.linked({ type: 'Hypothesis', id: args[0] }, 'findings', 'Finding')) {
        const [exposure] = await reader.linked(finding.ref, 'exposure', 'Exposure');
        const [by] = await reader.linked(exposure.ref, 'study', 'Study');
        const { verdict, netBps, sampleCount, statement } = finding.properties;
        console.log(`${verdict.padEnd(12)} ${String(netBps ?? '').padStart(6)} bps  N=${String(sampleCount ?? '?').padEnd(6)} ${exposure.properties.role.padEnd(17)} ${by.ref.id}\n  ${statement}`);
      }
      break;
    }
    case 'import': {
      const { importStudies, evidence, localEvidence } = await import('./import-studies.mjs');
      const operator = await local.client('operator');
      for (const record of [evidence, ...localEvidence()]) {
        await importStudies(operator, record);
        console.log(`imported ${record.studies.map(s => s.id).join(', ')}`);
      }
      break;
    }
    case 'load-trading': {
      const { load, readTables } = await import('./trading.mjs');
      const { counts, missing } = await load(await local.client('trading-reader'), readTables(args[0] ?? fileURLToPath(new URL('../.local/trading', import.meta.url))));
      for (const [table, { rows, gone }] of Object.entries(counts)) console.log(`${table}: ${rows}${gone ? `, ${gone} gone` : ''}`);
      for (const line of missing) console.log(`not on record: ${line}`);
      break;
    }
    case 'trading': {
      const { print } = await import('./trading.mjs');
      console.log(print(await (await local.client('operator')).call('TradingSafety', {})));
      break;
    }
    default: console.log(usage); if (command) process.exitCode = 2;
  }
} catch (error) {
  console.error(error.status ? `refused (${error.status}): ${error.body?.error ?? error.message}` : error.message);
  process.exitCode = 1;
}
