#!/usr/bin/env node
// What a study, an agent or a person asks before and after looking at data.
import { configuredClouds, environment } from './environment.mjs';

const usage = `npm run -s ontology -- <command>

  window  <market> <first-day> <last-day>              who has looked at, or reserved, these days
  study   <id> <question>                              register a planned study
  claim   <study> <claim-id> <market> <first> <last>   reserve untouched days before scoring them
  look    <study> <look-id> <market> <first> <last> <role>
                                                       declare a look before taking it
          roles: development walk_forward_oos out_of_sample holdout_scored diagnostic
  tried   <hypothesis>                                 what has been found about a hypothesis
  import                                               import the recorded studies

  read-clouds                                          record what the clouds in .local/clouds.json hold now
  hosts                                                which cloud, which host, what is open, what is gone

A refusal exits with status 1: do not look.`;

const [command, ...args] = process.argv.slice(2);
const local = environment();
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
    case 'read-clouds': {
      const { commandLine, readAccount } = await import('./read-clouds.mjs');
      const { recordClouds } = await import('./panorama.mjs');
      const results = await recordClouds(await local.client('cloud-reader'), configuredClouds(), { read: readAccount, run: commandLine });
      for (const { provider, recorded, reading, error } of results)
        console.log(error ? `${provider}: not recorded. ${error.body?.error ?? error.message}` : `${recorded}: ${reading.hosts.length} hosts, ${reading.formerHosts.length} gone, ${reading.openPorts.length} open ports, ${reading.storage.length} disks and buckets`);
      if (results.some(result => result.error)) process.exitCode = 1;
      break;
    }
    case 'hosts': {
      const { panorama, print } = await import('./panorama.mjs');
      console.log(print(await panorama(await local.client('operator'))));
      break;
    }
    default: console.log(usage); if (command) process.exitCode = 2;
  }
} catch (error) {
  console.error(error.status ? `refused (${error.status}): ${error.body?.error ?? error.message}` : error.message);
  process.exitCode = 1;
}
