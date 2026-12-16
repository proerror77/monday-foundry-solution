#!/usr/bin/env node
import { parseArgs } from 'node:util';
import { readFileSync } from 'node:fs';
import { createTargetDefaults, resolveFoundryClient } from '../solution-v2/integrations/foundry-target.mjs';
import { strategyLineage } from '../solution-v2/integrations/strategy-lineage.mjs';
import { document } from '../solution-v2/ontology/index.mjs';

try {
  const { values } = parseArgs({ options: { 'local-files': { type: 'string' } } });
  const target = createTargetDefaults();
  if (!target.foundryUrl || target.ontology !== 'MondayV2' || target.org !== 'monday') {
    throw new Error('Expected a unified MondayV2 endpoint');
  }
  const files = values['local-files'] ? JSON.parse(readFileSync(values['local-files'], 'utf8')) : {};
  if (!files || Array.isArray(files) || typeof files !== 'object' || Object.keys(files).some(k => !/^[a-f0-9]{64}$/.test(k))) {
    throw new Error('Invalid local evidence map');
  }
  const report = await strategyLineage(await resolveFoundryClient(target), document, { files });
  console.log(JSON.stringify(report, null, 2));
} catch (error) {
  console.error('MondayV2 read failed. Check endpoint, identity, access and evidence inputs.',
    Number.isInteger(error.status) ? error.status : '');
  process.exitCode = 1;
}
