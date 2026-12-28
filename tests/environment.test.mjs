import assert from 'node:assert/strict';
import { test } from 'node:test';
import { solutionOf } from '../scripts/environment.mjs';

test('an environment keeps serving the Solution it served, unless another is asked for', () => {
  assert.equal(solutionOf('solution-v3/package', undefined), 'solution-v3/package');
  assert.equal(solutionOf(undefined, { solution: 'solution-v3/package' }), 'solution-v3/package');
  assert.equal(solutionOf('custom/package', { solution: 'solution-v3/package' }), 'custom/package', 'what is asked for wins');
  assert.equal(solutionOf(undefined, { inputs: 'x' }), 'solution-v3/package', 'defaults to MondayV3');
  assert.equal(solutionOf(undefined, undefined), 'solution-v3/package');
});
