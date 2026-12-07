import assert from 'node:assert/strict';
import { test } from 'node:test';
import { solutionOf } from '../scripts/environment.mjs';

test('an environment keeps serving the Solution it served, unless another is asked for', () => {
  assert.equal(solutionOf('solution-v2/package', undefined), 'solution-v2/package');
  assert.equal(solutionOf(undefined, { solution: 'solution-v2/package' }), 'solution-v2/package', 'a restore starts V2 again, not V1');
  assert.equal(solutionOf('solution', { solution: 'solution-v2/package' }), 'solution', 'what is asked for wins');
  assert.equal(solutionOf(undefined, { inputs: 'x' }), 'solution', 'an environment from before served V1');
  assert.equal(solutionOf(undefined, undefined), 'solution');
});
