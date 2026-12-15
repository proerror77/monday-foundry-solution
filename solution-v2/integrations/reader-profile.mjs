import { DEFAULT_SOURCE_SECRET } from './sync.mjs';

// Pin the expected references independently of the connections returned by Foundry.
export function readerRefs(profile) {
  if (profile === undefined) return { Trading: DEFAULT_SOURCE_SECRET, Data: DEFAULT_SOURCE_SECRET };
  if (profile === 'monday-split') return { Trading: 'monday-inventory-reader', Data: DEFAULT_SOURCE_SECRET };
  throw new Error('Unknown MONDAY_READER_PROFILE');
}
