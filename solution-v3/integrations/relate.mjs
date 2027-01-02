// The pinned engine returns only an ObjectRef from a committed edit. Decode the
// locked write's receipt here so consumers get counts, including on replay.
export async function relateV3DomainRecords(client, input, requestId) {
  const receipt = await client.apply('RelateV3DomainRecords', input, requestId);
  // Previous releases returned only the synthetic anchor, with no diagnostics.
  if (receipt?.id?.startsWith('relate:')) return null;
  const result = JSON.parse(receipt.id);
  if (receipt.type !== 'OperationalReview' || result?.domain !== input.domain
      || ![result.linked, result.unlinked, result.missingTargetsCount].every(n => Number.isSafeInteger(n) && n >= 0)
      || !Array.isArray(result.missingTargetsSample)) {
    throw new Error('Invalid RelateV3DomainRecords receipt');
  }
  return result;
}
