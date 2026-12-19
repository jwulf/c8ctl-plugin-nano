// The final OBJECT on a TOOL_RESULT, never a separate conversation turn.
const KIND = 'nano.toolResources.v1';

// ACP metadata is untrusted. Copy only the four counters, not arbitrary keys.
export function resourceBlock(resources) {
  if (resources?.version !== 1) return null;
  const object = { kind: KIND };
  for (const key of ['wallUs', 'userUs', 'systemUs', 'maxRssBytes']) {
    const value = resources[key];
    if (!Number.isSafeInteger(value) || value < 0) return null;
    object[key] = value;
  }
  return { contentType: 'OBJECT', object };
}

export function isResourceBlock(block) {
  return block?.contentType === 'OBJECT' && block.object?.kind === KIND;
}
