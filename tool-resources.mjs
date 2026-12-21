// The final OBJECT on a TOOL_RESULT, never a separate conversation turn.
const KIND = 'nano.toolResources.v1';
const SAMPLE_INTS = ['rssMiBMs', 'coveredMs', 'sampleCount', 'intervalMs'];

const nonNegInt = (v) => Number.isSafeInteger(v) && v >= 0;

// Optional `resources.memorySample` (nanobpm/nano-coder#601): a version-1 process-tree
// RSS integral in MiB·ms. Untrusted: only the seven documented fields are copied, and a
// sample that fails any check is dropped (null) without affecting the legacy counters.
export function memorySample(sample, wallUs) {
  if (sample === null || typeof sample !== 'object' || Array.isArray(sample)) return null;
  if (sample.version !== 1 || sample.scope !== 'process-tree' || typeof sample.partial !== 'boolean') return null;
  if (!SAMPLE_INTS.every((k) => nonNegInt(sample[k]))) return null;
  const { rssMiBMs, coveredMs, sampleCount, intervalMs } = sample;
  // No usable interval => the producer omits the sample; a zero count is malformed.
  if (intervalMs <= 0 || sampleCount < 1 || coveredMs < 1) return null;
  // Coverage cannot exceed the command's wall time (1ms slack for rounding).
  if (Number.isSafeInteger(wallUs) && coveredMs > Math.ceil(wallUs / 1000) + 1) return null;
  return { version: 1, rssMiBMs, coveredMs, sampleCount, intervalMs, scope: 'process-tree', partial: sample.partial };
}

// ACP metadata is untrusted. Copy only the four counters (+ a validated
// memorySample), not arbitrary keys.
export function resourceBlock(resources) {
  if (resources?.version !== 1) return null;
  const object = { kind: KIND };
  for (const key of ['wallUs', 'userUs', 'systemUs', 'maxRssBytes']) {
    const value = resources[key];
    if (!nonNegInt(value)) return null;
    object[key] = value;
  }
  const sample = memorySample(resources.memorySample, object.wallUs);
  if (sample) object.memorySample = sample;
  return { contentType: 'OBJECT', object };
}

export function isResourceBlock(block) {
  return block?.contentType === 'OBJECT' && block.object?.kind === KIND;
}
