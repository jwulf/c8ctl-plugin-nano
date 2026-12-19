import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';

const doc = readFileSync(new URL('./docs/fleet-memory-protection.md', import.meta.url), 'utf8');
const section1 = doc.split('## 1. Per-run limits')[1].split('\n## ')[0];

test('section 1: reload only picks up config.json; NANO_MEMORY_* needs a supervisor restart', () => {
  assert.match(section1, /reload only picks up the `config\.json` `memoryLimits` change/);
  assert.match(section1, /NANO_MEMORY_\*[\s\S]*inherited\s+from the supervisor daemon/);
  assert.match(section1, /restarting the\s+supervisor, not just reloading/);
});

test('checklist verifies the memory limits log line', () => {
  assert.match(doc.split('## Checking')[1], /grep -h 'memory limits:'.*expected mode/);
});
