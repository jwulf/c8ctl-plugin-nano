// Issue #694 (acceptance item 2 of #679): a job's linked prompt resolves through the host SDK's typed
// getResourceContentBinary against a REAL broker, driven through the real entry point:
// `c8ctl nano work` (the pinned @camunda8/cli) serves one job of a deployed process whose service task
// links `prompt.md`, and a stub harness records the prompt it was given on stdin.
//
// The disposable engine and the skip rule come from test-support/broker-e2e.mjs.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, readFileSync, writeFileSync } from 'node:fs';
import { pathToFileURL } from 'node:url';
import { skip, startBroker } from '../test-support/broker-e2e.mjs';

const JOB_TYPE = 'linked-prompt-e2e';
const PROMPT = '# Héllo from the broker ✓\n\nDo the linked thing.\n';
const INLINE = 'INLINE FALLBACK PROMPT';

const BPMN = `<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0" id="d" targetNamespace="http://example.com/bpmn">
  <bpmn:process id="linkedPrompt" isExecutable="true">
    <bpmn:startEvent id="s"><bpmn:outgoing>f1</bpmn:outgoing></bpmn:startEvent>
    <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="t"/>
    <bpmn:serviceTask id="t">
      <bpmn:extensionElements>
        <zeebe:taskDefinition type="${JOB_TYPE}" retries="1"/>
        <zeebe:taskHeaders><zeebe:header key="io.nanobpm.agentTask.task.prompt" value="${INLINE}"/></zeebe:taskHeaders>
        <zeebe:linkedResources><zeebe:linkedResource resourceId="prompt.md" bindingType="latest" resourceType="GenericScript" linkName="prompt"/></zeebe:linkedResources>
      </bpmn:extensionElements>
      <bpmn:incoming>f1</bpmn:incoming><bpmn:outgoing>f2</bpmn:outgoing>
    </bpmn:serviceTask>
    <bpmn:sequenceFlow id="f2" sourceRef="t" targetRef="e"/>
    <bpmn:endEvent id="e"><bpmn:incoming>f2</bpmn:incoming></bpmn:endEvent>
  </bpmn:process>
</bpmn:definitions>`;

// Loaded into the c8ctl process: records each typed read and its outcome, then hands on the real one.
const SPY = `import { appendFileSync } from 'node:fs';
let host;
Object.defineProperty(globalThis, 'c8ctl', { configurable: true, get: () => host, set(v) {
  const create = v.createClient;
  v.createClient = function (...a) {
    const client = create.apply(this, a);
    const read = client.getResourceContentBinary;
    client.getResourceContentBinary = function (...b) {
      const p = read.apply(this, b);
      const log = (outcome) => appendFileSync(process.env.TYPED_READS, JSON.stringify({ resourceKey: b[0]?.resourceKey, outcome }) + '\\n');
      Promise.resolve(p).then(() => log('ok'), (e) => log(String(e)));
      return p;
    };
    return client;
  };
  host = v;
} });
`;

const HARNESS = `import { readFileSync, writeFileSync } from 'node:fs';
writeFileSync(process.env.HARNESS_INPUT, readFileSync(0));
writeFileSync(process.env.AGENT_RESULT_FILE, JSON.stringify({ served: true }));
`;

test('c8ctl nano work: a linked prompt deployed to a real broker reaches the harness through the typed SDK read', { skip, timeout: 110_000 }, async (t) => {
  const { at, camunda, c8ctl } = await startBroker(t);
  writeFileSync(at('spy.mjs'), SPY);
  writeFileSync(at('harness.mjs'), HARNESS);
  const spied = { NODE_OPTIONS: `--import=${pathToFileURL(at('spy.mjs')).href}`, TYPED_READS: at('typed-reads') };

  const hire = c8ctl(['nano', 'hire', '--name', 'stub', '--rank', 'junior', '--command', process.execPath, '--arg', at('harness.mjs'), '--model', 'stub', '--capabilities', 'e2e', '--env', `HARNESS_INPUT=${at('input.json')}`]);
  assert.equal(await hire.exited, 0, hire.log);

  const deployed = await camunda.createDeployment({ resources: [new File([BPMN], 'linked.bpmn'), new File([PROMPT], 'prompt.md')] });
  const resourceKey = String(deployed.resources[0]?.resourceKey);
  assert.match(resourceKey, /^\d+$/, JSON.stringify(deployed));

  const worker = c8ctl(['nano', 'work', 'stub', '--name', 'linked-prompt-e2e', '--job-type', JOB_TYPE], spied);
  // Answers when the process has completed (which takes the worker completing the job), else after requestTimeout.
  const done = camunda.createProcessInstance({ processDefinitionId: 'linkedPrompt', awaitCompletion: true, requestTimeout: 45_000, fetchVariables: ['served'] });
  const result = await Promise.race([done, worker.exited.then((code) => assert.fail(`the worker exited (${code})\n${worker.log.slice(-4000)}`))]);
  assert.equal(result.variables.served, true, `the harness result did not complete the process: ${JSON.stringify(result)}\n${worker.log.slice(-4000)}`);

  const input = JSON.parse(readFileSync(at('input.json'), 'utf8'));
  assert.ok(input.prompt.startsWith(PROMPT.trimEnd()), input.prompt.slice(0, 500));
  assert.ok(!input.prompt.includes(INLINE), 'the linked prompt wins over the inline one');
  const reads = !existsSync(at('typed-reads')) ? [] : readFileSync(at('typed-reads'), 'utf8').trim().split('\n').map((l) => JSON.parse(l));
  assert.deepEqual(reads, [{ resourceKey, outcome: 'ok' }], 'read once, through the typed SDK method');
});
