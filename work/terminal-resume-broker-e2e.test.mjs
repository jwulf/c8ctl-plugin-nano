// Issue #772: a job redelivered after its agent already FINISHED must not run the agent again (#250), checked
// against a REAL broker through the real entry point, `c8ctl nano work`:
//   1. the worker runs a stub harness, sets the AgentInstance to IDLE and dies before it settles the job;
//   2. a second worker gets the redelivered job: no harness, no AgentInstance write, an incident (retries 0);
//   3. the operator sets NANO_AGENT_RESUME_TERMINAL=rerun and retries: the harness runs again and the process ends.
//
// The disposable engine and the skip rule come from test-support/broker-e2e.mjs.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, readFileSync, writeFileSync } from 'node:fs';
import { pathToFileURL } from 'node:url';
import { skip, startBroker, until } from '../test-support/broker-e2e.mjs';

const JOB_TYPE = 'terminal-resume-e2e';

const BPMN = `<?xml version="1.0" encoding="UTF-8"?>
<bpmn:definitions xmlns:bpmn="http://www.omg.org/spec/BPMN/20100524/MODEL" xmlns:zeebe="http://camunda.org/schema/zeebe/1.0" id="d" targetNamespace="http://example.com/bpmn">
  <bpmn:process id="terminalResume" isExecutable="true">
    <bpmn:startEvent id="s"><bpmn:outgoing>f1</bpmn:outgoing></bpmn:startEvent>
    <bpmn:sequenceFlow id="f1" sourceRef="s" targetRef="t"/>
    <bpmn:serviceTask id="t">
      <bpmn:extensionElements>
        <zeebe:taskDefinition type="${JOB_TYPE}" retries="3"/>
        <zeebe:agentDefinition agentType="external"/>
        <zeebe:taskHeaders><zeebe:header key="io.nanobpm.agentTask.task.prompt" value="Do it once."/></zeebe:taskHeaders>
      </bpmn:extensionElements>
      <bpmn:incoming>f1</bpmn:incoming><bpmn:outgoing>f2</bpmn:outgoing>
    </bpmn:serviceTask>
    <bpmn:sequenceFlow id="f2" sourceRef="t" targetRef="e"/>
    <bpmn:endEvent id="e"><bpmn:incoming>f2</bpmn:incoming></bpmn:endEvent>
  </bpmn:process>
</bpmn:definitions>`;

// Loaded into the worker: records each AgentInstance write and its outcome. With LOSE_SETTLEMENT set, the worker
// dies as soon as the engine has accepted IDLE, i.e. before it settles the job. It first ends the job's lock, so
// that the engine redelivers the job at once instead of after the lock's normal length.
const SPY = `import { appendFileSync } from 'node:fs';
let host;
Object.defineProperty(globalThis, 'c8ctl', { configurable: true, get: () => host, set(v) {
  const create = v.createClient;
  v.createClient = function (...a) {
    const client = create.apply(this, a);
    for (const method of ['createAgentInstance', 'updateAgentInstance']) {
      const real = client[method];
      client[method] = async function (input, ...rest) {
        const log = (outcome) => appendFileSync(process.env.AGENT_WRITES, JSON.stringify({ method, status: input.status, outcome }) + '\\n');
        let answer;
        try { answer = await real.call(this, input, ...rest); } catch (e) { log(e?.status ?? String(e)); throw e; }
        log('ok');
        if (process.env.LOSE_SETTLEMENT && input.status === 'IDLE') {
          try {
            await client.updateJob({ jobKey: input.jobKey, leaseToken: input.jobLeaseToken, changeset: { timeout: 1 } });
          } finally { process.kill(process.pid, 'SIGKILL'); }
        }
        return answer;
      };
    }
    return client;
  };
  host = v;
} });
`;

const HARNESS = `import { appendFileSync, readFileSync, writeFileSync } from 'node:fs';
readFileSync(0);
appendFileSync(process.env.HARNESS_RUNS, 'run\\n');
writeFileSync(process.env.AGENT_RESULT_FILE, JSON.stringify({ served: true }));
`;

const lines = (file) => (existsSync(file) ? readFileSync(file, 'utf8').trim().split('\n') : []);
const now = { consistency: { waitUpToMs: 0 } };

test('c8ctl nano work: a job redelivered after its AgentInstance finished raises an incident instead of re-running the agent', { skip, timeout: 110_000 }, async (t) => {
  const { at, camunda, c8ctl } = await startBroker(t);
  writeFileSync(at('spy.mjs'), SPY);
  writeFileSync(at('harness.mjs'), HARNESS);
  const harnessRuns = () => lines(at('runs')).length;
  const writes = (name) => lines(at(name)).map((l) => JSON.parse(l));
  const work = (name, env = {}) => c8ctl(['nano', 'work', 'stub', '--name', name, '--job-type', JOB_TYPE], { NODE_OPTIONS: `--import=${pathToFileURL(at('spy.mjs')).href}`, AGENT_WRITES: at(name), ...env });

  const hire = c8ctl(['nano', 'hire', '--name', 'stub', '--rank', 'junior', '--command', process.execPath, '--arg', at('harness.mjs'), '--model', 'stub', '--capabilities', 'e2e', '--env', `HARNESS_RUNS=${at('runs')}`]);
  assert.equal(await hire.exited, 0, hire.log);
  await camunda.createDeployment({ resources: [new File([BPMN], 'terminal.bpmn')] });
  const { processInstanceKey } = await camunda.createProcessInstance({ processDefinitionId: 'terminalResume' });
  const filter = { processInstanceKey };
  const agentInstances = async () => (await camunda.searchAgentInstances({ filter }, now)).items;
  const job = async () => (await camunda.searchJobs({ filter }, now)).items[0];

  // 1. The agent runs and finishes; the worker dies before it settles the job.
  const first = work('first', { LOSE_SETTLEMENT: '1' });
  await first.exited;
  assert.equal(first.signalCode, 'SIGKILL', first.log.slice(-4000));
  assert.equal(harnessRuns(), 1);
  assert.deepEqual(writes('first'), [{ method: 'createAgentInstance', outcome: 'ok' }, { method: 'updateAgentInstance', status: 'IDLE', outcome: 'ok' }]);
  const [finished, ...others] = await agentInstances();
  assert.equal(finished?.status, 'IDLE');
  assert.equal(others.length, 0);
  assert.equal((await job()).retries, 3, 'the lost settlement left the job open, with its retries');

  // 2. The redelivered job becomes an incident; the agent does not run.
  const second = work('second');
  const incident = await until('the incident', second, async () => (await camunda.searchIncidents({ filter }, now)).items[0], 45_000);
  assert.match(incident.errorMessage, new RegExp(`agent already finished: AgentInstance ${finished.agentInstanceKey} is IDLE`));
  const failed = await job();
  assert.equal(failed.retries, 0);
  assert.equal(failed.jobKey, incident.jobKey);
  second.kill('SIGTERM');
  await second.exited; // whatever the worker still had to write or run is done now
  assert.equal(harnessRuns(), 1, `the harness ran again\n${second.log.slice(-4000)}`);
  // The producer adopted the instance (409) and was then discarded: it wrote nothing to it.
  assert.deepEqual(writes('second'), [{ method: 'createAgentInstance', outcome: 409 }]);
  assert.deepEqual(await agentInstances(), [finished], 'the finished instance is unchanged, and there is no second one');

  // 3. With the opt-out, retrying the job runs the agent again.
  await camunda.updateJob({ jobKey: failed.jobKey, changeset: { retries: 1 } });
  await camunda.resolveIncident({ incidentKey: incident.incidentKey });
  const third = work('third', { NANO_AGENT_RESUME_TERMINAL: 'rerun' });
  await until('the process to complete', third, async () => (await camunda.getProcessInstance({ processInstanceKey }, now)).state === 'COMPLETED', 45_000);
  assert.equal(harnessRuns(), 2);
});
