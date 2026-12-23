// SDK types for the host-injected client (issue #712). Types only: referenced from JSDoc,
// never loaded at runtime and not published.
//
// The plugin never ships the SDK: at runtime the client comes from
// `globalThis.c8ctl.createClient()`, i.e. from the host c8ctl's own pinned
// `@camunda8/orchestration-cluster-api`. So we type it from c8ctl itself
// (`@camunda8/cli`, the dev dependency pinned to `c8ctl.minVersion`), and the
// SDK version follows c8ctl instead of drifting in a separate pin.
import type { C8ctlPluginRuntime } from '@camunda8/cli/runtime';

/** The SDK client c8ctl injects (`globalThis.c8ctl.createClient()`). */
export type CamundaClient = ReturnType<C8ctlPluginRuntime['createClient']>;

/** The SDK's branded process instance key, derived from the client's signatures. */
export type ProcessInstanceKey = NonNullable<
  Awaited<ReturnType<CamundaClient['getProcessInstance']>>['processInstanceKey']
>;

/**
 * Test fake of the SDK client (issue #708): `Partial<CamundaClient>` with each method's
 * PARAMETERS taken from the real signature, so a fake can't accept a call shape the
 * SDK rejects. Return types are loosened (a fake resolves a plain value / Promise, not
 * the SDK's CancelablePromise of the full response type).
 */
export type SdkFake = {
  [K in keyof CamundaClient]?: CamundaClient[K] extends (...args: infer A) => unknown
    ? (...args: A) => unknown
    : CamundaClient[K];
};
