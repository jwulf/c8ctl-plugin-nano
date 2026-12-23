// @ts-check
// Typed SDK test fakes (issue #708). Wrap every fake SDK client in `sdkFake({...})`:
// each method's parameters are contextually typed from the real CamundaClient, so
// `npm run typecheck:worker` fails when a fake reads an argument the SDK never passes
// (or a call shape the SDK rejects). Returns are loosened: fakes resolve plain values.
/** @typedef {import('../types/c8ctl-sdk.ts').CamundaClient} CamundaClient */
/** @typedef {import('../types/c8ctl-sdk.ts').SdkFake} SdkFake */

/**
 * Extra non-SDK members (e.g. a `calls` recorder) are allowed and stay visible on the
 * result; SDK members are still contextually typed from the real client.
 * @template {SdkFake} T
 * @param {T} fake
 * @returns {CamundaClient & Omit<T, keyof CamundaClient>}
 */
export function sdkFake(fake) {
  return /** @type {any} */ (fake);
}

/**
 * A promise that never settles, with the SDK's CancelablePromise `cancel()`.
 * @param {() => void} onCancel
 */
export function pendingCancelable(onCancel) {
  return Object.assign(new Promise(() => {}), { cancel: onCancel });
}
