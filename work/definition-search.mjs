// Concurrent listing of the deployed process-definition keys (issue #453).

export const DEFINITION_PAGE_SIZE = 100;
export const DEFINITION_PAGE_CONCURRENCY = 8;

/**
 * List every process-definition key, `concurrency` pages at a time.
 *
 * The first page is read alone. Its `page.totalItems` only decides how many pages are asked for
 * at once; the end of the list is always a page that is not full. A total that is missing, too
 * low or a capped lower bound therefore costs round trips, never keys. Any failed page fails the
 * listing: a short key list would look like definitions that are no longer deployed. It also
 * cancels the pages still in flight (and their retries), which nobody would wait for any more.
 *
 * @param {{ restAddress: string, fetch: (url: string, init: any) => Promise<any>, pageSize?: number, concurrency?: number }} opts
 * @returns {Promise<string[]>}
 */
export async function searchDefinitionKeys({ restAddress, fetch, pageSize = DEFINITION_PAGE_SIZE, concurrency = DEFINITION_PAGE_CONCURRENCY }) {
  const controller = new AbortController();
  const readPage = async (from) => {
    const res = await fetch(`${restAddress}/process-definitions/search`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ page: { from, limit: pageSize } }),
      signal: controller.signal,
    });
    if (!res.ok) {
      const err = new Error(`C8 REST process-definitions/search failed: ${res.status} ${res.statusText}`);
      // Pages run side by side, so the status must come from this response, not the last one seen.
      throw Object.assign(err, { status: res.status });
    }
    const body = await res.json();
    return { items: Array.isArray(body?.items) ? body.items : [], total: Number(body?.page?.totalItems) || 0 };
  };

  const keys = new Set();
  const add = ({ items }) => {
    for (const item of items) {
      const key = item?.processDefinitionKey;
      if (typeof key === 'string' || typeof key === 'number') keys.add(String(key));
    }
  };
  const first = await readPage(0);
  add(first);
  let done = first.items.length < pageSize;
  let from = pageSize;
  while (!done) {
    // Up to and including offset `total`: when the last page is full, the empty page after it
    // is read in the same round.
    const expected = Math.floor((first.total - from) / pageSize) + 1;
    const count = Math.min(Math.max(1, expected), Math.max(1, concurrency));
    const pages = await Promise.all(Array.from({ length: count }, (_, i) => readPage(from + i * pageSize)))
      .catch((err) => { controller.abort(err); throw err; });
    pages.forEach(add);
    done = pages.some((p) => p.items.length < pageSize);
    from += count * pageSize;
  }
  return [...keys];
}
