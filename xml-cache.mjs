// Persistent on-disk BPMN XML cache for `--auto` job-type discovery (issue #445).
//
// Deployed process-definition XML is immutable per `processDefinitionKey`, so it
// is cached on disk, keyed by engine URL (hashed directory) and definition key,
// and SHARED by every worker on the host. A replacement worker then needs only
// the cheap key search plus a disk read per key, instead of re-crawling the
// engine (≈1 s/request over a slow link × thousands of definitions). Writes are
// atomic (temp file + rename) so concurrent workers never see a torn file. All
// disk errors fail open: the cache degrades to a pass-through, never a failure.
import { mkdir, readFile, writeFile, rename, rm } from 'node:fs/promises';
import { createHash, randomBytes } from 'node:crypto';
import { join } from 'node:path';
import { markCachedRead } from './lib/engine-read-stats.mjs';

/** Default max concurrent XML fetches (issue #445). */
export const DEFAULT_XML_FETCH_CONCURRENCY = 8;

/** The per-engine cache directory: `<root>/<sha256(engineUrl)[0..16]>`. */
export function xmlCacheDirFor(root, engineUrl) {
  // Only scheme + host are case-insensitive; the path/query keep their case so
  // engines mounted at /Engine and /engine never share a cache (PR #450 review).
  const raw = String(engineUrl || '').trim().replace(/\/+$/, '');
  let norm = raw;
  try {
    const u = new URL(raw);
    norm = `${u.protocol}//${u.host}${u.pathname.replace(/\/+$/, '')}${u.search}`;
  } catch { /* not a URL: hash it verbatim */ }
  return join(root, createHash('sha256').update(norm).digest('hex').slice(0, 16));
}

/** A safe file name for a definition key (keys are numeric, but never trust that). */
function fileFor(dir, key) {
  const k = String(key);
  const safe = /^[A-Za-z0-9_-]{1,128}$/.test(k) ? k : `h-${createHash('sha256').update(k).digest('hex')}`;
  return join(dir, `${safe}.bpmn`);
}

/** Create a disk XML cache rooted at `dir`: `{ dir, get(key), put(key, xml) }`. */
export function createDiskXmlCache(dir) {
  // mkdir on EVERY write (cheap, idempotent): a memoized promise would leave a live
  // worker unable to repopulate the cache after `nano clean` deletes it (PR #450 review).
  const ensureDir = () => mkdir(dir, { recursive: true, mode: 0o700 });
  return {
    dir,
    async get(key) {
      try {
        return await readFile(fileFor(dir, key), 'utf8');
      } catch {
        return undefined;
      }
    },
    async put(key, xml) {
      const target = fileFor(dir, key);
      const tmp = `${target}.${process.pid}.${randomBytes(4).toString('hex')}.tmp`;
      try {
        await ensureDir();
        await writeFile(tmp, String(xml), { mode: 0o600 });
        await rename(tmp, target);
      } catch {
        await rm(tmp, { force: true }).catch(() => {});
      }
    },
  };
}

/**
 * Wrap a raw reconcile reader so `getProcessDefinitionXml` reads through the disk
 * cache: a hit never touches the engine; a miss fetches and stores the XML.
 * `stats` counts hits/misses for logging and tests.
 */
export function withDiskXmlCache(reader, cache) {
  const stats = { hits: 0, misses: 0 };
  return {
    stats,
    searchProcessDefinitionKeys: (signal) => reader.searchProcessDefinitionKeys(signal),
    async getProcessDefinitionXml(key, signal) {
      const cached = await cache.get(key);
      if (cached !== undefined) {
        stats.hits += 1;
        markCachedRead();
        return cached;
      }
      stats.misses += 1;
      const xml = await reader.getProcessDefinitionXml(key, signal);
      await cache.put(key, xml);
      return xml;
    },
  };
}

/**
 * Run `fn` over `items`, at most `limit` at a time, settling every item (like
 * `Promise.allSettled`, in input order). Stops starting new items once `signal`
 * aborts; the unstarted items settle as rejected with the abort reason.
 */
export async function mapSettledBounded(items, limit, fn, { signal } = {}) {
  const out = new Array(items.length);
  let next = 0;
  const n = Math.max(1, Math.floor(limit) || 1);
  const lane = async () => {
    while (next < items.length) {
      const i = next++;
      if (signal?.aborted) {
        out[i] = { status: 'rejected', reason: signal.reason ?? new Error('aborted') };
        continue;
      }
      try {
        out[i] = { status: 'fulfilled', value: await fn(items[i], i) };
      } catch (reason) {
        out[i] = { status: 'rejected', reason };
      }
    }
  };
  await Promise.all(Array.from({ length: Math.min(n, items.length) }, lane));
  return out;
}
