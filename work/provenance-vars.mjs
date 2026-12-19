// Flat agent-result provenance completion variables (issue #691): `toolchain` and `image`.
// FEEL cannot read the dotted `io.nanobpm.agentResult` variable, so these ride as flat
// variables next to branch / commits / pushed / pullRequest. Both are null when unknown.
import { execFile } from 'node:child_process';

const DIGEST_RE = /@(sha256:[0-9a-f]{64})$/i;
const OK = new Set(['present', 'installed']);

/** The resolved runtime toolchain: labels of the pinned toolchains that were present/installed, or null. */
export function resolvedToolchainVar(results) {
  const labels = [...new Set((results || []).filter((r) => r && OK.has(r.status) && r.label).map((r) => String(r.label)))];
  return labels.length ? labels.join(', ') : null;
}

/** `<repo>@sha256:…` from a pinned reference or an inspect RepoDigests entry, else null. */
export function digestFromRef(ref) {
  const s = typeof ref === 'string' ? ref.trim() : '';
  return DIGEST_RE.test(s) ? s : null;
}

/**
 * The container image digest for a container job (`docker|podman image inspect`), or null
 * for host jobs / on any failure. `env` must be the launch env so the same daemon is queried. A digest-pinned reference is returned without inspecting.
 */
export async function imageDigestVar(image, sandbox, { exec = execFile, timeoutMs = 10_000, env } = {}) {
  if (!image || (sandbox !== 'docker' && sandbox !== 'podman')) return null;
  const pinned = digestFromRef(image);
  if (pinned) return pinned;
  return new Promise((resolve) => {
    try {
      exec(sandbox, ['image', 'inspect', '--format', '{{json .RepoDigests}}', String(image)], { timeout: timeoutMs, ...(env ? { env } : {}) }, (err, stdout) => {
        if (err) return resolve(null);
        try { const list = JSON.parse(String(stdout).trim()); resolve(Array.isArray(list) ? (list.map(digestFromRef).find(Boolean) || null) : null); } catch { resolve(null); }
      });
    } catch { resolve(null); }
  });
}
