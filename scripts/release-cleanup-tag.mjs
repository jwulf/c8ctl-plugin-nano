#!/usr/bin/env node
/**
 * Delete an orphan release tag left by a failed publish (issue #437).
 *
 *   node scripts/release-cleanup-tag.mjs [--remote origin]
 *
 * semantic-release pushes the `v<version>` tag BEFORE its publish step. If a
 * publish then fails (e.g. a Sigstore/Rekor 500), the tag stays on HEAD and the
 * next run sees HEAD as already released and does nothing. Run from the release
 * job on failure: the exact tag this run's semantic-release created (from its log),
 * if it still points at HEAD and NO GitHub release (published or draft) exists, is
 * deleted locally and on the remote, so a plain re-run recomputes the same
 * version and the idempotent publish finishes the partial release. A tag that
 * already has a GitHub release is a completed release and is never touched.
 */

import { execFileSync } from 'node:child_process';
import { existsSync, readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

function git(args, cwd) {
  return execFileSync('git', args, { cwd, encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'] }).trim();
}

/** `owner/name` of a github.com remote URL, or null when it is not one. */
export function githubRepoOf(url) {
  const m = /^(?:https:\/\/(?:[^@/]+@)?github\.com\/|git@github\.com:|ssh:\/\/git@github\.com\/)([\w.-]+)\/([\w.-]+?)(?:\.git)?\/?$/.exec(String(url || '').trim());
  return m ? `${m[1]}/${m[2]}` : null;
}

/**
 * Whether ANY release (published OR draft) on the github.com push destination
 * references `tag`. The release-by-tag endpoint only sees published releases, so
 * this walks the paginated release list (the job token has contents:write, which
 * sees drafts), pinned to `--hostname github.com` so a configured GH_HOST can't
 * redirect it. Any error, unknown repo or unparseable page keeps the tag (fail safe).
 */
export function makeHasRelease(repo, run = (args) => execFileSync('gh', args, { stdio: 'pipe', encoding: 'utf8' })) {
  return (tag) => {
    if (!repo) return true;
    try {
      for (let page = 1; page <= 100; page++) {
        const rows = JSON.parse(run(['api', '--hostname', 'github.com', `repos/${repo}/releases?per_page=100&page=${page}`]));
        if (!Array.isArray(rows)) return true;
        if (rows.some((r) => !r || typeof r.tag_name !== 'string' || r.tag_name === tag)) return true;
        if (rows.length < 100) return false;
      }
      return true; // too many pages to be sure
    } catch {
      return true;
    }
  };
}

/**
 * Tags this run's semantic-release created or was about to create, from its log.
 * `Created tag vX` is logged only after BOTH the tag and the git-notes pushes, so
 * a notes-push failure would leave a pushed tag with no record; semantic-release
 * also logs `The next release version is X` BEFORE it creates/pushes the tag,
 * which records the exact tag (default `v${version}` tagFormat) up front. The
 * local-tag object + preexisting snapshot + push lease still gate any delete.
 */
export function createdTagsFromLog(text) {
  // Only semantic-release's OWN logger lines count (`[time] [semantic-release] › <icon>  ...`,
  // the whole line): commit messages echoed by the commit analyzer are logged under a
  // plugin scope / as raw continuation lines, so their text can't nominate a tag.
  const lines = String(text || '').split(/\r?\n/);
  const own = (re) => lines.map((l) => re.exec(l)).filter(Boolean).map((m) => m[1]);
  const head = String.raw`^\[[^\]\n]*\] \[semantic-release\] › \S+\s+`;
  const created = own(new RegExp(`${head}Created tag (v\\S+)\\s*$`));
  const planned = own(new RegExp(`${head}The next release version is (\\d+\\.\\d+\\.\\d+\\S*)\\s*$`)).map((v) => `v${v}`);
  return [...new Set([...created, ...planned])];
}

/**
 * `owner/name` of the remote's single PUSH destination (where the tag delete
 * goes), or null — keep every tag — when the remote is unknown, has several push
 * URLs, or is not github.com. The fetch URL is never used: it may name a
 * different repository than the one the delete reaches.
 */
export function pushRepoOf(remote, cwd) {
  let urls;
  try { urls = git(['remote', 'get-url', '--push', '--all', remote], cwd).split('\n').filter(Boolean); } catch { return null; }
  return urls.length === 1 ? githubRepoOf(urls[0]) : null;
}

export function cleanupOrphanTags({ cwd = process.cwd(), remote = 'origin', hasRelease, created = [], preexisting = [], log = console } = {}) {
  if (!hasRelease) {
    hasRelease = makeHasRelease(pushRepoOf(remote, cwd));
  }
  const keep = new Set(preexisting);
  // Only the exact tag(s) this run's semantic-release reported creating, and only
  // while they still point at HEAD. Tags fetched later (someone else's tag at the
  // same commit) are never candidates.
  const atHead = new Set(git(['tag', '--points-at', 'HEAD', '--list', 'v*'], cwd).split('\n').filter(Boolean));
  const tags = [...new Set(created)].filter((t) => atHead.has(t));
  const deleted = [];
  for (const tag of tags) {
    // Only this run's own tag may be deleted: a tag that already pointed at HEAD
    // before semantic-release ran was not created by this attempt.
    if (keep.has(tag)) {
      log.log(`keep ${tag} (existed before this run)`);
      continue;
    }
    if (hasRelease(tag)) {
      log.log(`keep ${tag} (GitHub release exists)`);
      continue;
    }
    log.warn(`::warning::deleting orphan tag ${tag} (publish failed before the GitHub release); re-run Release to finish it`);
    try {
      // Lease against the object this run created: if the remote tag was moved
      // or re-created by anyone else, the delete is refused.
      const oid = git(['rev-parse', `refs/tags/${tag}`], cwd);
      git(['push', `--force-with-lease=refs/tags/${tag}:${oid}`, remote, `:refs/tags/${tag}`], cwd);
    } catch (err) {
      log.warn(`::warning::could not delete remote tag ${tag}: ${err.stderr || err.message}`);
      continue;
    }
    git(['tag', '-d', tag], cwd);
    deleted.push(tag);
  }
  return deleted;
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const arg = (name) => { const i = process.argv.indexOf(name); return i > 0 ? process.argv[i + 1] : undefined; };
  const read = (f) => { try { return f ? readFileSync(f, 'utf8') : ''; } catch { return ''; } };
  // The snapshot must be READ successfully (empty is fine): an unreadable one is not
  // an empty one, so deletion stays disabled.
  const readSnapshot = (f) => { try { return f ? readFileSync(f, 'utf8') : null; } catch { return null; } };
  // Newline-separated snapshot file: tag names may contain any non-newline char.
  // Only a tag this run's semantic-release LOGGED creating is a candidate, and
  // only with a readable pre-run snapshot. Tags merely present at HEAD (possibly
  // fetched by semantic-release from someone else) are never inferred as ours;
  // without either record nothing is deleted (fail safe: a re-run via
  // publish_tag recovers the partial release instead).
  const snap = arg('--preexisting-file');
  const snapText = snap && existsSync(snap) ? readSnapshot(snap) : null;
  if (snapText === null) {
    console.warn('::warning::no readable pre-run tag snapshot; keeping every tag');
  } else {
    const preexisting = snapText.split('\n').filter(Boolean);
    const created = createdTagsFromLog(read(arg('--semrel-log')));
    cleanupOrphanTags({ remote: arg('--remote') || 'origin', created, preexisting });
  }
}
