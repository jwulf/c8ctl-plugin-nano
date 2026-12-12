#!/usr/bin/env node
/**
 * Delete an orphan release tag left by a failed publish (issue #437).
 *
 *   node scripts/release-cleanup-tag.mjs [--remote origin]
 *
 * semantic-release pushes the `v<version>` tag BEFORE its publish step. If a
 * publish then fails (e.g. a Sigstore/Rekor 500), the tag stays on HEAD and the
 * next run sees HEAD as already released and does nothing. Run from the release
 * job on failure: every `v*` tag that points at HEAD and has NO GitHub release is
 * deleted locally and on the remote, so a plain re-run recomputes the same
 * version and the idempotent publish finishes the partial release. A tag that
 * already has a GitHub release is a completed release and is never touched.
 */

import { execFileSync } from 'node:child_process';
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
 * Query the push destination's release for `tag` directly via the REST API.
 * Only an explicit HTTP 404 means "no release"; anything else (unknown repo,
 * network/auth error) is uncertain and keeps the tag (fail safe).
 */
export function makeHasRelease(repo, run = (args) => execFileSync('gh', args, { stdio: 'pipe', encoding: 'utf8' })) {
  return (tag) => {
    if (!repo) return true;
    try {
      run(['api', `repos/${repo}/releases/tags/${encodeURIComponent(tag)}`]);
      return true;
    } catch (err) {
      const out = `${err.stdout || ''}${err.stderr || ''}`;
      return !/\(HTTP 404\)/.test(out);
    }
  };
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

export function cleanupOrphanTags({ cwd = process.cwd(), remote = 'origin', hasRelease, preexisting = [], log = console } = {}) {
  if (!hasRelease) {
    hasRelease = makeHasRelease(pushRepoOf(remote, cwd));
  }
  const keep = new Set(preexisting);
  const tags = git(['tag', '--points-at', 'HEAD', '--list', 'v*'], cwd)
    .split('\n')
    .filter(Boolean);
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
      git(['push', remote, `:refs/tags/${tag}`], cwd);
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
  const i = process.argv.indexOf('--remote');
  const j = process.argv.indexOf('--preexisting');
  const preexisting = j > 0 ? String(process.argv[j + 1] || '').split(/[\s,]+/).filter(Boolean) : [];
  cleanupOrphanTags({ remote: i > 0 ? process.argv[i + 1] : 'origin', preexisting });
}
