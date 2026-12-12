module.exports = {
  branches: [
    { name: 'main' },
    { name: 'stable/*', range: '${name.replace(/^stable\\//,"")}.x', channel: '${name.replace(/^stable\\//,"")}-stable' },
  ],
  plugins: [
    '@semantic-release/commit-analyzer',
    '@semantic-release/release-notes-generator',
    // NOTE: no @semantic-release/changelog or @semantic-release/git plugin here.
    // The `main` branch is protected by a ruleset (added 2026-08-05) that
    // requires every change to go through a pull request. @semantic-release/git
    // pushes the `chore(release): x [skip ci]` commit STRAIGHT to main, which is
    // rejected (GH013 "Changes must be made through a pull request"), failing
    // the whole release. There is no usable bypass for the workflow's
    // GITHUB_TOKEN: GitHub refuses to add the github-actions app as a ruleset
    // bypass actor on a personal (non-org) repo. So we drop the branch commit-
    // back entirely: releases push only the git TAG (by semantic-release core;
    // tags are not covered by this branch ruleset), publish to npm, and record
    // the notes on the GitHub Release (via @semantic-release/github below). The
    // repo no longer auto-updates CHANGELOG.md (an existing file may become stale).
    // Platform packages: pin the root's optionalDependencies and stage one npm
    // package per platform from the downloaded binaries (prepare), then publish
    // them BEFORE the root meta-package (publish). This plugin is listed before
    // @semantic-release/npm so its publish step runs first.
    [
      '@semantic-release/exec',
      {
        prepareCmd:
          'node scripts/stamp-optional-deps.mjs ${nextRelease.version} && ' +
          'node scripts/build-platform-packages.mjs ${nextRelease.version} ./binaries',
        // Publishes every platform package AND the root meta-package (last),
        // idempotently (skip pkg@version already on npm) with retry/backoff on
        // Sigstore/Rekor 5xx, so a re-run can finish a partial release (#437).
        publishCmd: 'node scripts/publish-platform-packages.mjs ${nextRelease.version} --with-root --tag ${nextRelease.channel || "latest"}',
      },
    ],
    // npmPublish:false — @semantic-release/npm still bumps package.json's
    // version (prepare); the publish itself is the idempotent exec step above.
    ['@semantic-release/npm', { npmPublish: false }],
    '@semantic-release/github',
  ],
};
