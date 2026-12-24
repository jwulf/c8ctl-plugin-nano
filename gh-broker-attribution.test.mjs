// Issue #777: the gh broker marks agent comments and refuses reviewer changes / `gh pr ready`.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, writeFileSync, rmSync, chmodSync, realpathSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { spawn, execFileSync } from 'node:child_process';
import { attributeGhCall, evaluateGhPolicy, buildGhScope, startGhBroker, installGhShim, shimPrepare } from './gh-broker.mjs';
import { withAgentMarker, blockStringValue, attributeGraphqlDocument, AGENT_COMMENT_MARKER as M } from './gh-broker-attribution.mjs';

const scope = buildGhScope({ primaryUrl: 'https://github.com/acme/app.git' });
const pol = (argv, stdin) => evaluateGhPolicy(argv, scope, { cwdRepos: ['acme/app'], cwdBranch: 'feat/x', env: {}, stdin });
const marked = (t) => `${M}\n\n${t}`;

test('withAgentMarker: own line, once, blank left blank', () => {
  assert.equal(withAgentMarker('hi'), marked('hi'));
  assert.equal(withAgentMarker('hi\n\n'), marked('hi\n\n'));
  for (const b of [marked('hi'), `hi\r\n${M}\r\nmore`, `  ${M}  `, '', ' \n']) assert.equal(withAgentMarker(b), b);
  // A mention inside prose or a quoted reply is not the marker line.
  assert.equal(withAgentMarker(`the \`${M}\` marker`), marked(`the \`${M}\` marker`));
  assert.equal(withAgentMarker(`> ${M}`), marked(`> ${M}`));
});

test('comment commands get the marker in argv', () => {
  const m = marked('x');
  for (const [argv, exp] of [
    [['pr', 'comment', '1', '--body', 'x'], ['pr', 'comment', '1', '--body', m]],
    [['issue', 'comment', '1', '--body=x', '-R', 'a/b'], ['issue', 'comment', '1', `--body=${m}`, '-R', 'a/b']],
    [['issue', '-R', 'a/b', 'comment', '1', '-bx'], ['issue', 'comment', '-R', 'a/b', '1', '-b', m]],
    [['pr', 'review', '1', '--approve', '-b', 'x'], ['pr', 'review', '1', '--approve', '-b', m]],
    [['pr', 'review', '1', '-cb', 'x'], ['pr', 'review', '1', '-c', '-b', m]],
    [['discussion', 'comment', '1', '-b', 'x'], ['discussion', 'comment', '1', '-b', m]],
    [['issue', 'close', '1', '-c', 'x'], ['issue', 'close', '1', '-c', m]],
    [['issue', 'reopen', '1', '-c', 'x'], ['issue', 'reopen', '1', '-c', m]],
    [['pr', 'close', '1', '-c', 'x'], ['pr', 'close', '1', '-c', m]],
  ]) {
    assert.deepEqual(attributeGhCall(argv).argv, exp, argv.join(' '));
    assert.deepEqual(attributeGhCall(exp).argv, exp, 'already marked: unchanged');
  }
});

test('comment commands get the marker in the stdin body', () => {
  for (const argv of [['pr', 'comment', '1', '--body-file', '-'], ['issue', 'comment', '1', '-F', '-'], ['pr', 'review', '1', '--comment', '--body-file=-']]) {
    assert.deepEqual(attributeGhCall(argv, 'x'), { argv, stdin: marked('x') });
    assert.equal(attributeGhCall(argv, marked('x')).stdin, marked('x'));
  }
});

const POSTS = ['repos/acme/app/issues/1/comments', 'repos/acme/app/pulls/1/comments', '/repos/acme/app/pulls/1/comments/9/replies',
  'repos/{owner}/{repo}/pulls/1/reviews', 'repos/acme/app/pulls/1/reviews/3/events', 'repos/acme/app/commits/abc/comments',
  'https://api.github.com/repos/acme/app/issues/1/comments'];
for (const ep of POSTS) {
  test(`gh api POST ${ep} gets the marker`, () => {
    assert.deepEqual(attributeGhCall(['api', ep, '-f', 'body=x']).argv, ['api', ep, '-f', `body=${marked('x')}`]);
    assert.deepEqual(attributeGhCall(['api', '-X', 'post', ep, '--field=body=x']).argv, ['api', '-X', 'post', ep, `--field=body=${marked('x')}`]);
    assert.equal(attributeGhCall(['api', ep, '-F', 'body=@-'], 'x').stdin, marked('x'));
    assert.deepEqual(JSON.parse(attributeGhCall(['api', ep, '--input', '-'], '{"body":"x","in_reply_to":4}').stdin), { body: marked('x'), in_reply_to: 4 });
  });
}

test('a review marks its inline comments too', () => {
  const ep = 'repos/acme/app/pulls/1/reviews';
  const j = JSON.parse(attributeGhCall(['api', ep, '--input', '-'], '{"event":"COMMENT","body":"x","comments":[{"path":"a","body":"y"}]}').stdin);
  assert.deepEqual(j, { event: 'COMMENT', body: marked('x'), comments: [{ path: 'a', body: marked('y') }] });
  assert.deepEqual(attributeGhCall(['api', ep, '-f', 'comments[][path]=a', '-f', 'comments[][body]=y']).argv,
    ['api', ep, '-f', 'comments[][path]=a', '-f', `comments[][body]=${marked('y')}`]);
});

test('calls that post no comment keep their argv and stdin', () => {
  for (const [argv, stdin] of [
    [['issue', 'create', '-t', 't', '-b', 'x']], [['pr', 'create', '-t', 't', '-F', '-'], 'x'], [['pr', 'edit', '1', '-b', 'x']],
    [['pr', 'merge', '1', '-b', 'x']], [['pr', 'review', '1', '--approve']], [['pr', 'comment', '1', '-b', '']],
    [['issue', '-R', 'a/b', 'view', '1']], [['api', '-iX', 'GET', 'repos/a/b/issues/1/comments']],
    [['api', 'repos/a/b/issues', '-f', 'body=x']], [['api', 'repos/a/b/issues/1/comments']],
    // An edit may target a comment a human wrote.
    [['api', '-X', 'PATCH', 'repos/a/b/issues/comments/9', '-f', 'body=x']],
    [['api', 'repos/a/b/issues/1/comments', '--input', '-'], 'not json'],
    [['api', 'graphql', '-f', 'query=mutation($b:String!){updateIssue(input:{id:"I",body:$b}){issue{id}}}', '-f', 'b=x']],
    [['--version']],
  ]) assert.deepEqual(attributeGhCall(argv, stdin), { argv, stdin }, argv.join(' '));
});

test('GraphQL comment mutations get the marker: variables, literals, stdin and JSON', () => {
  const reply = 'mutation($t:ID!,$b:String!){addPullRequestReviewThreadReply(input:{pullRequestReviewThreadId:$t,body:$b}){comment{id}}}';
  assert.deepEqual(attributeGhCall(['api', 'graphql', '-f', 'b=x', '-f', 't=T', '-f', `query=${reply}`]).argv,
    ['api', 'graphql', '-f', `b=${marked('x')}`, '-f', 't=T', '-f', `query=${reply}`]);
  assert.equal(attributeGhCall(['api', 'graphql', '-F', 'b=@-', '-f', `query=${reply}`], 'x').stdin, marked('x'));
  assert.deepEqual(attributeGhCall(['api', 'graphql', '-F', 'query=@-', '-f', 'b=x'], reply), { argv: ['api', 'graphql', '-F', 'query=@-', '-f', `b=${marked('x')}`], stdin: reply });
  assert.deepEqual(JSON.parse(attributeGhCall(['api', 'graphql', '--input', '-'], JSON.stringify({ query: reply, variables: { t: 'T', b: 'x' } })).stdin).variables, { t: 'T', b: marked('x') });

  const input = 'mutation($input:AddPullRequestReviewInput!){addPullRequestReview(input:$input){clientMutationId}}';
  assert.deepEqual(JSON.parse(attributeGhCall(['api', 'graphql', '--input', '-'], JSON.stringify({ query: input, variables: { input: { body: 'x', threads: [{ path: 'a', body: 'y' }] } } })).stdin).variables,
    { input: { body: marked('x'), threads: [{ path: 'a', body: marked('y') }] } });
  assert.equal(attributeGhCall(['api', 'graphql', '-f', `query=${input}`, '-f', 'input[body]=x']).argv.at(-1), `input[body]=${marked('x')}`);

  const doc = (lit) => `mutation{addComment(input:{subjectId:"I", body: ${lit}}){clientMutationId}}`;
  assert.equal(attributeGraphqlDocument(doc('"say \\"body: hi\\" (ok)"')).doc, doc(`"${M}\\n\\nsay \\"body: hi\\" (ok)"`));
  assert.equal(attributeGraphqlDocument(doc('"""\n    a\n      b\n    """')).doc, doc(JSON.stringify(`${M}\n\na\n  b`)));
  // Block-string whitespace is the value's: first-line indent survives (no re-dedent), escaped quotes decode.
  assert.equal(attributeGraphqlDocument(doc('"""    const x = 1;"""')).doc, doc(JSON.stringify(`${M}\n\n    const x = 1;`)));
  assert.equal(attributeGraphqlDocument(doc('"""  a\n\t  b\\""" c"""')).doc, doc(JSON.stringify(`${M}\n\n  a\nb""" c`)));
  assert.equal(blockStringValue('\n    x\n      y\n  \n'), 'x\n  y');
  for (const lit of [`"x\\n${M}"`, `"""x\n${M}\n"""`, '""']) assert.equal(attributeGraphqlDocument(doc(lit)).doc, doc(lit));
  // Only the comment mutation of a mixed document is touched.
  const mixed = `mutation{a:updateIssue(input:{id:"I",body:"keep"}){clientMutationId} addComment(input:{subjectId:"I",body:"x"}){clientMutationId}}`;
  assert.equal(attributeGraphqlDocument(mixed).doc, mixed.replace('"x"', `"${M}\\n\\nx"`));
});

const REVIEWERS = /must not change a pull request's reviewers, because .*nano-workforce app requests reviews itself/;
const READY = /must not change a pull request's draft state, because .*nano-workforce app marks the pull request ready itself/;
const DENY = [
  [['pr', 'ready'], READY], [['pr', 'ready', '1', '--undo'], READY], [['pr', '-R', 'acme/app', 'ready', '1'], READY],
  [['pr', 'edit', '1', '--add-reviewer', '@copilot'], REVIEWERS], [['pr', 'edit', '1', '--add-reviewer=x'], REVIEWERS],
  [['pr', 'edit', '--remove-reviewer', 'x', '1'], REVIEWERS],
  [['pr', 'create', '-t', 't', '-b', 'b', '-r', 'x'], REVIEWERS], [['pr', 'new', '-t', 't', '-b', 'b', '--reviewer=x'], REVIEWERS],
  [['api', 'repos/acme/app/pulls/1/requested_reviewers', '-f', 'reviewers[]=x'], REVIEWERS],
  [['api', '-X', 'DELETE', '/repos/{owner}/{repo}/pulls/1/requested%5Freviewers/', '--input', '-'], REVIEWERS],
  [['api', '--method=post', 'https://api.github.com/repos/acme/app/pulls/1/requested_reviewers?x=1'], REVIEWERS],
  [['api', 'graphql', '-f', 'query=mutation{requestReviews(input:{pullRequestId:"P",userIds:[]}){clientMutationId}}'], REVIEWERS],
  [['api', 'graphql', '-f', 'query=mutation{markPullRequestReadyForReview(input:{pullRequestId:"P"}){clientMutationId}}'], READY],
  [['api', 'graphql', '--input', '-'], READY, '{"query":"mutation{convertPullRequestToDraft(input:{pullRequestId:\\"P\\"}){clientMutationId}}"}'],
];
for (const [argv, re, stdin] of DENY) {
  test(`deny: gh ${argv.join(' ')}`, () => {
    const d = pol(argv, stdin);
    assert.equal(d.allow, false);
    assert.match(d.reason, re);
    assert.match(d.reason, /workforce rule/);
  });
}

test('reads and neighbouring PR commands still pass', () => {
  for (const argv of [
    ['pr', 'ready', '--help'], ['pr', 'edit', '1', '--add-label', 'x'], ['pr', 'edit', '1', '-b', '--add-reviewer'], ['pr', 'create', '--draft', '-t', 't', '-b', 'b'],
    ['pr', 'view', '1', '--json', 'reviewRequests'], ['api', 'repos/acme/app/pulls/1/requested_reviewers'],
    ['api', '-X', 'GET', 'repos/acme/app/pulls/1/requested_reviewers', '-f', 'per_page=1'],
    ['api', 'graphql', '-f', 'query=mutation{addComment(input:{subjectId:"I",body:"requestReviews"}){clientMutationId}}'],
  ]) { const d = pol(argv); assert.equal(d.allow, true, `${argv.join(' ')}: ${d.reason}`); }
});

test('issue reopen -c takes a value, so its text is not a positional', () => {
  assert.equal(pol(['issue', 'reopen', '1', '-c', 'https://example.com/a/b']).allow, true);
});

test('e2e: the real gh receives the marked comment; a denied call never runs it', { skip: process.platform === 'win32' }, async () => {
  const root = realpathSync(mkdtempSync(join(tmpdir(), 'gha-')));
  const sockDir = mkdtempSync(join(root.length > 60 ? '/tmp' : root, 'ga-'));
  let broker;
  try {
    const fake = join(root, 'fake-gh');
    writeFileSync(fake, '#!/bin/sh\nfor a in "$@"; do printf "[%s]" "$a"; done\nprintf "STDIN:"\ncat\n');
    chmodSync(fake, 0o755);
    const ws = join(root, 'ws');
    execFileSync('git', ['init', '-q', '-b', 'feat/x', ws]);
    execFileSync('git', ['-C', ws, 'remote', 'add', 'origin', 'https://github.com/acme/app.git']);
    writeFileSync(join(ws, 'body.md'), 'from file 🚀');
    const socketPath = join(sockDir, 's.sock');
    broker = await startGhBroker({ socketPath, scope, roots: [ws], defaultCwd: ws, ghBin: fake, env: { ...process.env }, logger: { info() {}, warn() {} } });
    const env = { ...process.env, ...installGhShim(join(root, 'bin'), { socketPath, basePath: process.env.PATH }) };
    const run = (args, input = '') => new Promise((res) => {
      const c = spawn('gh', args, { cwd: ws, env });
      let stdout = ''; let stderr = '';
      c.stdout.setEncoding('utf8').on('data', (d) => { stdout += d; }); c.stderr.on('data', (d) => { stderr += d; });
      c.on('close', (status) => res({ status, stdout, stderr }));
      c.stdin.end(input);
    });
    const file = await run(['pr', 'comment', '1', '--body-file', 'body.md']);
    assert.equal(file.status, 0, file.stderr);
    assert.ok(file.stdout.endsWith(`STDIN:${marked('from file 🚀')}`), file.stdout);
    const reply = await run(['api', 'repos/acme/app/pulls/1/comments/9/replies', '-F', 'body=@body.md']);
    assert.ok(reply.stdout.includes(`[body=${marked('from file 🚀')}]`), reply.stdout);
    const ready = await run(['pr', 'ready', '1']);
    assert.equal(ready.status, 1); assert.equal(ready.stdout, ''); assert.match(ready.stderr, READY);
  } finally {
    await broker?.close();
    rmSync(sockDir, { recursive: true, force: true }); rmSync(root, { recursive: true, force: true });
  }
});

test('the shim leaves comment bodies to the broker', () => {
  assert.deepEqual(shimPrepare(['pr', 'comment', '1', '-R', 'a/b', '-b', 'x'], { env: {} }).argv, ['pr', 'comment', '1', '-R', 'a/b', '-b', 'x']);
});

test('{branch} is expanded before the workforce rules match the endpoint', () => {
  const at = (branch, argv, stdin) => evaluateGhPolicy(argv, scope, { cwdRepos: ['acme/app'], cwdBranch: branch, env: {}, stdin });
  const rev = at('requested_reviewers', ['api', 'repos/acme/app/pulls/1/{branch}', '-X', 'POST', '-f', 'reviewers[]=alice']);
  assert.equal(rev.allow, false); assert.match(rev.reason, REVIEWERS);
  const ready = at('graphql', ['api', '{branch}', '-f', 'query=mutation{markPullRequestReadyForReview(input:{pullRequestId:"P"}){clientMutationId}}']);
  assert.equal(ready.allow, false); assert.match(ready.reason, READY);
  const secret = at('graphql', ['api', '{branch}', '-f', 'query=mutation{addDeployKey(input:{}){clientMutationId}}']);
  assert.equal(secret.allow, false);
});

test('marker recognition matches the canonical, Markdown-aware reader', () => {
  for (const b of ['x\n<!--nano-agent-->', '```\n<!-- nano-agent -->\n```', '~~~md\n<!-- nano-agent -->\n~~~', `x\n\n    ${M}`, `x\n\t${M}`]) {
    assert.equal(withAgentMarker(b), marked(b), JSON.stringify(b));
  }
  assert.equal(withAgentMarker(`\`\`\`\ncode\n\`\`\`\n${M}`), `\`\`\`\ncode\n\`\`\`\n${M}`);
});

test('GraphQL variable defaults feeding a comment are marked', () => {
  assert.equal(attributeGraphqlDocument('mutation($b: String! = "hello", $id: ID!){addComment(input:{subjectId:$id,body:$b}){clientMutationId}}').doc,
    'mutation($b: String! = "<!-- nano-agent -->\\n\\nhello", $id: ID!){addComment(input:{subjectId:$id,body:$b}){clientMutationId}}');
  assert.equal(attributeGraphqlDocument('mutation($in: AddCommentInput = {subjectId:"x", body:"hi"}){addComment(input:$in){clientMutationId}}').doc,
    'mutation($in: AddCommentInput = {subjectId:"x", body:"<!-- nano-agent -->\\n\\nhi"}){addComment(input:$in){clientMutationId}}');
  // An unrelated variable's default is left alone.
  const other = 'mutation($t: String = "keep", $b: String!){addComment(input:{subjectId:$t,body:$b}){clientMutationId}}';
  assert.equal(attributeGraphqlDocument(other).doc, other);
  // Through --input -: the document default is marked as well as an explicit override.
  const r = attributeGhCall(['api', 'graphql', '--input', '-'], JSON.stringify({ query: 'mutation($b:String!="d",$i:ID!){addComment(input:{subjectId:$i,body:$b}){clientMutationId}}', variables: { i: 'I' } }));
  assert.match(JSON.parse(r.stdin).query, /"<!-- nano-agent -->\\n\\nd"/);
});

test('markers inside HTML quoting blocks or inline code (also multiline) do not count', () => {
  for (const b of [`<pre>\n${M}\n</pre>`, `<blockquote>\n${M}\n</blockquote>`, `<code>\n${M}\n</code>`, `x \`a\n${M}\nb\` y`, `x \`\`a\n${M}\nb\`\``]) {
    assert.equal(withAgentMarker(b), marked(b), JSON.stringify(b));
  }
  assert.equal(withAgentMarker(`<pre>a</pre>\n${M}`), `<pre>a</pre>\n${M}`);
});

test('the marker is placed before an unclosed fence or HTML block, in all three writers', () => {
  for (const b of ['Example:\n~~~text\noutput', 'Example:\n```\nout', '<pre>\nopen']) {
    const out = withAgentMarker(b);
    assert.ok(out.startsWith(`${M}\n\n`)); assert.ok(withAgentMarker(out) === out);
  }
  const plain = attributeGraphqlDocument('mutation{addComment(input:{subjectId:"I",body:"x\\n~~~\\nout"}){clientMutationId}}').doc;
  assert.match(plain, /body:"<!-- nano-agent -->\\n\\nx\\n~~~\\nout"/);
  const block = attributeGraphqlDocument('mutation{addComment(input:{subjectId:"I",body:"""\n    x\n    ~~~\n    out\n    """}){clientMutationId}}').doc;
  assert.ok(block.includes(`body:${JSON.stringify(`${M}\n\nx\n~~~\nout`)}`));
});

test('graphql variables are scoped to the selected operation (issue #777)', () => {
  const doc = 'mutation Edit($b:String!="keep"){updateIssue(input:{id:"I",body:$b}){issue{id}}} mutation Reply($b:String!="d"){addComment(input:{subjectId:"I",body:$b}){clientMutationId}}';
  const edit = JSON.parse(attributeGhCall(['api', 'graphql', '--input', '-'], JSON.stringify({ query: doc, operationName: 'Edit', variables: { b: 'keep' } })).stdin);
  assert.equal(edit.variables.b, 'keep');
  assert.ok(edit.query.includes('Edit($b:String!="keep")'));
  const reply = JSON.parse(attributeGhCall(['api', 'graphql', '--input', '-'], JSON.stringify({ query: doc, operationName: 'Reply', variables: { b: 'x' } })).stdin);
  assert.equal(reply.variables.b, marked('x'));
  assert.deepEqual(attributeGhCall(['api', 'graphql', '-f', `query=${doc}`, '-f', 'operationName=Edit', '-f', 'b=keep']).argv.at(-1), 'b=keep');
  assert.deepEqual(attributeGhCall(['api', 'graphql', '-f', `query=${doc}`, '-f', 'operationName=Reply', '-f', 'b=x']).argv.at(-1), `b=${marked('x')}`);
});
