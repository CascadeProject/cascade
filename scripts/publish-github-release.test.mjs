import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {test} from 'node:test';
import {publish, releaseNotes} from './publish-github-release.mjs';

const version = '1.10.0';
const tag = 'v' + version;
const source = '# Cascade 1.10.0\r\n\r\nSee [install](../containers.md#install) and [prior](./1.9.0.md).';
const digest = 'sha256:' + 'b'.repeat(64);
const env = {
    GITHUB_REPOSITORY: 'CascadeProject/cascade', GITHUB_EVENT_NAME: 'push',
    GITHUB_REF: 'refs/tags/' + tag, GITHUB_SHA: 'a'.repeat(40),
    VERIFIED_DIGEST: digest, PUBLISHED_DIGEST: digest
};

function github({releases = [{tagName: 'v1.9.0', isLatest: true}], commit = env.GITHUB_SHA,
                readback = {}, latest = tag} = {}) {
    const creates = [];
    function run(args, body) {
        const [action, path] = args;
        if (action === 'release' && path === 'list') return JSON.stringify(releases);
        if (action === 'release' && path === 'create') {
            creates.push({args, body});
            return 'published';
        }
        assert.equal(action, 'api');
        const prefix = 'repos/CascadeProject/cascade/';
        if (path === prefix + 'commits/refs/tags/' + tag) return commit;
        if (path === prefix + 'releases/latest') return latest;
        assert.equal(path, prefix + 'releases/tags/' + tag);
        return JSON.stringify({tag_name: tag, draft: false, prerelease: false,
            body: creates[0].body.replaceAll('\n', '\r\n'), ...readback});
    }
    return {creates, run};
}

test('published notes use tagged links and preserve external links', () => {
    const base = 'https://github.com/CascadeProject/cascade/blob/v1.10.0/docs/';
    assert.equal(releaseNotes(version, source + ' [site](https://example.org)'),
        'See [install](' + base + 'containers.md#install) and [prior](' + base +
        'releases/1.9.0.md). [site](https://example.org)');
});

test('missing, empty or mismatched notes and unstable versions fail before publication', () => {
    for (const invalid of ['', '# Cascade 1.10.0\n ', '# Cascade 1.9.0\nWrong release']) {
        assert.throws(() => releaseNotes(version, invalid), /release notes/);
    }
    for (const invalid of ['01.10.0', '1.10.0-rc.2', '../1.10.0']) {
        assert.throws(() => releaseNotes(invalid, source), /stable version/);
    }
});

test('only an exact tag push and matching verified registry digest can reach GitHub', () => {
    for (const change of [
        {GITHUB_REPOSITORY: 'fork/cascade'}, {GITHUB_EVENT_NAME: 'workflow_dispatch'},
        {GITHUB_EVENT_NAME: 'pull_request'}, {GITHUB_REF: 'refs/heads/main'},
        {GITHUB_REF: 'refs/tags/v1.9.0'}, {GITHUB_SHA: ''}, {VERIFIED_DIGEST: undefined},
        {PUBLISHED_DIGEST: 'sha256:' + 'c'.repeat(64)}, {PUBLISHED_DIGEST: '', VERIFIED_DIGEST: ''}
    ]) {
        assert.throws(() => publish({...env, ...change}, version, source, () => assert.fail('API call')),
            /matching Cascade tag push|Registry digest/);
    }
});

test('a moved tag blocks publication', () => {
    const {run, creates} = github({commit: 'c'.repeat(40)});
    assert.throws(() => publish(env, version, source, run), /tested commit/);
    assert.equal(creates.length, 0);
});

test('create uses an existing tag, numeric version ordering and the verified digest', () => {
    const {run, creates} = github();
    assert.equal(publish(env, version, source, run), 'published');
    assert.equal(creates.length, 1);
    const [{args, body}] = creates;
    assert.deepEqual(args, ['release', 'create', tag, '--repo', env.GITHUB_REPOSITORY,
        '--verify-tag', '--latest=true', '--title', 'Cascade 1.10.0', '--notes-file', '-']);
    assert.ok(body.startsWith(releaseNotes(version, source)));
    assert.ok(body.includes('docker pull miladsade96/cascade@' + digest));
});

test('backfills never demote a newer Latest', () => {
    const {run, creates} = github({releases: [{tagName: 'v1.10.1', isLatest: true}], latest: 'v1.10.1'});
    publish(env, version, source, run);
    assert.ok(creates[0].args.includes('--latest=false'));
});

test('retry does not replace public release notes or silently promote a draft', () => {
    for (const state of [{}, {isDraft: true}, {isPrerelease: true}]) {
        const {run, creates} = github({releases: [{tagName: tag, ...state}]});
        const retry = () => publish(env, version, source, run);
        if (state.isDraft || state.isPrerelease) assert.throws(retry, /conflicting/);
        else assert.equal(retry(), 'Already published: ' + tag);
        assert.equal(creates.length, 0);
    }
});

test('unreadable release data or failed readback cannot report a successful publication', () => {
    const invoke = run => publish(env, version, source, run);
    assert.throws(() => invoke(() => { throw new Error('offline'); }), /offline/);
    assert.throws(() => invoke(github({releases: [{tagName: 'v1.9.0'}]}).run), /identify Latest/);
    for (const readback of [{draft: true}, {prerelease: true}, {tag_name: 'v1.9.0'}, {body: 'wrong'}]) {
        assert.throws(() => invoke(github({readback}).run), /readback mismatch/);
    }
    assert.throws(() => invoke(github({latest: 'v1.9.0'}).run), /Latest readback mismatch/);
});

test('only the final tag job can write releases and it needs both image gates', () => {
    const workflow = readFileSync(new URL('../.github/workflows/container.yml', import.meta.url), 'utf8');
    const [image, release] = workflow.split(/\r?\n  github-release:/);
    assert.doesNotMatch(image, /contents: write/);
    assert.match(image, /\.head_branch == \$ref and \.head_sha == \$sha/);
    assert.equal(image.match(/\.vulnerabilities == 0/g)?.length, 2);
    assert.match(image, /test "\$actual" = "\$expected"\s+echo "digest=\$actual"/);
    assert.match(release, /github.event_name == 'push'/);
    assert.match(release, /github.ref == format\('refs\/tags\/v\{0\}', needs.verify.outputs.version\)/);
    assert.match(release, /needs: \[verify, publish\]/);
    assert.match(release, /permissions:\s+contents: write/);
    assert.match(release, /needs.verify.outputs.digest/);
    assert.match(release, /needs.publish.outputs.digest/);
    assert.doesNotMatch(release, /secrets\.|always\(\)|continue-on-error/);
});
