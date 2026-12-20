import {execFileSync} from 'node:child_process';
import {readFileSync} from 'node:fs';
import {resolve} from 'node:path';
import {fileURLToPath} from 'node:url';

const repo = 'CascadeProject/cascade';
const stable = /^v(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)$/;
const digest = /^sha256:[a-f0-9]{64}$/;

function requireThat(condition, message) {
    if (!condition) throw new Error(message);
}

export function releaseNotes(version, source) {
    const tag = 'v' + version;
    requireThat(stable.test(tag), 'Expected a stable version');
    const [heading, ...lines] = source.trim().split(/\r?\n/);
    const notes = lines.join('\n').trim();
    requireThat(heading === '# Cascade ' + version && notes, 'Missing or mismatched release notes');
    const base = 'https://github.com/' + repo + '/blob/' + tag + '/docs/releases/';
    return notes.replace(/\]\((\.\.?\/[^)\s]+)\)/g, (_, href) => '](' + new URL(href, base).href + ')');
}

function newer(tag, latest) {
    const parts = stable.exec(latest);
    requireThat(parts, 'Unexpected Latest tag: ' + latest);
    const candidate = stable.exec(tag);
    for (let i = 1; i <= 3; i++) {
        const delta = BigInt(candidate[i]) - BigInt(parts[i]);
        if (delta !== 0n) return delta > 0n;
    }
    return false;
}

function gh(args, input) {
    return execFileSync('gh', args, {input, encoding: 'utf8', timeout: 60000}).trim();
}

export function publish(env, version, source, run = gh) {
    const tag = 'v' + version;
    const notes = releaseNotes(version, source);
    requireThat(env.GITHUB_REPOSITORY === repo && env.GITHUB_EVENT_NAME === 'push' &&
        env.GITHUB_REF === 'refs/tags/' + tag && /^[0-9a-f]{40}$/.test(env.GITHUB_SHA),
        'Expected a matching Cascade tag push');
    requireThat(digest.test(env.PUBLISHED_DIGEST) && env.PUBLISHED_DIGEST === env.VERIFIED_DIGEST,
        'Registry digest does not match the verified image');
    const api = (path, query) => run(['api', 'repos/' + repo + '/' + path, '--jq', query]);
    const assertTag = () => requireThat(api('commits/refs/tags/' + tag, '.sha') === env.GITHUB_SHA,
        'Remote tag no longer points at the tested commit');
    assertTag();
    const releases = JSON.parse(run(['release', 'list', '--repo', repo, '--limit', '1000',
        '--json', 'tagName,isDraft,isPrerelease,isLatest']));
    const existing = releases.find(r => r.tagName === tag);
    if (existing) {
        requireThat(!existing.isDraft && !existing.isPrerelease, 'Review conflicting draft or prerelease');
        return 'Already published: ' + tag;
    }
    const latest = releases.find(r => r.isLatest);
    requireThat(latest || releases.length === 0, 'Cannot identify Latest');
    const promote = !latest || newer(tag, latest.tagName);
    const body = notes + '\n\n## Published Docker image\n\n' +
        '```bash\ndocker pull miladsade96/cascade@' + env.PUBLISHED_DIGEST + '\n```\n';
    const url = run(['release', 'create', tag, '--repo', repo, '--verify-tag', '--latest=' + promote,
        '--title', 'Cascade ' + version, '--notes-file', '-'], body);
    assertTag();
    const published = JSON.parse(api('releases/tags/' + tag, '{tag_name,draft,prerelease,body}'));
    requireThat(published.tag_name === tag && !published.draft && !published.prerelease &&
        published.body.replaceAll('\r', '').trim() === body.trim(), 'Release readback mismatch');
    if (promote) requireThat(api('releases/latest', '.tag_name') === tag, 'Latest readback mismatch');
    return url;
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
    const version = readFileSync('VERSION', 'utf8').trim();
    requireThat(stable.test('v' + version), 'Expected a stable version');
    const source = readFileSync('docs/releases/' + version + '.md', 'utf8');
    if (process.argv[2] === '--check') releaseNotes(version, source);
    else {
        requireThat(process.argv[2] === '--publish', 'Use --check or --publish');
        console.log(publish(process.env, version, source));
    }
}
