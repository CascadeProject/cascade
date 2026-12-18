import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import {validateReleaseMetadata} from './validate-release-metadata.mjs';

function write(root, relative, content) {
    const target = path.join(root, ...relative.split('/'));
    fs.mkdirSync(path.dirname(target), {recursive: true});
    fs.writeFileSync(target, content);
}

function fixture(version = '2.3.4') {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), 'cascade-release-metadata-'));
    write(root, 'VERSION', `${version}\n`);
    write(root, 'deploy/VERSION', `${version}\n`);
    write(root, 'build.sbt', 'IO.read(file("VERSION")).trim\n');
    write(root, 'Dockerfile', `ARG VERSION=${version}\n`);
    write(root, 'compose.yaml', `VERSION: \${CASCADE_VERSION:-${version}}\n`);
    write(root, 'compose.cluster.yaml', `VERSION: \${CASCADE_VERSION:-${version}}\n`);
    write(root, 'deploy/kubernetes/statefulsets.yaml', `image: miladsade96/cascade:${version}\n`.repeat(3));
    write(root, 'compatibility/node/package.json', JSON.stringify({version}));
    write(root, 'compatibility/node/package-lock.json', JSON.stringify({version, packages: {'': {version}}}));
    write(root, 'README.md', `The current release is \`${version}\`\n`);
    for (const file of ['compatibility/README.md', 'docs/containers.md', 'docs/dockerhub.md', 'docs/container-security.md']) {
        write(root, file, `miladsade96/cascade:${version}\n`);
    }
    write(root, `docs/releases/${version}.md`, `# ${version}\n`);
    return root;
}

test('accepts aligned source, deployment, documentation, and release tag metadata', () => {
    const root = fixture();
    try {
        assert.equal(validateReleaseMetadata(root, 'refs/tags/v2.3.4').status, 'passed');
    } finally {
        fs.rmSync(root, {recursive: true, force: true});
    }
});

test('rejects deployment version drift', () => {
    const root = fixture();
    try {
        write(root, 'deploy/VERSION', '2.3.3\n');
        assert.throws(() => validateReleaseMetadata(root), /deploy\/VERSION 2\.3\.3 differs/);
    } finally {
        fs.rmSync(root, {recursive: true, force: true});
    }
});

test('rejects a release tag that differs from VERSION', () => {
    const root = fixture();
    try {
        assert.throws(() => validateReleaseMetadata(root, 'refs/tags/v2.3.3'), /does not match VERSION/);
    } finally {
        fs.rmSync(root, {recursive: true, force: true});
    }
});
