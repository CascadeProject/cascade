#!/usr/bin/env node

import fs from 'node:fs';
import path from 'node:path';
import {fileURLToPath} from 'node:url';

const defaultRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');
const semver = /^[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?$/;

function read(root, relative) {
    return fs.readFileSync(path.join(root, ...relative.split('/')), 'utf8').replaceAll('\r\n', '\n');
}

function requireContains(errors, source, file, expected) {
    if (!source.includes(expected)) errors.push(`${file} is missing: ${expected}`);
}

function count(source, value) {
    return source.split(value).length - 1;
}

export function validateReleaseMetadata(root = defaultRoot, gitRef = '') {
    const errors = [];
    const version = read(root, 'VERSION').trim();
    const deploymentVersion = read(root, 'deploy/VERSION').trim();
    if (!semver.test(version)) errors.push(`VERSION is not semantic: ${version}`);
    if (deploymentVersion !== version) errors.push(`deploy/VERSION ${deploymentVersion} differs from VERSION ${version}`);

    const build = read(root, 'build.sbt');
    const dockerfile = read(root, 'Dockerfile');
    const compose = read(root, 'compose.yaml');
    const clusterCompose = read(root, 'compose.cluster.yaml');
    const kubernetes = read(root, 'deploy/kubernetes/statefulsets.yaml');
    const nodeManifest = JSON.parse(read(root, 'compatibility/node/package.json'));
    const nodeLock = JSON.parse(read(root, 'compatibility/node/package-lock.json'));
    const readme = read(root, 'README.md');
    const compatibility = read(root, 'compatibility/README.md');
    const containers = read(root, 'docs/containers.md');
    const dockerHub = read(root, 'docs/dockerhub.md');
    const containerSecurity = read(root, 'docs/container-security.md');

    requireContains(errors, build, 'build.sbt', 'IO.read(file("VERSION")).trim');
    requireContains(errors, dockerfile, 'Dockerfile', `ARG VERSION=${version}`);
    requireContains(errors, compose, 'compose.yaml', `VERSION: \${CASCADE_VERSION:-${version}}`);
    requireContains(errors, clusterCompose, 'compose.cluster.yaml', `VERSION: \${CASCADE_VERSION:-${version}}`);
    if (count(kubernetes, `image: miladsade96/cascade:${version}`) !== 3) {
        errors.push(`deploy/kubernetes/statefulsets.yaml must reference miladsade96/cascade:${version} exactly three times`);
    }
    if (nodeManifest.version !== version) errors.push(`compatibility/node/package.json version is ${nodeManifest.version}`);
    if (nodeLock.version !== version || nodeLock.packages?.['']?.version !== version) {
        errors.push('compatibility/node/package-lock.json root versions differ from VERSION');
    }
    requireContains(errors, readme, 'README.md', `The current release is \`${version}\``);
    requireContains(errors, compatibility, 'compatibility/README.md', `miladsade96/cascade:${version}`);
    requireContains(errors, containers, 'docs/containers.md', `miladsade96/cascade:${version}`);
    requireContains(errors, dockerHub, 'docs/dockerhub.md', `miladsade96/cascade:${version}`);
    requireContains(errors, containerSecurity, 'docs/container-security.md', `miladsade96/cascade:${version}`);
    if (!fs.existsSync(path.join(root, 'docs', 'releases', `${version}.md`))) {
        errors.push(`docs/releases/${version}.md does not exist`);
    }

    if (gitRef.startsWith('refs/tags/v') && gitRef.slice('refs/tags/v'.length) !== version) {
        errors.push(`Git ref ${gitRef} does not match VERSION ${version}`);
    }
    if (gitRef.startsWith('refs/tags/') && !gitRef.startsWith('refs/tags/v')) {
        errors.push(`Release tag must start with v: ${gitRef}`);
    }

    if (errors.length > 0) throw new Error(`Release metadata validation failed:\n- ${errors.join('\n- ')}`);
    return {status: 'passed', version, gitRef: gitRef || null};
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
    const rootIndex = process.argv.indexOf('--root');
    const refIndex = process.argv.indexOf('--git-ref');
    const root = rootIndex >= 0 ? path.resolve(process.argv[rootIndex + 1]) : defaultRoot;
    const gitRef = refIndex >= 0 ? process.argv[refIndex + 1] : '';
    process.stdout.write(`${JSON.stringify(validateReleaseMetadata(root, gitRef))}\n`);
}
