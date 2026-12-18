#!/usr/bin/env node

import fs from 'node:fs';
import path from 'node:path';
import {fileURLToPath} from 'node:url';

const defaultRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');

export function parseVersions(source, prefix = '') {
    const values = source.split(/\r?\n/).map(line => line.replace(/#.*/, '').trim()).filter(Boolean);
    if (values.length < 2) throw new Error('Every client matrix must contain at least two versions');
    const pattern = prefix === 'v' ? /^v\d+\.\d+\.\d+$/ : /^\d+\.\d+\.\d+$/;
    for (const value of values) if (!pattern.test(value)) throw new Error(`Invalid stable client version: ${value}`);
    if (new Set(values).size !== values.length) throw new Error('Client matrix versions must be unique');
    const numeric = (value) => value.replace(/^v/, '').split('.').map(Number);
    const compare = (left, right) => {
        const a = numeric(left);
        const b = numeric(right);
        return a[0] - b[0] || a[1] - b[1] || a[2] - b[2];
    };
    for (let index = 1; index < values.length; index += 1) {
        if (compare(values[index - 1], values[index]) >= 0) throw new Error('Client matrix versions must be strictly ascending');
    }
    return values;
}

function read(root, relative) {
    return fs.readFileSync(path.join(root, ...relative.split('/')), 'utf8');
}

function latest(values) {
    return values[values.length - 1];
}

export function validateClientMatrices(root = defaultRoot) {
    const java = parseVersions(read(root, 'compatibility/java/versions.txt'));
    const node = parseVersions(read(root, 'compatibility/node/versions.txt'));
    const python = parseVersions(read(root, 'compatibility/python/versions.txt'));
    const go = parseVersions(read(root, 'compatibility/go/versions.txt'), 'v');
    const dotnet = parseVersions(read(root, 'compatibility/dotnet/versions.txt'));

    const nodeManifest = JSON.parse(read(root, 'compatibility/node/package.json'));
    const pythonRequirement = read(root, 'compatibility/python/requirements.txt').trim();
    const goMod = read(root, 'compatibility/go/go.mod');
    const dotnetProject = read(root, 'compatibility/dotnet/CascadeCompatibility.csproj');
    const matrixRunner = read(root, 'compatibility/matrix.sh');

    if (nodeManifest.dependencies?.kafkajs !== latest(node)) throw new Error('KafkaJS pinned dependency differs from the newest matrix row');
    if (pythonRequirement !== `confluent-kafka==${latest(python)}`) throw new Error('Python pinned dependency differs from the newest matrix row');
    if (!goMod.includes(`github.com/twmb/franz-go ${latest(go)}`)) throw new Error('Go pinned dependency differs from the newest matrix row');
    if (!dotnetProject.includes(`Confluent.Kafka" Version="${latest(dotnet)}"`)) throw new Error('.NET pinned dependency differs from the newest matrix row');
    for (const language of ['node', 'python', 'go', 'dotnet']) {
        if (!matrixRunner.includes(`compatibility/${language}/versions.txt`)) throw new Error(`Matrix runner does not load ${language} versions`);
    }

    return {
        status: 'passed',
        clients: {java, node, python, go, dotnet},
        totalVersions: java.length + node.length + python.length + go.length + dotnet.length
    };
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
    process.stdout.write(`${JSON.stringify(validateClientMatrices())}\n`);
}
