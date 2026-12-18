#!/usr/bin/env node

import fs from 'node:fs';
import path from 'node:path';
import {fileURLToPath} from 'node:url';

const defaultRoot = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..');

export function loadMatrix(root) {
    const matrixPath = path.join(root, 'compatibility', 'api-matrix.json');
    const matrix = JSON.parse(fs.readFileSync(matrixPath, 'utf8'));
    if (!Array.isArray(matrix) || matrix.length === 0) throw new Error('API matrix must be a non-empty array');
    const names = new Set();
    const keys = new Set();
    for (const entry of matrix) {
        if (!entry || typeof entry.name !== 'string' || !/^[A-Za-z][A-Za-z0-9]+$/.test(entry.name)) {
            throw new Error('Every API matrix entry needs a valid name');
        }
        for (const field of ['key', 'minVersion', 'maxVersion']) {
            if (!Number.isInteger(entry[field]) || entry[field] < 0) throw new Error(`${entry.name}.${field} must be a non-negative integer`);
        }
        if (entry.minVersion > entry.maxVersion) throw new Error(`${entry.name} has an inverted version range`);
        if (typeof entry.coverage !== 'string' || entry.coverage.trim() === '' || entry.coverage.includes('|')) {
            throw new Error(`${entry.name}.coverage must be non-empty and cannot contain a table delimiter`);
        }
        if (names.has(entry.name)) throw new Error(`Duplicate API name: ${entry.name}`);
        if (keys.has(entry.key)) throw new Error(`Duplicate API key: ${entry.key}`);
        names.add(entry.name);
        keys.add(entry.key);
    }
    return matrix;
}

export function parseProtocol(source) {
    const keyPattern = /^\s*val\s+([A-Za-z][A-Za-z0-9]+):\s*Short\s*=\s*(-?\d+)\s*$/gm;
    const supportedPattern = /ApiVersion\(ApiKey\.([A-Za-z][A-Za-z0-9]+),\s*(\d+),\s*(\d+)\)/g;
    const keys = new Map();
    for (const match of source.matchAll(keyPattern)) keys.set(match[1], Number(match[2]));
    const supported = [];
    for (const match of source.matchAll(supportedPattern)) {
        if (!keys.has(match[1])) throw new Error(`Protocol supports unknown API key ${match[1]}`);
        supported.push({
            name: match[1],
            key: keys.get(match[1]),
            minVersion: Number(match[2]),
            maxVersion: Number(match[3])
        });
    }
    if (supported.length === 0) throw new Error('No supported APIs were parsed from Protocol.scala');
    return supported;
}

export function renderTable(matrix) {
    const rows = matrix.map((entry) => {
        const versions = entry.minVersion === entry.maxVersion ? `${entry.minVersion}` : `${entry.minVersion}-${entry.maxVersion}`;
        return `| ${entry.name} | ${entry.key} | ${versions} | ${entry.coverage} |`;
    });
    return [
        '<!-- API_MATRIX_START -->',
        '| API | Key | Versions | Coverage |',
        '| --- | ---: | ---: | --- |',
        ...rows,
        '<!-- API_MATRIX_END -->'
    ].join('\n');
}

function comparable(entries) {
    return entries
        .map(({name, key, minVersion, maxVersion}) => ({name, key, minVersion, maxVersion}))
        .sort((left, right) => left.key - right.key);
}

export function validate(root = defaultRoot) {
    const matrix = loadMatrix(root);
    const protocol = parseProtocol(fs.readFileSync(path.join(root, 'src', 'main', 'scala', 'cascade', 'protocol', 'Protocol.scala'), 'utf8'));
    const expected = comparable(matrix);
    const actual = comparable(protocol);
    if (JSON.stringify(actual) !== JSON.stringify(expected)) {
        throw new Error(`Protocol.scala and compatibility/api-matrix.json differ\nexpected=${JSON.stringify(expected)}\nactual=${JSON.stringify(actual)}`);
    }

    const readmePath = path.join(root, 'README.md');
    const readme = fs.readFileSync(readmePath, 'utf8').replaceAll('\r\n', '\n');
    const rendered = renderTable(matrix);
    const start = readme.indexOf('<!-- API_MATRIX_START -->');
    const endMarker = '<!-- API_MATRIX_END -->';
    const end = readme.indexOf(endMarker, start);
    if (start < 0 || end < 0) throw new Error('README API matrix markers are missing');
    const documented = readme.slice(start, end + endMarker.length);
    if (documented !== rendered) throw new Error('README API matrix is stale; run node scripts/validate-api-matrix.mjs --write');
    return {status: 'passed', APIs: matrix.length};
}

export function writeReadme(root = defaultRoot) {
    const matrix = loadMatrix(root);
    const readmePath = path.join(root, 'README.md');
    const readme = fs.readFileSync(readmePath, 'utf8').replaceAll('\r\n', '\n');
    const startMarker = '<!-- API_MATRIX_START -->';
    const endMarker = '<!-- API_MATRIX_END -->';
    const start = readme.indexOf(startMarker);
    const end = readme.indexOf(endMarker, start);
    if (start < 0 || end < 0) throw new Error('README API matrix markers are missing');
    const next = readme.slice(0, start) + renderTable(matrix) + readme.slice(end + endMarker.length);
    fs.writeFileSync(readmePath, next);
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
    const rootFlag = process.argv.indexOf('--root');
    const root = rootFlag >= 0 ? path.resolve(process.argv[rootFlag + 1]) : defaultRoot;
    if (process.argv.includes('--write')) writeReadme(root);
    const result = validate(root);
    process.stdout.write(`${JSON.stringify(result)}\n`);
}
