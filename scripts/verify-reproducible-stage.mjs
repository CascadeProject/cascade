#!/usr/bin/env node

import crypto from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import {fileURLToPath} from 'node:url';

function filesBelow(root, current = root) {
    const result = [];
    for (const entry of fs.readdirSync(current, {withFileTypes: true}).sort((a, b) => a.name.localeCompare(b.name))) {
        const absolute = path.join(current, entry.name);
        if (entry.isDirectory()) result.push(...filesBelow(root, absolute));
        else if (entry.isFile()) result.push(path.relative(root, absolute).split(path.sep).join('/'));
        else throw new Error(`unsupported staged entry: ${absolute}`);
    }
    return result;
}

function digest(file) {
    return crypto.createHash('sha256').update(fs.readFileSync(file)).digest('hex');
}

export function inventory(root) {
    const absolute = path.resolve(root);
    if (!fs.statSync(absolute).isDirectory()) throw new Error(`stage is not a directory: ${absolute}`);
    return filesBelow(absolute).map(relative => {
        const file = path.join(absolute, ...relative.split('/'));
        return {path: relative, bytes: fs.statSync(file).size, sha256: digest(file)};
    });
}

export function compareStages(firstRoot, secondRoot) {
    const first = inventory(firstRoot);
    const second = inventory(secondRoot);
    const left = new Map(first.map(entry => [entry.path, entry]));
    const right = new Map(second.map(entry => [entry.path, entry]));
    const names = [...new Set([...left.keys(), ...right.keys()])].sort();
    const differences = [];
    for (const name of names) {
        const a = left.get(name);
        const b = right.get(name);
        if (!a) differences.push(`${name} is missing from the first stage`);
        else if (!b) differences.push(`${name} is missing from the second stage`);
        else if (a.bytes !== b.bytes || a.sha256 !== b.sha256) differences.push(`${name} differs`);
    }
    if (differences.length > 0) throw new Error(`Runtime stage is not reproducible:\n- ${differences.join('\n- ')}`);
    const aggregate = crypto.createHash('sha256').update(JSON.stringify(first)).digest('hex');
    return {status: 'passed', files: first.length, sha256: aggregate};
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
    if (process.argv.length !== 4) throw new Error('usage: node scripts/verify-reproducible-stage.mjs <first-stage> <second-stage>');
    process.stdout.write(`${JSON.stringify(compareStages(process.argv[2], process.argv[3]))}\n`);
}
