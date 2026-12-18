import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import {renderTable, validate} from './validate-api-matrix.mjs';

const matrix = [
    {name: 'Produce', key: 0, minVersion: 3, maxVersion: 12, coverage: 'Produce coverage'},
    {name: 'Fetch', key: 1, minVersion: 6, maxVersion: 6, coverage: 'Fetch coverage'}
];

function fixture() {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), 'cascade-api-matrix-'));
    fs.mkdirSync(path.join(root, 'compatibility'), {recursive: true});
    fs.mkdirSync(path.join(root, 'src', 'main', 'scala', 'cascade', 'protocol'), {recursive: true});
    fs.writeFileSync(path.join(root, 'compatibility', 'api-matrix.json'), JSON.stringify(matrix));
    fs.writeFileSync(path.join(root, 'README.md'), `before\n${renderTable(matrix)}\nafter\n`);
    fs.writeFileSync(path.join(root, 'src', 'main', 'scala', 'cascade', 'protocol', 'Protocol.scala'), `
object ApiKey:
  val Produce: Short = 0
  val Fetch: Short = 1
object Compatibility:
  val supported = Vector(
    ApiVersion(ApiKey.Produce, 3, 12),
    ApiVersion(ApiKey.Fetch, 6, 6)
  )
`);
    return root;
}

test('accepts one canonical matrix shared by code and README', () => {
    const root = fixture();
    try {
        assert.deepEqual(validate(root), {status: 'passed', APIs: 2});
    } finally {
        fs.rmSync(root, {recursive: true, force: true});
    }
});

test('rejects a stale README version range', () => {
    const root = fixture();
    try {
        const readme = path.join(root, 'README.md');
        fs.writeFileSync(readme, fs.readFileSync(readme, 'utf8').replace('| Produce | 0 | 3-12 |', '| Produce | 0 | 3 |'));
        assert.throws(() => validate(root), /README API matrix is stale/);
    } finally {
        fs.rmSync(root, {recursive: true, force: true});
    }
});

test('rejects code support that differs from the reviewed matrix', () => {
    const root = fixture();
    try {
        const protocol = path.join(root, 'src', 'main', 'scala', 'cascade', 'protocol', 'Protocol.scala');
        fs.writeFileSync(protocol, fs.readFileSync(protocol, 'utf8').replace('ApiVersion(ApiKey.Fetch, 6, 6)', 'ApiVersion(ApiKey.Fetch, 6, 7)'));
        assert.throws(() => validate(root), /Protocol\.scala and compatibility\/api-matrix\.json differ/);
    } finally {
        fs.rmSync(root, {recursive: true, force: true});
    }
});
