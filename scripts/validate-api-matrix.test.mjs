import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import {renderTable, validate, writeReadme} from './validate-api-matrix.mjs';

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

test('accepts IntelliJ alignment and blank lines outside the table, but rejects drift inside it', t => {
    const root = fixture();
    t.after(() => fs.rmSync(root, {recursive: true, force: true}));
    const readme = path.join(root, 'README.md');
    const aligned = fs.readFileSync(readme, 'utf8')
        .replace('START -->\n', 'START -->\n\n')
        .replace('\n<!-- API_MATRIX_END', '\n\n<!-- API_MATRIX_END')
        .replace('| --- | ---: | ---: | --- |', '|---------|----:|---------:|------------------|')
        .replace('| Fetch | 1 | 6 |', '| Fetch   |   1 |        6 |');
    fs.writeFileSync(readme, aligned);
    assert.equal(validate(root).APIs, 2);
    for (const changed of [
        aligned.replace('Fetch coverage', 'changed coverage'),
        aligned.replace('----:', '----'),
        aligned.replace('| Fetch', '\n| Fetch'),
        aligned.replace('| Fetch', '| Extra | Fetch')
    ]) {
        fs.writeFileSync(readme, changed);
        assert.throws(() => validate(root), /README API matrix is stale/);
    }
});

test('rejects hidden or malformed Markdown around the reviewed rows', t => {
    const root = fixture();
    t.after(() => fs.rmSync(root, {recursive: true, force: true}));
    const readme = path.join(root, 'README.md');
    const text = fs.readFileSync(readme, 'utf8');
    for (const changed of [
        text.replace('START -->', 'START -->extra'),
        text.replace('<!-- API_MATRIX_END', '| unexpected |<!-- API_MATRIX_END'),
        text.replace(/^\|/gm, '    |'),
        text + '<!-- API_MATRIX_START -->\n'
    ]) {
        fs.writeFileSync(readme, changed);
        assert.throws(() => validate(root), /README API matrix/);
    }
});

test('rewrites only the marked table and never consumes text next to a marker', t => {
    const root = fixture();
    t.after(() => fs.rmSync(root, {recursive: true, force: true}));
    const readme = path.join(root, 'README.md');
    const original = fs.readFileSync(readme, 'utf8');
    fs.writeFileSync(readme, original.replace('Fetch coverage', 'stale'));
    writeReadme(root);
    assert.equal(fs.readFileSync(readme, 'utf8'), original);
    const ambiguous = original.replace('START -->', 'START -->important');
    fs.writeFileSync(readme, ambiguous);
    assert.throws(() => writeReadme(root), /README API matrix/);
    assert.equal(fs.readFileSync(readme, 'utf8'), ambiguous);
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
