import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import test from 'node:test';
import {compareStages} from './verify-reproducible-stage.mjs';

function stages() {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), 'cascade-reproducible-stage-'));
    const first = path.join(root, 'first');
    const second = path.join(root, 'second');
    fs.mkdirSync(path.join(first, 'lib'), {recursive: true});
    fs.mkdirSync(path.join(second, 'lib'), {recursive: true});
    return {root, first, second};
}

test('accepts byte-identical runtime trees regardless of timestamps', () => {
    const fixture = stages();
    try {
        fs.writeFileSync(path.join(fixture.first, 'lib', 'cascade.jar'), 'deterministic');
        fs.writeFileSync(path.join(fixture.second, 'lib', 'cascade.jar'), 'deterministic');
        fs.utimesSync(path.join(fixture.second, 'lib', 'cascade.jar'), new Date(0), new Date(0));
        assert.deepEqual(compareStages(fixture.first, fixture.second).files, 1);
    } finally {
        fs.rmSync(fixture.root, {recursive: true, force: true});
    }
});

test('fails closed on missing or byte-different files', () => {
    const fixture = stages();
    try {
        fs.writeFileSync(path.join(fixture.first, 'lib', 'cascade.jar'), 'first');
        fs.writeFileSync(path.join(fixture.second, 'lib', 'cascade.jar'), 'second');
        fs.writeFileSync(path.join(fixture.second, 'lib', 'extra.jar'), 'extra');
        assert.throws(() => compareStages(fixture.first, fixture.second), /cascade\.jar differs[\s\S]*extra\.jar is missing/);
    } finally {
        fs.rmSync(fixture.root, {recursive: true, force: true});
    }
});
