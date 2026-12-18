import assert from 'node:assert/strict';
import test from 'node:test';
import {parseVersions} from './validate-client-matrices.mjs';

test('accepts a strictly ascending stable version matrix', () => {
    assert.deepEqual(parseVersions('2.14.0\n2.15.1\n2.16.0\n'), ['2.14.0', '2.15.1', '2.16.0']);
    assert.deepEqual(parseVersions('v1.21.7\nv1.22.3\n', 'v'), ['v1.21.7', 'v1.22.3']);
});

test('rejects prereleases, duplicates, and descending rows', () => {
    assert.throws(() => parseVersions('2.15.0\n2.16.0-rc1\n'), /Invalid stable/);
    assert.throws(() => parseVersions('2.15.0\n2.15.0\n'), /unique/);
    assert.throws(() => parseVersions('2.16.0\n2.15.1\n'), /ascending/);
});
