import assert from 'node:assert/strict';
import test from 'node:test';
import {evaluatePerformance} from './check-performance-regression.mjs';

const policy = {
    profile: 'test',
    workload: {records: 100, compression: 'lz4'},
    thresholds: {
        minimum_produce_records_per_second: 1000,
        minimum_consume_records_per_second: 900,
        maximum_acknowledgement_ms: 500,
        maximum_peak_heap_mebibytes: 256
    }
};

const passing = {
    status: 'passed',
    workload: {records: 100, compression: 'lz4'},
    produce: {records_per_second: 1200},
    consume: {records: 100, records_per_second: 1000},
    acknowledgement_max_ms: 400,
    peak_heap_mebibytes: 128
};

test('accepts exact data above every performance floor', () => {
    assert.equal(evaluatePerformance(passing, policy).status, 'passed');
});

test('rejects throughput, latency, memory, workload, and exactness regressions', () => {
    const failing = structuredClone(passing);
    failing.workload.compression = 'gzip';
    failing.produce.records_per_second = 999;
    failing.consume.records = 99;
    failing.consume.records_per_second = 899;
    failing.acknowledgement_max_ms = 501;
    failing.peak_heap_mebibytes = 257;
    let failure;
    try {
        evaluatePerformance(failing, policy);
    } catch (error) {
        failure = error;
    }
    assert(failure instanceof Error);
    for (const expected of ['workload.compression', 'consumed record count', 'produce throughput', 'consume throughput', 'acknowledgement max', 'peak heap']) {
        assert.match(failure.message, new RegExp(expected.replace('.', '\\.')));
    }
});

test('fails closed when a threshold is missing or invalid', () => {
    const incomplete = structuredClone(policy);
    delete incomplete.thresholds.maximum_peak_heap_mebibytes;
    assert.throws(() => evaluatePerformance(passing, incomplete), /maximum_peak_heap_mebibytes must be a finite number/);

    const invalid = structuredClone(policy);
    invalid.thresholds.maximum_acknowledgement_ms = -1;
    assert.throws(() => evaluatePerformance(passing, invalid), /thresholds must be non-negative/);
});
