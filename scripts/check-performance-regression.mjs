#!/usr/bin/env node

import fs from 'node:fs';
import path from 'node:path';
import {fileURLToPath} from 'node:url';

function finite(value, label) {
    if (typeof value !== 'number' || !Number.isFinite(value)) throw new Error(`${label} must be a finite number`);
    return value;
}

export function evaluatePerformance(report, policy) {
    const failures = [];
    if (report?.status !== 'passed') failures.push('report status is not passed');
    for (const [field, expected] of Object.entries(policy.workload ?? {})) {
        if (report?.workload?.[field] !== expected) failures.push(`workload.${field} expected ${expected}, got ${report?.workload?.[field]}`);
    }
    const thresholds = policy.thresholds ?? {};
    const produced = finite(report?.produce?.records_per_second, 'produce.records_per_second');
    const consumed = finite(report?.consume?.records_per_second, 'consume.records_per_second');
    const acknowledgement = finite(report?.acknowledgement_max_ms, 'acknowledgement_max_ms');
    const heap = finite(report?.peak_heap_mebibytes, 'peak_heap_mebibytes');
    const minimumProduced = finite(thresholds.minimum_produce_records_per_second, 'thresholds.minimum_produce_records_per_second');
    const minimumConsumed = finite(thresholds.minimum_consume_records_per_second, 'thresholds.minimum_consume_records_per_second');
    const maximumAcknowledgement = finite(thresholds.maximum_acknowledgement_ms, 'thresholds.maximum_acknowledgement_ms');
    const maximumHeap = finite(thresholds.maximum_peak_heap_mebibytes, 'thresholds.maximum_peak_heap_mebibytes');
    if (minimumProduced < 0 || minimumConsumed < 0 || maximumAcknowledgement < 0 || maximumHeap < 0) {
        throw new Error('performance thresholds must be non-negative');
    }
    if (report?.consume?.records !== report?.workload?.records) failures.push('consumed record count is not exact');
    if (produced < minimumProduced) failures.push(`produce throughput ${produced} is below ${minimumProduced}`);
    if (consumed < minimumConsumed) failures.push(`consume throughput ${consumed} is below ${minimumConsumed}`);
    if (acknowledgement > maximumAcknowledgement) failures.push(`acknowledgement max ${acknowledgement} exceeds ${maximumAcknowledgement}`);
    if (heap > maximumHeap) failures.push(`peak heap ${heap} exceeds ${maximumHeap}`);
    if (failures.length > 0) throw new Error(`Performance regression gate failed:\n- ${failures.join('\n- ')}`);
    return {status: 'passed', profile: policy.profile, produced, consumed, acknowledgement, heap};
}

export function checkFiles(reportPath, policyPath) {
    const report = JSON.parse(fs.readFileSync(reportPath, 'utf8'));
    const policy = JSON.parse(fs.readFileSync(policyPath, 'utf8'));
    return evaluatePerformance(report, policy);
}

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
    if (process.argv.length !== 4) throw new Error('usage: node scripts/check-performance-regression.mjs <report.json> <policy.json>');
    process.stdout.write(`${JSON.stringify(checkFiles(process.argv[2], process.argv[3]))}\n`);
}
