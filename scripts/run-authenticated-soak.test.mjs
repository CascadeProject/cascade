import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import {spawnSync} from 'node:child_process';
import test from 'node:test';

// Run the real wrapper and its platform-specific argument forwarding, never sbt or the cluster.
const windows = process.platform === 'win32';
const hasShell = shell => spawnSync(shell, ['-NoProfile', '-Command', 'exit 0']).status === 0;
const defaultShell = windows ? 'powershell.exe' : 'pwsh';
const available = hasShell(defaultShell);

function run(t, options, {mismatch = false, shell = defaultShell, logStorm = false, stats = {}} = {}) {
    const root = fs.mkdtempSync(path.join(os.tmpdir(), 'cascade-wrapper-'));
    t.after(() => fs.rmSync(root, {recursive: true, force: true}));
    const evidence = path.join(root, 'test evidence');
    fs.mkdirSync(path.join(root, 'scripts'));
    fs.copyFileSync(new URL('./run-authenticated-soak.ps1', import.meta.url),
        path.join(root, 'scripts', 'run-authenticated-soak.ps1'));
    fs.writeFileSync(path.join(root, windows ? 'sbt.bat' : 'sbt'),
        windows ? '@echo off\r\nnode fixture.mjs %*\r\n' : '#!/bin/sh\nexec node fixture.mjs "$@"\n', {mode: 0o755});
    fs.writeFileSync(path.join(root, 'fixture.mjs'), `
    import fs from 'node:fs';
    import path from 'node:path';
    const task = process.argv[2];
    const dir = process.env.TEST_EVIDENCE;
    fs.writeFileSync(path.join(dir, 'arguments.json'), JSON.stringify({
      args: process.argv.slice(2), heap: process.env.CASCADE_SOAK_HEAP_MIB
    }));
    const minimumFree = Number(task.match(/--minimum-free-bytes (\\d+)/)[1]);
    const report = {
      status:'passed', profile:'authenticated-cluster', configured_duration_seconds: Number(task.match(/--duration-seconds (\\d+)/)[1]),
      records:42, verified_records:42, recovered_records:${mismatch ? 41 : 42}, cycles:1, mismatches:0, quota_reservations:1,
      quota_rejected:0, authentication_successes:8, authentication_failures:0, authenticated_tenants:8,
      restart_verified:true, rebalances:1, controller_failovers:1, tls_rotations:1,
      heap_limit_bytes:Number(process.env.CASCADE_SOAK_HEAP_MIB) * 1048576, peak_heap_bytes:33554432,
      data_budget_bytes:Number(task.match(/--max-data-bytes (\\d+)/)[1]), peak_data_bytes:4096,
      minimum_required_free_bytes:minimumFree, minimum_observed_free_bytes:minimumFree,
      ...${JSON.stringify(stats)}
    };
    for (const key of Object.keys(report)) if (report[key] === null) delete report[key];
    fs.writeFileSync(path.join(dir, 'result.json'), JSON.stringify(report));
    if (${logStorm}) {
      for (let i = 0; i < 260; i++) console.log('x'.repeat(65536));
    }
    console.log('simulated workload');
  `);
    const result = spawnSync(shell, ['-NoProfile', '-NonInteractive', '-Command', `
    $ErrorActionPreference = 'Stop'
    function git { $global:LASTEXITCODE = 0; if ($args[0] -eq 'rev-parse') { 'a' * 40 } }
    function java { $global:LASTEXITCODE = 0; 'openjdk version "21.0.11"' }
    try {
      & ./scripts/run-authenticated-soak.ps1 -EvidenceDirectory $env:TEST_EVIDENCE ${options} | Out-Null
    } finally {
      if ($env:CASCADE_SOAK_HEAP_MIB -ne '1234') { throw 'heap environment leaked' }
    }
  `], {
        cwd: root, env: {...process.env, TEST_EVIDENCE: evidence, CASCADE_SOAK_HEAP_MIB: '1234'},
        encoding: 'utf8', timeout: 30000
    });
    return {
        result,
        evidence,
        read: name => JSON.parse(fs.readFileSync(path.join(evidence, name), 'utf8').replace(/^\uFEFF/, ''))
    };
}

test('converts default 72 hours to seconds and forwards a single task with quoted paths', {skip: !available}, t => {
    const {result, evidence, read} = run(t, '-KeepData');
    assert.equal(result.status, 0, result.stderr);
    assert.equal(read('environment.json').duration_seconds, 259200);
    const {args, heap} = read('arguments.json');
    assert.equal(args.length, 1);
    assert.match(args[0], /--duration-seconds 259200 /);
    assert.ok(args[0].replaceAll('\\', '/').includes('--report "' + evidence.replaceAll('\\', '/') + '/result.json"'), args[0]);
    assert.equal(heap, '1536');
});

test('seconds override hours and custom resource limits reach the workload', {skip: !available}, t => {
    const {
        result,
        read
    } = run(t, '-DurationHours 168 -DurationSeconds 900 -MinFreeMiB 256 -MaxDataMiB 512 -MinCycleMillis 1500 -HeapMiB 1024');
    assert.equal(result.status, 0, result.stderr);
    assert.equal(read('environment.json').duration_seconds, 900);
    const {args, heap} = read('arguments.json');
    assert.match(args[0], /--minimum-free-bytes 268435456 /);
    assert.match(args[0], /--max-data-bytes 536870912 /);
    assert.match(args[0], /--min-cycle-millis 1500 /);
    assert.equal(heap, '1024');
});

test('rejects incomplete recovery even if the report claims success', {skip: !available}, t => {
    const {result, read} = run(t, '-DurationSeconds 1', {mismatch: true});
    assert.notEqual(result.status, 0);
    assert.match(read('environment.json').failure, /[Rr]ecover/);
});

for (const [field, value] of Object.entries({
    heap_limit_bytes: 1026 * 1048576, peak_heap_bytes: 1024 * 1048576 + 1,
    data_budget_bytes: 513 * 1048576, peak_data_bytes: 512 * 1048576,
    minimum_observed_free_bytes: 256 * 1048576 - 1, minimum_required_free_bytes: null
})) {
    test('rejects missing or invalid resource evidence: ' + field, {skip: !available}, t => {
        const {result, read} = run(t, '-DurationSeconds 1 -MinFreeMiB 256 -MaxDataMiB 512 -HeapMiB 1024',
            {stats: {[field]: value}});
        assert.notEqual(result.status, 0);
        assert.match(read('environment.json').failure, /resource evidence/i);
    });
}

test('permits rounding an odd JVM heap request to the next 2 MiB boundary', {skip: !available}, t => {
    const {result} = run(t, '-DurationSeconds 1 -HeapMiB 1023', {stats: {heap_limit_bytes: 1024 * 1048576}});
    assert.equal(result.status, 0, result.stderr);
});

test('rejects an unavailable evidence reserve without starting the workload', {skip: !available}, t => {
    const {result, evidence, read} = run(t, '-MinFreeMiB 2147483647');
    assert.notEqual(result.status, 0);
    assert.match(read('environment.json').failure, /Insufficient space/);
    assert.ok(!fs.existsSync(path.join(evidence, 'arguments.json')));
});

test('pwsh bounds the log to two files and supports paths with spaces', {skip: !hasShell('pwsh')}, t => {
    const {result, evidence, read} = run(t, '-DurationHours 168 -MinFreeMiB 1', {shell: 'pwsh', logStorm: true});
    assert.equal(result.status, 0, result.stderr);
    const {args} = read('arguments.json');
    assert.equal(args.length, 1);
    assert.match(args[0], /--duration-seconds 604800 /);
    assert.ok(args[0].replaceAll('\\', '/').includes('--report "' + evidence.replaceAll('\\', '/') + '/result.json"'), args[0]);
    for (const name of ['runner.log', 'runner.log.1']) {
        assert.ok(fs.statSync(path.join(evidence, name)).size <= 8 * 1024 * 1024);
    }
    assert.ok(fs.readFileSync(path.join(evidence, 'runner.log'), 'utf8').includes('simulated workload'));
});
