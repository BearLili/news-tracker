import test from 'node:test';
import assert from 'node:assert/strict';
import {
    computeSettlementAuthBackoffMs,
    resolveMetarPollingPolicy,
} from '../collectors/weather-obs-rate-policy.js';

test('proxy pool mode preserves legacy METAR cadence and concurrency', () => {
    const policy = resolveMetarPollingPolicy({ proxyCount: 10, chunkCount: 17, intervalMs: 3000 });
    assert.deepEqual(policy, {
        hotEveryTicks: 1,
        coldEveryTicks: 5,
        concurrency: 4,
        maxAttempts: 2,
        timeoutMs: 6000,
        directMode: false,
    });
});

test('direct single-IP mode keeps worst-case all-hot METAR rate strictly below 70 req/min', () => {
    for (const chunkCount of [10, 17, 24, 34]) {
        const policy = resolveMetarPollingPolicy({ proxyCount: 0, chunkCount, intervalMs: 3000 });
        assert.equal(policy.directMode, true);
        assert.equal(policy.concurrency, 2);
        assert.equal(policy.maxAttempts, 1);
        assert.equal(policy.timeoutMs, 10000);
        const ticksPerMin = 60_000 / 3000;
        const maxPeakRpm = (chunkCount * ticksPerMin) / policy.hotEveryTicks;
        const allColdRpm = (chunkCount * ticksPerMin) / policy.coldEveryTicks;
        assert.ok(maxPeakRpm <= 70, `chunkCount=${chunkCount} peak ${maxPeakRpm} exceeds 70 req/min`);
        assert.ok(allColdRpm <= 30, `chunkCount=${chunkCount} cold ${allColdRpm} exceeds 30 req/min`);
        assert.ok(policy.hotEveryTicks * 3 <= 30, `chunkCount=${chunkCount} hot interval stays under 30s`);
    }
});

test('direct single-IP mode for current 49 cities (17 chunks) polls hot=15s, cold=45s', () => {
    const policy = resolveMetarPollingPolicy({ proxyCount: 0, chunkCount: 17, intervalMs: 3000 });
    assert.equal(policy.hotEveryTicks, 5);
    assert.equal(policy.coldEveryTicks, 15);
});

test('settlement auth backoff pauses 30m on full 401/403 failure and resets on any success', () => {
    assert.equal(computeSettlementAuthBackoffMs({ success: 0, authFailed: 49 }), 30 * 60 * 1000);
    assert.equal(computeSettlementAuthBackoffMs({ success: 1, authFailed: 48 }), 0);
    assert.equal(computeSettlementAuthBackoffMs({ success: 0, authFailed: 0 }), 0);
});
