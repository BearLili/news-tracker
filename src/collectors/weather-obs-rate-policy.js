const DEFAULT_INTERVAL_MS = 3000;
const DIRECT_MAX_PEAK_RPM = 70;
const DIRECT_MIN_HOT_EVERY_TICKS = 5;
const DIRECT_MIN_COLD_EVERY_TICKS = 15;
const PROXY_METAR_TIMEOUT_MS = 6000;
const DIRECT_METAR_TIMEOUT_MS = 10000;
const SETTLEMENT_AUTH_BACKOFF_MS = 30 * 60 * 1000;

/**
 * Resolve METAR polling cadence and concurrency based on available proxy count.
 * When running direct (proxyCount === 0), caps worst-case peak request rate
 * (even when all chunks are hot simultaneously) strictly below aviationweather.gov's
 * 100 req/min per-IP ceiling while keeping every chunk refreshed well within a minute.
 *
 * @param {{proxyCount:number,chunkCount:number,intervalMs?:number}} input
 * @returns {{hotEveryTicks:number,coldEveryTicks:number,concurrency:number,maxAttempts:number,timeoutMs:number,directMode:boolean}}
 */
export function resolveMetarPollingPolicy({
    proxyCount = 0,
    chunkCount = 1,
    intervalMs = DEFAULT_INTERVAL_MS,
} = {}) {
    const proxies = Math.max(0, Math.floor(Number(proxyCount) || 0));
    if (proxies > 0) {
        return {
            hotEveryTicks: 1,
            coldEveryTicks: 5,
            concurrency: 4,
            maxAttempts: 2,
            timeoutMs: PROXY_METAR_TIMEOUT_MS,
            directMode: false,
        };
    }
    const safeChunks = Math.max(1, Math.floor(Number(chunkCount) || 1));
    const safeIntervalMs = Math.max(1000, Number(intervalMs) || DEFAULT_INTERVAL_MS);
    const ticksPerMinute = 60_000 / safeIntervalMs;
    const minHotTicks = Math.ceil((safeChunks * ticksPerMinute) / DIRECT_MAX_PEAK_RPM);
    const hotEveryTicks = Math.max(DIRECT_MIN_HOT_EVERY_TICKS, minHotTicks);
    const coldEveryTicks = Math.max(DIRECT_MIN_COLD_EVERY_TICKS, hotEveryTicks * 3);
    return {
        hotEveryTicks,
        coldEveryTicks,
        concurrency: 2,
        maxAttempts: 1,
        timeoutMs: DIRECT_METAR_TIMEOUT_MS,
        directMode: true,
    };
}

/**
 * Compute Settlement cooldown after a full-cycle authentication failure (401/403)
 * so an expired TWC key does not hammer api.weather.com from a single direct IP
 * and risk rate-limiting Wunderground forecast calls on the same host.
 *
 * @param {{success:number,authFailed:number}} input
 * @returns {number}
 */
export function computeSettlementAuthBackoffMs({ success = 0, authFailed = 0 } = {}) {
    if (Number(success) > 0) return 0;
    if (Number(authFailed) > 0) return SETTLEMENT_AUTH_BACKOFF_MS;
    return 0;
}
