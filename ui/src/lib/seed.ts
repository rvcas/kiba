import { adminFlush } from './api';

function randomHex(bytes: number): string {
    const arr = new Uint8Array(bytes);
    crypto.getRandomValues(arr);
    return Array.from(arr, (b) => b.toString(16).padStart(2, '0')).join('');
}

interface SpanBlueprint {
    service: string;
    name: string;
    kind: number;
    offsetMs: number;
    durationMs: number;
    parentIdx: number;
    error?: boolean;
    errorMsg?: string;
    httpStatus?: number;
    dbSystem?: string;
    logMsg?: string;
}

/**
 * Generates realistic multi-service OTLP traces, correlated trace-linked logs, and OTLP metrics
 * across the last 14 minutes via the real /v1/traces, /v1/logs, and /v1/metrics endpoints.
 */
export async function seedDemoTraffic(): Promise<{ traces: number; spans: number; logs: number; metrics: number }> {
    const nowMs = Date.now();
    const resourceSpans: unknown[] = [];
    const resourceLogs: unknown[] = [];
    const resourceMetrics: unknown[] = [];

    const scenarios: { name: string; weight: number; build: (slow: boolean, err: boolean) => SpanBlueprint[] }[] = [
        {
            name: 'checkout',
            weight: 4,
            build: (slow, err) => {
                const authDur = 8 + Math.random() * 14;
                const pgDur = 6 + Math.random() * 16 + (slow ? 85 : 0);
                const invDur = pgDur + 8 + Math.random() * 12;
                const payDur = 28 + Math.random() * 45 + (slow ? 160 : 0) + (err ? 190 : 0);
                const stripeDur = Math.max(12, payDur - 14);
                const checkoutDur = authDur + Math.max(invDur, payDur) + 12;
                const totalDur = checkoutDur + 9;
                return [
                    {
                        service: 'edge-gateway',
                        name: 'POST /api/v1/checkout',
                        kind: 2,
                        offsetMs: 0,
                        durationMs: totalDur,
                        parentIdx: -1,
                        error: err,
                        errorMsg: err ? 'upstream payment gateway timeout' : undefined,
                        httpStatus: err ? 502 : 200,
                    },
                    {
                        service: 'auth-svc',
                        name: 'VerifyJWT',
                        kind: 2,
                        offsetMs: 2,
                        durationMs: authDur,
                        parentIdx: 0,
                        httpStatus: 200,
                    },
                    {
                        service: 'checkout-svc',
                        name: 'ProcessOrder',
                        kind: 2,
                        offsetMs: 4 + authDur * 0.8,
                        durationMs: checkoutDur,
                        parentIdx: 0,
                        error: err,
                        errorMsg: err ? 'payment capture failed after retry' : undefined,
                        httpStatus: err ? 502 : 200,
                        logMsg: err
                            ? 'checkout retry exhausted: payment gateway timeout on shard'
                            : 'order reservation validated and committed',
                    },
                    {
                        service: 'inventory-svc',
                        name: 'ReserveSKU',
                        kind: 2,
                        offsetMs: 7 + authDur * 0.8,
                        durationMs: invDur,
                        parentIdx: 2,
                    },
                    {
                        service: 'postgres-primary',
                        name: 'UPDATE inventory_slots SET reserved = reserved + 1',
                        kind: 3,
                        offsetMs: 10 + authDur * 0.8,
                        durationMs: pgDur,
                        parentIdx: 3,
                        dbSystem: 'postgresql',
                    },
                    {
                        service: 'payment-svc',
                        name: 'ChargeCard',
                        kind: 2,
                        offsetMs: 12 + authDur * 0.8 + invDur * 0.5,
                        durationMs: payDur,
                        parentIdx: 2,
                        error: err,
                        errorMsg: err ? '504 upstream stripe timeout' : undefined,
                        httpStatus: err ? 504 : 200,
                        logMsg: err
                            ? 'payment gateway timeout waiting for stripe-proxy ack'
                            : 'payment authorization succeeded',
                    },
                    {
                        service: 'stripe-proxy',
                        name: 'POST /v1/charges',
                        kind: 3,
                        offsetMs: 16 + authDur * 0.8 + invDur * 0.5,
                        durationMs: stripeDur,
                        parentIdx: 5,
                        error: err,
                        errorMsg: err ? 'context deadline exceeded' : undefined,
                        httpStatus: err ? 504 : 200,
                    },
                ];
            },
        },
        {
            name: 'catalog',
            weight: 3,
            build: (slow, err) => {
                const redisDur = 2 + Math.random() * 5;
                const searchDur = 15 + Math.random() * 30 + (slow ? 110 : 0);
                const totalDur = redisDur + searchDur + 10;
                return [
                    {
                        service: 'edge-gateway',
                        name: 'GET /api/v1/catalog/search',
                        kind: 2,
                        offsetMs: 0,
                        durationMs: totalDur,
                        parentIdx: -1,
                        error: err,
                        httpStatus: err ? 500 : 200,
                    },
                    {
                        service: 'catalog-svc',
                        name: 'SearchProducts',
                        kind: 2,
                        offsetMs: 3,
                        durationMs: totalDur - 5,
                        parentIdx: 0,
                        error: err,
                        errorMsg: err ? 'index reader unavailable' : undefined,
                        logMsg: slow ? 'catalog cache miss: falling back to full granule scan' : 'catalog query served',
                    },
                    {
                        service: 'redis-cache',
                        name: 'GET catalog:popular',
                        kind: 3,
                        offsetMs: 5,
                        durationMs: redisDur,
                        parentIdx: 1,
                        dbSystem: 'redis',
                    },
                    {
                        service: 'search-engine',
                        name: 'QueryTrigramIndex',
                        kind: 2,
                        offsetMs: 6 + redisDur,
                        durationMs: searchDur,
                        parentIdx: 1,
                        error: err,
                    },
                ];
            },
        },
    ];

    const traceCount = 26;
    let spanTotal = 0;
    let logTotal = 0;
    let metricTotal = 0;

    const regions = ['us-east-1', 'us-west-2', 'eu-central-1'];

    for (let t = 0; t < traceCount; t++) {
        const traceId = randomHex(16);
        const ageMs = Math.floor((t / traceCount) * 14 * 60 * 1000) + Math.floor(Math.random() * 18_000);
        const baseStartMs = nowMs - ageMs;
        const scenario = t % 3 === 0 ? scenarios[1]! : scenarios[0]!;
        const isErr = t % 5 === 1;
        const isSlow = t % 4 === 0 || isErr;
        const region = regions[t % regions.length]!;
        const plan = scenario.build(isSlow, isErr);
        const spanIds = plan.map(() => randomHex(8));

        const spansBySvc = new Map<string, unknown[]>();
        const logsBySvc = new Map<string, unknown[]>();

        for (let i = 0; i < plan.length; i++) {
            const bp = plan[i]!;
            const startNS = BigInt(Math.round(baseStartMs + bp.offsetMs)) * 1_000_000n;
            const endNS = BigInt(Math.round(baseStartMs + bp.offsetMs + bp.durationMs)) * 1_000_000n;
            const attrs: unknown[] = [{ key: 'region', value: { stringValue: region } }];
            if (bp.httpStatus !== undefined) {
                attrs.push({ key: 'http.status', value: { intValue: String(bp.httpStatus) } });
            }
            if (bp.dbSystem) {
                attrs.push({ key: 'db.system', value: { stringValue: bp.dbSystem } });
            }

            const spanObj = {
                traceId,
                spanId: spanIds[i],
                parentSpanId: bp.parentIdx >= 0 ? spanIds[bp.parentIdx] : '',
                name: bp.name,
                kind: bp.kind,
                startTimeUnixNano: startNS.toString(),
                endTimeUnixNano: endNS.toString(),
                attributes: attrs,
                status: {
                    code: bp.error ? 2 : 1,
                    message: bp.errorMsg ?? '',
                },
            };
            const list = spansBySvc.get(bp.service) ?? [];
            list.push(spanObj);
            spansBySvc.set(bp.service, list);
            spanTotal++;

            if (bp.logMsg) {
                const logTimeNS = BigInt(Math.round(baseStartMs + bp.offsetMs + bp.durationMs * 0.65)) * 1_000_000n;
                const logList = logsBySvc.get(bp.service) ?? [];
                logList.push({
                    timeUnixNano: logTimeNS.toString(),
                    severityNumber: bp.error ? 17 : isSlow ? 13 : 9,
                    body: { stringValue: bp.logMsg },
                    traceId,
                    spanId: spanIds[i],
                    attributes: [
                        { key: 'region', value: { stringValue: region } },
                        { key: 'latency_ms', value: { doubleValue: Number(bp.durationMs.toFixed(2)) } },
                    ],
                });
                logsBySvc.set(bp.service, logList);
                logTotal++;
            }
        }

        for (const [service, spans] of spansBySvc) {
            resourceSpans.push({
                resource: {
                    attributes: [
                        { key: 'service.name', value: { stringValue: service } },
                        { key: 'deployment.environment', value: { stringValue: 'production' } },
                    ],
                },
                scopeSpans: [{ scope: { name: 'kiba.demo' }, spans }],
            });
        }

        for (const [service, logRecords] of logsBySvc) {
            resourceLogs.push({
                resource: {
                    attributes: [
                        { key: 'service.name', value: { stringValue: service } },
                        { key: 'deployment.environment', value: { stringValue: 'production' } },
                    ],
                },
                scopeLogs: [{ scope: { name: 'kiba.demo' }, logRecords }],
            });
        }
    }

    // Also emit OTLP metrics across services for the metrics preset.
    const metricServices = ['edge-gateway', 'checkout-svc', 'payment-svc', 'catalog-svc'];
    for (const svc of metricServices) {
        const points = [];
        for (let m = 0; m < 10; m++) {
            const tsNS = BigInt(nowMs - m * 60_000) * 1_000_000n;
            const dur = 25 + Math.random() * 140;
            points.push({
                timeUnixNano: tsNS.toString(),
                count: '20',
                sum: Number((dur * 20).toFixed(2)),
                min: Number((dur * 0.4).toFixed(2)),
                max: Number((dur * 1.9).toFixed(2)),
            });
            metricTotal++;
        }
        resourceMetrics.push({
            resource: { attributes: [{ key: 'service.name', value: { stringValue: svc } }] },
            scopeMetrics: [
                {
                    scope: { name: 'kiba.demo' },
                    metrics: [
                        {
                            name: 'http.server.duration',
                            unit: 'ms',
                            histogram: { dataPoints: points },
                        },
                    ],
                },
            ],
        });
    }

    const postJSON = async (path: string, body: unknown) => {
        const res = await fetch(path, {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify(body),
        });
        if (!res.ok) {
            throw new Error(`POST ${path} failed (${res.status}): ${await res.text()}`);
        }
    };

    await Promise.all([
        postJSON('/v1/traces', { resourceSpans }),
        postJSON('/v1/logs', { resourceLogs }),
        postJSON('/v1/metrics', { resourceMetrics }),
    ]);

    await adminFlush();

    return { traces: traceCount, spans: spanTotal, logs: logTotal, metrics: metricTotal };
}
