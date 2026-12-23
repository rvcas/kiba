export interface ScanStats {
    segments_total: number;
    segments_pruned: number;
    segments_scanned: number;
    granules_total: number;
    granules_pruned: number;
    granules_scanned: number;
    memtable_rows_scanned: number;
}

export interface AggRow {
    group_keys?: string[];
    values: number[];
    row_count: number;
}

export interface EventRow {
    timestamp_ns: number;
    shard_key: number;
    kind: number;
    severity: number;
    trace_id?: string;
    span_id?: string;
    attrs: string;
}

export interface QueryResponse {
    mode: string;
    matched_rows: number;
    shards_queried: number;
    failover_used?: boolean;
    stats: ScanStats;
    group_headers?: string[];
    agg_headers?: string[];
    agg_rows?: AggRow[];
    rows?: EventRow[];
}

export interface ShardHealth {
    addr: string;
    healthy: boolean;
    error?: string;
    memtable_rows: number;
    segment_count: number;
    l0_count: number;
    l1_count: number;
    total_segment_rows: number;
    total_segment_bytes: number;
    min_ts_ns: number;
    max_ts_ns: number;
}

export interface GatewayMetrics {
    ingest_kiba: number;
    ingest_otlp_logs: number;
    ingest_otlp_traces: number;
    ingest_otlp_metrics: number;
    queries_dsl: number;
    queries_plan: number;
    query_errors: number;
    granules_pruned: number;
    granules_scanned: number;
    avg_query_ms: number;
}

export interface UIStatusResponse {
    status: 'ok' | 'degraded_ha' | 'degraded';
    readonly: boolean;
    replication_factor: number;
    shards: ShardHealth[];
    ring: number[][];
    metrics: GatewayMetrics;
}

export interface RebalanceResponse {
    status: string;
    shards_online: number;
    vbuckets_copied: number;
    rows_copied: number;
    rows_pruned: number;
}

export interface CompactResponse {
    status: string;
    compacted_per_shard: number[];
}

async function requestJSON<T>(url: string, init?: RequestInit): Promise<T> {
    const resp = await fetch(url, init);
    const text = await resp.text();
    let parsed: unknown = null;
    if (text.trim().length > 0) {
        try {
            parsed = JSON.parse(text);
        } catch {
            if (!resp.ok) {
                throw new Error(`HTTP ${resp.status}: ${text}`);
            }
            throw new Error(`Invalid JSON from ${url}`);
        }
    }
    if (!resp.ok) {
        const errMsg =
            parsed && typeof parsed === 'object' && 'error' in parsed && typeof parsed.error === 'string'
                ? parsed.error
                : `HTTP ${resp.status}`;
        throw new Error(errMsg);
    }
    return parsed as T;
}

export async function runKQL(dsl: string, nowNS?: number): Promise<{ data: QueryResponse; elapsedMs: number }> {
    const t0 = performance.now();
    const payload: { dsl: string; now_ns?: number } = { dsl };
    if (nowNS !== undefined) {
        payload.now_ns = nowNS;
    }
    const data = await requestJSON<QueryResponse>('/v1/query', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload),
    });
    return { data, elapsedMs: performance.now() - t0 };
}

export function fetchUIStatus(): Promise<UIStatusResponse> {
    return requestJSON<UIStatusResponse>('/v1/ui/status');
}

export function adminFlush(): Promise<{ status: string }> {
    return requestJSON<{ status: string }>('/v1/admin/flush', { method: 'POST' });
}

export function adminCompact(): Promise<CompactResponse> {
    return requestJSON<CompactResponse>('/v1/admin/compact', { method: 'POST' });
}

export function adminRebalance(): Promise<RebalanceResponse> {
    return requestJSON<RebalanceResponse>('/v1/admin/rebalance', { method: 'POST' });
}

/**
 * Parses Odin's logfmt event attrs string (`key="quoted value" num=42 flag=true`) into a map.
 */
export function parseAttrs(raw: string): Record<string, string> {
    const out: Record<string, string> = {};
    const len = raw.length;
    let i = 0;

    while (i < len) {
        while (i < len && raw[i] === ' ') i++;
        if (i >= len) break;

        const keyStart = i;
        while (i < len && raw[i] !== '=' && raw[i] !== ' ') i++;
        const key = raw.slice(keyStart, i);
        if (i >= len || raw[i] !== '=') {
            while (i < len && raw[i] !== ' ') i++;
            continue;
        }
        i++; // skip '='

        let val = '';
        if (i < len && raw[i] === '"') {
            i++; // skip opening quote
            let buf = '';
            while (i < len) {
                const ch = raw[i];
                if (ch === '\\' && i + 1 < len) {
                    buf += raw[i + 1];
                    i += 2;
                    continue;
                }
                if (ch === '"') {
                    // Check if followed by space or end-of-string (Odin writes raw unescaped quotes inside strings occasionally)
                    if (i + 1 >= len || raw[i + 1] === ' ') {
                        i++;
                        break;
                    }
                }
                buf += ch;
                i++;
            }
            val = buf;
        } else {
            const valStart = i;
            while (i < len && raw[i] !== ' ') i++;
            val = raw.slice(valStart, i);
        }

        if (key) {
            out[key] = val;
        }
    }
    return out;
}

export function kindLabel(kind: number): string {
    switch (kind) {
        case 1:
            return 'log';
        case 2:
            return 'span';
        case 3:
            return 'metric';
        case 4:
            return 'event';
        default:
            return 'unknown';
    }
}

export function kindTone(kind: number): 'neutral' | 'info' | 'metric' | 'ok' {
    switch (kind) {
        case 1:
            return 'neutral';
        case 2:
            return 'info';
        case 3:
            return 'metric';
        default:
            return 'ok';
    }
}

export function severityMeta(sev: number): { label: string; tone: 'neutral' | 'info' | 'warn' | 'error' } {
    if (sev >= 21) return { label: 'FATAL', tone: 'error' };
    if (sev >= 17) return { label: 'ERROR', tone: 'error' };
    if (sev >= 13) return { label: 'WARN', tone: 'warn' };
    if (sev >= 9) return { label: 'INFO', tone: 'info' };
    if (sev >= 5) return { label: 'DEBUG', tone: 'neutral' };
    return { label: 'TRACE', tone: 'neutral' };
}

export function formatTimestamp(tsNS: number): string {
    if (!tsNS) return '—';
    const d = new Date(tsNS / 1e6);
    const pad = (n: number, w = 2) => String(n).padStart(w, '0');
    return `${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}.${pad(d.getMilliseconds(), 3)}`;
}

export function formatDateTime(tsNS: number): string {
    if (!tsNS) return '—';
    return new Date(tsNS / 1e6).toISOString().replace('T', ' ').replace('Z', ' UTC');
}

export function formatBytes(bytes: number): string {
    if (bytes < 1024) return `${bytes} B`;
    if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KB`;
    if (bytes < 1024 * 1024 * 1024) return `${(bytes / (1024 * 1024)).toFixed(2)} MB`;
    return `${(bytes / (1024 * 1024 * 1024)).toFixed(2)} GB`;
}

export function formatNumber(n: number): string {
    if (!Number.isFinite(n)) return '—';
    if (Math.abs(n) >= 1_000_000) return `${(n / 1_000_000).toFixed(2)}M`;
    if (Math.abs(n) >= 10_000) return `${(n / 1_000).toFixed(1)}k`;
    if (Number.isInteger(n)) return n.toLocaleString();
    return n.toFixed(2);
}

export function formatDurationMs(ms: number): string {
    if (!Number.isFinite(ms)) return '—';
    if (ms < 1) return `${(ms * 1000).toFixed(0)}µs`;
    if (ms < 1000) return `${ms.toFixed(1)}ms`;
    return `${(ms / 1000).toFixed(2)}s`;
}

const SERVICE_VARS = [
    'var(--kiba-svc-1)',
    'var(--kiba-svc-2)',
    'var(--kiba-svc-3)',
    'var(--kiba-svc-4)',
    'var(--kiba-svc-5)',
    'var(--kiba-svc-6)',
    'var(--kiba-svc-7)',
    'var(--kiba-svc-8)',
] as const;

export function serviceColor(service: string): string {
    let h = 2166136261;
    for (let i = 0; i < service.length; i++) {
        h ^= service.charCodeAt(i);
        h = Math.imul(h, 16777619);
    }
    const idx = (h >>> 0) % SERVICE_VARS.length;
    return SERVICE_VARS[idx] ?? 'var(--kiba-svc-1)';
}

export function shardColor(idx: number): string {
    return SERVICE_VARS[idx % SERVICE_VARS.length] ?? 'var(--kiba-svc-1)';
}

export type TimeWindow = '@5m' | '@15m' | '@1h' | '@6h' | '@24h' | '@all';

export function bucketForWindow(win: TimeWindow): string {
    switch (win) {
        case '@5m':
            return '10s';
        case '@15m':
            return '30s';
        case '@1h':
            return '2m';
        case '@6h':
            return '10m';
        case '@24h':
            return '30m';
        case '@all':
            return '1m';
    }
}

export function replaceWindowPrefix(dsl: string, win: TimeWindow): string {
    const trimmed = dsl.trim();
    if (/^@[0-9a-zA-Z]+/.test(trimmed)) {
        return trimmed.replace(/^@[0-9a-zA-Z]+/, win);
    }
    return `${win} | ${trimmed}`;
}

export function extractFilterClause(dsl: string): string | null {
    const parts = dsl
        .split('|')
        .map((p) => p.trim())
        .filter(Boolean);
    if (parts.length < 2) return null;
    const second = parts[1];
    if (!second) return null;
    if (/^(by\s*\(|sort\s*\(|top\s*\(|take\s*\(|->)/i.test(second)) {
        return null;
    }
    return second;
}
