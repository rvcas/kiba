import { Play, Sparkles } from 'lucide-react';
import { useCallback, useEffect, useMemo, useState } from 'react';

import { KqlEditor } from '../components/KqlEditor';
import { type BucketPoint, TimeSeriesChart } from '../components/TimeSeriesChart';
import { Sheet } from '../components/ui/Sheet';
import {
    type EventRow,
    type QueryResponse,
    type TimeWindow,
    bucketForWindow,
    extractFilterClause,
    formatDateTime,
    formatDurationMs,
    formatNumber,
    formatTimestamp,
    kindLabel,
    kindTone,
    parseAttrs,
    replaceWindowPrefix,
    runKQL,
    severityMeta,
} from '../lib/api';

export interface QueryPreset {
    id: string;
    label: string;
    dsl: string;
}

export const KQL_PRESETS: readonly QueryPreset[] = [
    {
        id: 'recent',
        label: 'Recent Events',
        dsl: '@15m | sort(ts, desc) | take(100)',
    },
    {
        id: 'svc-latency',
        label: 'Service P99 & Errors',
        dsl: '@15m | kind == span | by(service) -> count(), rate(sev >= error), avg(latency_ms), p99(latency_ms) | top(20, count)',
    },
    {
        id: 'errors',
        label: 'Error Logs & Spans',
        dsl: '@15m | sev >= error | sort(ts, desc) | take(100)',
    },
    {
        id: 'trigram',
        label: 'Trigram Body ~=',
        dsl: '@15m | body ~= "timeout" | sort(ts, desc) | take(100)',
    },
    {
        id: 'slow-spans',
        label: 'Slow Spans (>100ms)',
        dsl: '@15m | kind == span && latency_ms > 100 | sort(ts, desc) | take(100)',
    },
    {
        id: 'metrics',
        label: 'OTLP Metrics',
        dsl: '@15m | kind == metric | by(service, metric.name) -> count(), avg(value), max(value)',
    },
];

export function ExplorerView({
    dsl,
    onDslChange,
    timeWindow,
    themeKey,
    refreshNonce,
    onOpenTrace,
    onSeedDemo,
    seeding,
}: {
    dsl: string;
    onDslChange: (next: string) => void;
    timeWindow: TimeWindow;
    themeKey: string;
    refreshNonce: number;
    onOpenTrace: (traceId: string) => void;
    onSeedDemo: () => void;
    seeding: boolean;
}) {
    const [result, setResult] = useState<QueryResponse | null>(null);
    const [elapsedMs, setElapsedMs] = useState<number>(0);
    const [error, setError] = useState<string | null>(null);
    const [running, setRunning] = useState<boolean>(false);
    const [chartPoints, setChartPoints] = useState<BucketPoint[]>([]);
    const [selectedRow, setSelectedRow] = useState<EventRow | null>(null);

    const execute = useCallback(
        async (queryText: string) => {
            const trimmed = queryText.trim();
            if (!trimmed) return;
            setRunning(true);
            setError(null);

            const filterClause = extractFilterClause(trimmed);
            const bucket = bucketForWindow(timeWindow);
            const chartDSL = filterClause
                ? `${timeWindow} | ${filterClause} | by(${bucket}) -> count(), rate(sev >= error), p99(latency_ms)`
                : `${timeWindow} | by(${bucket}) -> count(), rate(sev >= error), p99(latency_ms)`;

            try {
                const [mainRes, chartRes] = await Promise.all([runKQL(trimmed), runKQL(chartDSL).catch(() => null)]);

                setResult(mainRes.data);
                setElapsedMs(mainRes.elapsedMs);

                if (chartRes?.data.agg_rows) {
                    const pts: BucketPoint[] = [];
                    for (const row of chartRes.data.agg_rows) {
                        const rawBucket = row.group_keys?.[0];
                        if (!rawBucket) continue;
                        const tsNS = Number(rawBucket);
                        if (!Number.isFinite(tsNS) || tsNS <= 0) continue;
                        const count = row.values[0] ?? row.row_count ?? 0;
                        const errRatePct = row.values[1] ?? 0;
                        const p99 = row.values[2];
                        pts.push({
                            tsSec: Math.floor(tsNS / 1e9),
                            count,
                            errors: Math.round((count * errRatePct) / 100),
                            p99Ms: typeof p99 === 'number' && Number.isFinite(p99) && p99 > 0 ? p99 : null,
                        });
                    }
                    pts.sort((a, b) => a.tsSec - b.tsSec);
                    setChartPoints(pts);
                } else {
                    setChartPoints([]);
                }
            } catch (err) {
                setError(err instanceof Error ? err.message : String(err));
            } finally {
                setRunning(false);
            }
        },
        [timeWindow],
    );

    useEffect(() => {
        void execute(dsl);
        // Re-run on refreshNonce or timeWindow updates (when user changes global window or auto-refresh fires).
        // eslint-disable-next-line react-hooks/exhaustive-deps
    }, [refreshNonce, timeWindow]);

    const handlePreset = (preset: QueryPreset) => {
        const next = replaceWindowPrefix(preset.dsl, timeWindow);
        onDslChange(next);
        void execute(next);
    };

    const handleDrillDown = (col: string, val: string) => {
        const escaped = val.replace(/"/g, '\\"');
        const next = `${timeWindow} | ${col} == "${escaped}" | sort(ts, desc) | take(100)`;
        onDslChange(next);
        void execute(next);
    };

    const prunedPct = useMemo(() => {
        if (!result) return null;
        const total = result.stats.granules_total;
        if (total <= 0) return null;
        return ((result.stats.granules_pruned / total) * 100).toFixed(1);
    }, [result]);

    const maxAggFirstVal = useMemo(() => {
        if (!result?.agg_rows?.length) return 1;
        let max = 0;
        for (const r of result.agg_rows) {
            const v = r.values[0] ?? r.row_count ?? 0;
            if (v > max) max = v;
        }
        return max > 0 ? max : 1;
    }, [result]);

    const parsedSelectedAttrs = useMemo(() => {
        if (!selectedRow) return [];
        return Object.entries(parseAttrs(selectedRow.attrs)).sort(([a], [b]) => a.localeCompare(b));
    }, [selectedRow]);

    return (
        <div data-component="explorer">
            <div data-component="query-bar">
                <div data-slot="editor-row">
                    <KqlEditor value={dsl} onChange={onDslChange} onSubmit={() => void execute(dsl)} />
                    <div data-slot="run-stack">
                        <button
                            type="button"
                            data-component="btn"
                            data-variant="primary"
                            disabled={running}
                            onClick={() => void execute(dsl)}
                        >
                            <Play size={13} fill="currentColor" />
                            <span>{running ? 'Running…' : 'Run KQL'}</span>
                        </button>
                    </div>
                </div>
                <div data-slot="presets">
                    <span data-slot="preset-label">Presets</span>
                    {KQL_PRESETS.map((p) => {
                        const target = replaceWindowPrefix(p.dsl, timeWindow);
                        return (
                            <button
                                key={p.id}
                                type="button"
                                data-slot="chip"
                                data-active={dsl.trim() === target.trim() || undefined}
                                onClick={() => handlePreset(p)}
                            >
                                {p.label}
                            </button>
                        );
                    })}
                </div>
            </div>

            <div data-component="telemetry-strip">
                {error ? (
                    <span data-slot="error">Query error: {error}</span>
                ) : result ? (
                    <>
                        <span data-slot="metric">
                            <span data-slot="label">Elapsed</span>
                            <span data-slot="val" data-tone="accent">
                                {formatDurationMs(elapsedMs)}
                            </span>
                        </span>
                        <span data-slot="metric">
                            <span data-slot="label">Matched</span>
                            <span data-slot="val">{result.matched_rows.toLocaleString()}</span>
                        </span>
                        <span data-slot="metric">
                            <span data-slot="label">Shards</span>
                            <span data-slot="val">{result.shards_queried}</span>
                        </span>
                        <span data-slot="metric">
                            <span data-slot="label">Segments</span>
                            <span data-slot="val">
                                {result.stats.segments_scanned}/{result.stats.segments_total}
                            </span>
                        </span>
                        <span data-slot="metric">
                            <span data-slot="label">Granules Pruned</span>
                            <span data-slot="val" data-tone="cyan">
                                {prunedPct !== null
                                    ? `${prunedPct}% (${result.stats.granules_pruned}/${result.stats.granules_total})`
                                    : `${result.stats.granules_pruned}/${result.stats.granules_total}`}
                            </span>
                        </span>
                        {result.failover_used && (
                            <span data-component="badge" data-tone="warn">
                                HA Replica Failover
                            </span>
                        )}
                    </>
                ) : (
                    <span data-slot="label">Ready — press ⌘↵ to execute KQL</span>
                )}
            </div>

            <TimeSeriesChart points={chartPoints} themeKey={themeKey} />

            <section data-component="results-section">
                <div data-slot="head">
                    <span data-slot="title">
                        {result?.agg_rows && result.agg_rows.length > 0
                            ? `Aggregation Results (${result.agg_rows.length} groups)`
                            : result?.rows && result.rows.length > 0
                              ? `Event Stream (${result.rows.length} of ${result.matched_rows.toLocaleString()} matched)`
                              : 'Results'}
                    </span>
                </div>

                {result?.agg_rows && result.agg_rows.length > 0 ? (
                    <div data-component="data-table">
                        <div data-slot="scroll">
                            <table>
                                <thead>
                                    <tr>
                                        {(result.group_headers ?? []).map((h) => (
                                            <th key={h}>{h}</th>
                                        ))}
                                        {(result.agg_headers ?? []).map((h, idx) => (
                                            <th key={`${h}-${idx}`} style={{ textAlign: idx === 0 ? 'left' : 'right' }}>
                                                {h}
                                            </th>
                                        ))}
                                    </tr>
                                </thead>
                                <tbody>
                                    {result.agg_rows.map((row, rIdx) => {
                                        const firstVal = row.values[0] ?? row.row_count ?? 0;
                                        const pct = Math.min(100, (firstVal / maxAggFirstVal) * 100);
                                        return (
                                            <tr key={rIdx}>
                                                {(row.group_keys ?? []).map((gval, gi) => {
                                                    const col = result.group_headers?.[gi] ?? 'service';
                                                    return (
                                                        <td key={gi}>
                                                            <button
                                                                type="button"
                                                                data-slot="filter-link"
                                                                onClick={() => handleDrillDown(col, gval)}
                                                            >
                                                                {gval || '—'}
                                                            </button>
                                                        </td>
                                                    );
                                                })}
                                                {row.values.map((val, vi) => {
                                                    const hdr = result.agg_headers?.[vi] ?? '';
                                                    const isRate = hdr.toLowerCase().startsWith('rate');
                                                    const display = isRate ? `${val.toFixed(1)}%` : formatNumber(val);
                                                    if (vi === 0) {
                                                        return (
                                                            <td key={vi}>
                                                                <div data-slot="bar-cell">
                                                                    <span data-slot="num">{display}</span>
                                                                    <div data-slot="bar-track">
                                                                        <div
                                                                            data-slot="bar-fill"
                                                                            style={{ width: `${pct}%` }}
                                                                        />
                                                                    </div>
                                                                </div>
                                                            </td>
                                                        );
                                                    }
                                                    return (
                                                        <td key={vi} data-slot="num">
                                                            {display}
                                                        </td>
                                                    );
                                                })}
                                            </tr>
                                        );
                                    })}
                                </tbody>
                            </table>
                        </div>
                    </div>
                ) : result?.rows && result.rows.length > 0 ? (
                    <div data-component="data-table">
                        <div data-slot="scroll">
                            <table>
                                <thead>
                                    <tr>
                                        <th>Time</th>
                                        <th>Sev</th>
                                        <th>Kind</th>
                                        <th>Service</th>
                                        <th>Summary</th>
                                        <th style={{ textAlign: 'right' }}>Latency</th>
                                        <th>Trace</th>
                                    </tr>
                                </thead>
                                <tbody>
                                    {result.rows.map((row, idx) => {
                                        const attrs = parseAttrs(row.attrs);
                                        const sev = severityMeta(row.severity);
                                        const service = attrs['service'] ?? '—';
                                        const rawMetricVal = attrs['value'] ?? attrs['sum'];
                                        const metricValNum = rawMetricVal !== undefined ? Number(rawMetricVal) : NaN;
                                        const metricValStr = Number.isFinite(metricValNum)
                                            ? formatNumber(metricValNum)
                                            : (rawMetricVal ?? '');
                                        const summary =
                                            attrs['span.name'] ??
                                            attrs['body'] ??
                                            (attrs['metric.name']
                                                ? `${attrs['metric.name']} = ${metricValStr}`
                                                : row.attrs || '—');
                                        const latRaw = attrs['latency_ms'];
                                        const latNum = latRaw !== undefined ? Number(latRaw) : NaN;
                                        return (
                                            <tr
                                                key={`${row.timestamp_ns}-${row.span_id ?? idx}-${idx}`}
                                                data-clickable=""
                                                onClick={() => setSelectedRow(row)}
                                            >
                                                <td data-slot="ts">{formatTimestamp(row.timestamp_ns)}</td>
                                                <td>
                                                    <span data-component="badge" data-tone={sev.tone}>
                                                        {sev.label}
                                                    </span>
                                                </td>
                                                <td>
                                                    <span data-component="badge" data-tone={kindTone(row.kind)}>
                                                        {kindLabel(row.kind)}
                                                    </span>
                                                </td>
                                                <td>
                                                    <button
                                                        type="button"
                                                        data-slot="filter-link"
                                                        onClick={(e) => {
                                                            e.stopPropagation();
                                                            if (service !== '—') handleDrillDown('service', service);
                                                        }}
                                                    >
                                                        {service}
                                                    </button>
                                                </td>
                                                <td data-slot="msg" title={summary}>
                                                    {summary}
                                                </td>
                                                <td data-slot="num">
                                                    {Number.isFinite(latNum) ? formatDurationMs(latNum) : '—'}
                                                </td>
                                                <td>
                                                    {row.trace_id ? (
                                                        <button
                                                            type="button"
                                                            data-slot="trace-link"
                                                            onClick={(e) => {
                                                                e.stopPropagation();
                                                                if (row.trace_id) onOpenTrace(row.trace_id);
                                                            }}
                                                        >
                                                            {row.trace_id.slice(0, 10)}…
                                                        </button>
                                                    ) : (
                                                        <span data-slot="ts">—</span>
                                                    )}
                                                </td>
                                            </tr>
                                        );
                                    })}
                                </tbody>
                            </table>
                        </div>
                    </div>
                ) : (
                    <div data-component="empty-state">
                        <div data-slot="title">
                            {result && result.mode === 'count'
                                ? `${result.matched_rows.toLocaleString()} matching events`
                                : 'No events matched this query'}
                        </div>
                        <div data-slot="desc">
                            {!result || result.matched_rows === 0
                                ? 'Your cluster has no matching telemetry in this window yet. Seed realistic multi-service OTLP traces, correlated logs, and metrics in one click.'
                                : 'Append `| sort(ts, desc) | take(100)` or `| by(service) -> count(), p99(latency_ms)` to inspect rows or breakdowns.'}
                        </div>
                        {(!result || result.matched_rows === 0) && (
                            <button
                                type="button"
                                data-component="btn"
                                data-variant="primary"
                                disabled={seeding}
                                onClick={onSeedDemo}
                            >
                                <Sparkles size={13} />
                                <span>{seeding ? 'Seeding OTLP Traffic…' : 'Seed Demo Traces & Logs'}</span>
                            </button>
                        )}
                    </div>
                )}
            </section>

            <Sheet
                open={selectedRow !== null}
                onOpenChange={(open) => {
                    if (!open) setSelectedRow(null);
                }}
                title="Event Inspector"
                subtitle={selectedRow ? formatDateTime(selectedRow.timestamp_ns) : undefined}
                footer={
                    selectedRow?.trace_id ? (
                        <button
                            type="button"
                            data-component="btn"
                            data-variant="primary"
                            onClick={() => {
                                const tid = selectedRow.trace_id;
                                setSelectedRow(null);
                                if (tid) onOpenTrace(tid);
                            }}
                        >
                            Open Trace Waterfall
                        </button>
                    ) : undefined
                }
            >
                {selectedRow && (
                    <>
                        <div>
                            <div
                                style={{
                                    display: 'flex',
                                    gap: '8px',
                                    flexWrap: 'wrap',
                                    marginBottom: '12px',
                                }}
                            >
                                <span data-component="badge" data-tone={severityMeta(selectedRow.severity).tone}>
                                    {severityMeta(selectedRow.severity).label} ({selectedRow.severity})
                                </span>
                                <span data-component="badge" data-tone={kindTone(selectedRow.kind)}>
                                    {kindLabel(selectedRow.kind)}
                                </span>
                            </div>
                            <table data-component="kv-table">
                                <tbody>
                                    <tr>
                                        <th>timestamp_ns</th>
                                        <td>{selectedRow.timestamp_ns}</td>
                                    </tr>
                                    <tr>
                                        <th>shard_key</th>
                                        <td>{selectedRow.shard_key}</td>
                                    </tr>
                                    {selectedRow.trace_id && (
                                        <tr>
                                            <th>trace_id</th>
                                            <td>{selectedRow.trace_id}</td>
                                        </tr>
                                    )}
                                    {selectedRow.span_id && (
                                        <tr>
                                            <th>span_id</th>
                                            <td>{selectedRow.span_id}</td>
                                        </tr>
                                    )}
                                </tbody>
                            </table>
                        </div>
                        <div>
                            <div
                                style={{
                                    fontFamily: 'var(--font-mono)',
                                    fontSize: '11px',
                                    textTransform: 'uppercase',
                                    letterSpacing: '0.06em',
                                    color: 'var(--color-ink-faint)',
                                    marginBottom: '8px',
                                }}
                            >
                                Schema-less Attributes ({parsedSelectedAttrs.length})
                            </div>
                            <table data-component="kv-table">
                                <tbody>
                                    {parsedSelectedAttrs.map(([k, v]) => (
                                        <tr key={k}>
                                            <th>{k}</th>
                                            <td>{v}</td>
                                        </tr>
                                    ))}
                                </tbody>
                            </table>
                        </div>
                    </>
                )}
            </Sheet>
        </div>
    );
}
