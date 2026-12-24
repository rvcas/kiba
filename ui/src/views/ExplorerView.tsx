import { Play, Sparkles } from 'lucide-react';
import { useCallback, useEffect, useMemo, useRef, useState } from 'react';

import { KqlEditor } from '../components/KqlEditor';
import { type BucketPoint, type MultiSeriesData, TimeSeriesChart } from '../components/TimeSeriesChart';
import { Sheet } from '../components/ui/Sheet';
import {
    type EventRow,
    type FieldSummary,
    type QueryResponse,
    type TimeWindow,
    bucketForWindow,
    escapeKqlString,
    extractFilterClause,
    extractRawWindow,
    fetchFields,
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
        id: 'svc-timeseries',
        label: 'Multi-Series P99',
        dsl: '@15m | by(service, 30s) -> p99(latency_ms)',
    },
    {
        id: 'regex-errors',
        label: 'Regex =~ Errors',
        dsl: '@15m | body =~ "timeout|refused|50[0-9]" | sort(ts, desc) | take(100)',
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
    readonly,
    onOpenTrace,
    onSeedDemo,
    seeding,
}: {
    dsl: string;
    onDslChange: (next: string) => void;
    timeWindow: TimeWindow;
    themeKey: string;
    refreshNonce: number;
    readonly: boolean;
    onOpenTrace: (traceId: string) => void;
    onSeedDemo: () => void;
    seeding: boolean;
}) {
    const [result, setResult] = useState<QueryResponse | null>(null);
    const [elapsedMs, setElapsedMs] = useState<number>(0);
    const [error, setError] = useState<string | null>(null);
    const [running, setRunning] = useState<boolean>(false);
    const [chartPoints, setChartPoints] = useState<BucketPoint[]>([]);
    const [fields, setFields] = useState<FieldSummary[]>([]);
    const [selectedRow, setSelectedRow] = useState<EventRow | null>(null);
    const abortRef = useRef<AbortController | null>(null);
    const reqSeqRef = useRef<number>(0);

    useEffect(() => {
        return () => {
            abortRef.current?.abort();
        };
    }, []);

    useEffect(() => {
        const ctrl = new AbortController();
        void fetchFields(ctrl.signal)
            .then((list) => setFields(list))
            .catch(() => {
                // Non-fatal: autocomplete still offers static KQL keywords/ops.
            });
        return () => ctrl.abort();
    }, [refreshNonce]);

    const execute = useCallback(
        async (queryText: string) => {
            const trimmed = queryText.trim();
            if (!trimmed) return;

            abortRef.current?.abort();
            const ctrl = new AbortController();
            abortRef.current = ctrl;
            const seq = ++reqSeqRef.current;

            setRunning(true);
            setError(null);

            const filterClause = extractFilterClause(trimmed);
            const chartWindow = extractRawWindow(trimmed) ?? timeWindow;
            const bucket = bucketForWindow(chartWindow);
            const chartDSL = filterClause
                ? `${chartWindow} | ${filterClause} | by(${bucket}) -> count(), rate(sev >= error), p99(latency_ms)`
                : `${chartWindow} | by(${bucket}) -> count(), rate(sev >= error), p99(latency_ms)`;

            try {
                const [mainRes, chartRes] = await Promise.all([
                    runKQL(trimmed, undefined, ctrl.signal),
                    runKQL(chartDSL, undefined, ctrl.signal).catch((e) => {
                        if (e instanceof DOMException && e.name === 'AbortError') throw e;
                        return null;
                    }),
                ]);

                if (seq !== reqSeqRef.current) return;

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
                if (err instanceof DOMException && err.name === 'AbortError') return;
                if (seq !== reqSeqRef.current) return;
                setError(err instanceof Error ? err.message : String(err));
            } finally {
                if (seq === reqSeqRef.current) {
                    setRunning(false);
                }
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
        const lc = col.toLowerCase();
        if (lc === 'bucket_ns' || lc === 'ts') return;
        const win = extractRawWindow(dsl) ?? timeWindow;
        let predicate: string;
        if (lc === 'sev') {
            const clean = val.trim();
            predicate = /^\d+$|^(trace|debug|info|warn|error|fatal)$/i.test(clean)
                ? `${col} == ${clean}`
                : `${col} == "${escapeKqlString(val)}"`;
        } else {
            predicate = `${col} == "${escapeKqlString(val)}"`;
        }
        const next = `${win} | ${predicate} | sort(ts, desc) | take(100)`;
        onDslChange(next);
        void execute(next);
    };

    const handleBrushRange = useCallback(
        (startNs: number, endNs: number) => {
            const win = `@[${startNs}..${endNs}]`;
            const trimmed = dsl.trim();
            const next = /^@(?:\[[^\]]*\]|[0-9a-zA-Z_]+)/.test(trimmed)
                ? trimmed.replace(/^@(?:\[[^\]]*\]|[0-9a-zA-Z_]+)/, win)
                : `${win} | ${trimmed}`;
            onDslChange(next);
            void execute(next);
        },
        [dsl, onDslChange, execute],
    );

    const handleInsertField = (name: string) => {
        const meta = fields.find((f) => f.name === name);
        const sample = meta?.samples?.[0];
        const pred =
            sample !== undefined
                ? `${name} == "${escapeKqlString(sample)}"`
                : meta?.types.includes('int64') || meta?.types.includes('float64')
                  ? `${name} > 0`
                  : `exists(${name})`;
        const win = extractRawWindow(dsl) ?? timeWindow;
        const next = `${win} | ${pred} | sort(ts, desc) | take(100)`;
        onDslChange(next);
        void execute(next);
    };

    const multiSeriesData = useMemo<MultiSeriesData | null>(() => {
        if (!result?.agg_rows?.length || !result.group_headers || result.group_headers.length !== 2) {
            return null;
        }
        const g0 = result.group_headers[0]!.toLowerCase();
        const g1 = result.group_headers[1]!.toLowerCase();
        const bucketIdx = g0 === 'bucket_ns' ? 0 : g1 === 'bucket_ns' ? 1 : -1;
        if (bucketIdx < 0) return null;
        const dimIdx = bucketIdx === 0 ? 1 : 0;
        const dimName = result.group_headers[dimIdx]!;
        const metricLabel = result.agg_headers?.[0] ?? 'value';

        const bucketSet = new Set<number>();
        const totals = new Map<string, number>();
        const matrix = new Map<string, Map<number, number>>();

        for (const row of result.agg_rows) {
            const rawB = row.group_keys?.[bucketIdx];
            const dimVal = row.group_keys?.[dimIdx] || 'unknown';
            if (!rawB) continue;
            const tsNS = Number(rawB);
            if (!Number.isFinite(tsNS) || tsNS <= 0) continue;
            const tsSec = Math.floor(tsNS / 1e9);
            const val = row.values[0] ?? row.row_count ?? 0;
            bucketSet.add(tsSec);
            totals.set(dimVal, (totals.get(dimVal) ?? 0) + val);
            let m = matrix.get(dimVal);
            if (!m) {
                m = new Map<number, number>();
                matrix.set(dimVal, m);
            }
            m.set(tsSec, val);
        }

        const xs = Array.from(bucketSet).sort((a, b) => a - b);
        if (xs.length === 0) return null;

        const topDims = Array.from(totals.entries())
            .sort((a, b) => b[1] - a[1])
            .slice(0, 8)
            .map(([label]) => label);

        return {
            title: `${metricLabel} by ${dimName} (top ${topDims.length})`,
            metricLabel,
            xs,
            series: topDims.map((label) => {
                const m = matrix.get(label);
                return {
                    label,
                    values: xs.map((x) => {
                        const v = m?.get(x);
                        return v !== undefined && Number.isFinite(v) ? v : null;
                    }),
                };
            }),
        };
    }, [result]);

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
                    <KqlEditor value={dsl} onChange={onDslChange} onSubmit={() => void execute(dsl)} fields={fields} />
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
                {fields.length > 0 && (
                    <div data-slot="fields-strip">
                        <span data-slot="preset-label">Fields</span>
                        {fields.slice(0, 14).map((f) => (
                            <button
                                key={f.name}
                                type="button"
                                data-slot="field-chip"
                                title={`${f.name} (${f.types.join(', ')}) · ${f.doc_count.toLocaleString()} docs`}
                                onClick={() => handleInsertField(f.name)}
                            >
                                <span>{f.name}</span>
                                <span data-slot="field-type">{f.types[0] ?? 'attr'}</span>
                            </button>
                        ))}
                    </div>
                )}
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

            <TimeSeriesChart
                points={chartPoints}
                multiSeries={multiSeriesData}
                themeKey={themeKey}
                onBrushRange={handleBrushRange}
            />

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

                {error && !result ? (
                    <div data-component="empty-state">
                        <div data-slot="title">Query failed</div>
                        <div data-slot="desc">{error}</div>
                    </div>
                ) : result?.agg_rows && result.agg_rows.length > 0 ? (
                    <div data-component="data-table">
                        <div data-slot="scroll">
                            <table>
                                <thead>
                                    <tr>
                                        {(result.group_headers ?? []).map((h) => (
                                            <th key={h}>{h}</th>
                                        ))}
                                        {(result.agg_headers ?? []).map((h, idx) => (
                                            <th key={`${h}-${idx}`} data-align={idx === 0 ? 'left' : 'right'}>
                                                {h}
                                            </th>
                                        ))}
                                    </tr>
                                </thead>
                                <tbody>
                                    {result.agg_rows.map((row, rIdx) => {
                                        const firstVal = row.values[0] ?? row.row_count ?? 0;
                                        const pct = Math.max(0, Math.min(100, (firstVal / maxAggFirstVal) * 100));
                                        return (
                                            <tr key={rIdx}>
                                                {(row.group_keys ?? []).map((gval, gi) => {
                                                    const col = result.group_headers?.[gi] ?? 'service';
                                                    const nonFilterable =
                                                        col.toLowerCase() === 'bucket_ns' || col.toLowerCase() === 'ts';
                                                    return (
                                                        <td key={gi}>
                                                            {nonFilterable ? (
                                                                <span data-slot="ts">{gval || '—'}</span>
                                                            ) : (
                                                                <button
                                                                    type="button"
                                                                    data-slot="filter-link"
                                                                    onClick={() => handleDrillDown(col, gval)}
                                                                >
                                                                    {gval || '—'}
                                                                </button>
                                                            )}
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
                                        <th data-align="right">Latency</th>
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
                                                key={`${row.timestamp_ns_str ?? row.timestamp_ns}-${row.span_id ?? idx}-${idx}`}
                                                data-clickable=""
                                                tabIndex={0}
                                                onClick={() => setSelectedRow(row)}
                                                onKeyDown={(e) => {
                                                    if (e.key === 'Enter' || e.key === ' ') {
                                                        e.preventDefault();
                                                        setSelectedRow(row);
                                                    }
                                                }}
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
                                ? readonly
                                    ? 'No matching telemetry was found in this window. Widen @window or adjust your KQL filter.'
                                    : 'Your cluster has no matching telemetry in this window yet. Seed realistic multi-service OTLP traces, correlated logs, and metrics in one click.'
                                : 'Append `| sort(ts, desc) | take(100)` or `| by(service) -> count(), p99(latency_ms)` to inspect rows or breakdowns.'}
                        </div>
                        {!readonly && (!result || result.matched_rows === 0) && (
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
                            <div data-slot="badge-row">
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
                                        <td>{selectedRow.timestamp_ns_str ?? String(selectedRow.timestamp_ns)}</td>
                                    </tr>
                                    <tr>
                                        <th>shard_key</th>
                                        <td>{selectedRow.shard_key_str ?? String(selectedRow.shard_key)}</td>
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
                                            <td>
                                                <button
                                                    type="button"
                                                    data-slot="filter-link"
                                                    onClick={() => {
                                                        const sid = selectedRow.span_id;
                                                        setSelectedRow(null);
                                                        if (sid) handleDrillDown('span_id', sid);
                                                    }}
                                                >
                                                    {selectedRow.span_id}
                                                </button>
                                            </td>
                                        </tr>
                                    )}
                                </tbody>
                            </table>
                        </div>
                        <div>
                            <div data-slot="section-label">Schema-less Attributes ({parsedSelectedAttrs.length})</div>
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
