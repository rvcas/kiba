import { ChevronDown, ChevronRight, RefreshCw, Search, Sparkles } from 'lucide-react';
import { useCallback, useEffect, useMemo, useState } from 'react';

import { Sheet } from '../components/ui/Sheet';
import {
    type EventRow,
    formatDateTime,
    formatDurationMs,
    formatTimestamp,
    parseAttrs,
    runKQL,
    serviceColor,
    severityMeta,
} from '../lib/api';

interface ParsedSpan {
    row: EventRow;
    attrs: Record<string, string>;
    spanId: string;
    parentSpanId: string;
    service: string;
    name: string;
    startMs: number;
    durationMs: number;
    isError: boolean;
    logs: { row: EventRow; attrs: Record<string, string>; offsetMs: number }[];
}

interface TreeNode {
    span: ParsedSpan;
    depth: number;
    children: TreeNode[];
}

interface TraceSummary {
    traceId: string;
    rootService: string;
    rootOp: string;
    spanCount: number;
    serviceCount: number;
    durationMs: number;
    startNS: number;
    hasError: boolean;
}

function buildSpanTree(rows: EventRow[]): {
    nodes: TreeNode[];
    totalStartMs: number;
    totalDurationMs: number;
    services: string[];
    totalLogs: number;
    errorCount: number;
} {
    const spanRows: EventRow[] = [];
    const logRows: EventRow[] = [];

    for (const r of rows) {
        if (r.kind === 2) {
            spanRows.push(r);
        } else {
            logRows.push(r);
        }
    }

    const spans: ParsedSpan[] = spanRows.map((row, idx) => {
        const attrs = parseAttrs(row.attrs);
        const startMs = row.timestamp_ns / 1e6;
        const lat = Number(attrs['latency_ms']);
        const durationMs = Number.isFinite(lat) && lat >= 0 ? lat : 1;
        const isError = row.severity >= 17 || attrs['status.code']?.toUpperCase() === 'ERROR';
        return {
            row,
            attrs,
            spanId: row.span_id || `span-${idx}`,
            parentSpanId: attrs['parent_span_id'] ?? '',
            service: attrs['service'] ?? 'unknown',
            name: attrs['span.name'] ?? 'unnamed-span',
            startMs,
            durationMs,
            isError,
            logs: [],
        };
    });

    spans.sort((a, b) => a.startMs - b.startMs);

    const byId = new Map<string, ParsedSpan>();
    for (const s of spans) {
        byId.set(s.spanId, s);
    }

    let minStart = spans.length > 0 ? spans[0]!.startMs : 0;
    let maxEnd = minStart;
    for (const s of spans) {
        if (s.startMs < minStart) minStart = s.startMs;
        if (s.startMs + s.durationMs > maxEnd) maxEnd = s.startMs + s.durationMs;
    }

    // Attach correlated logs to their parent span (or first span as fallback).
    for (const lr of logRows) {
        const attrs = parseAttrs(lr.attrs);
        const target = (lr.span_id ? byId.get(lr.span_id) : undefined) ?? spans[0];
        if (target) {
            target.logs.push({
                row: lr,
                attrs,
                offsetMs: lr.timestamp_ns / 1e6 - minStart,
            });
        }
    }

    const childrenMap = new Map<string, ParsedSpan[]>();
    const roots: ParsedSpan[] = [];
    for (const s of spans) {
        if (s.parentSpanId && byId.has(s.parentSpanId) && s.parentSpanId !== s.spanId) {
            const list = childrenMap.get(s.parentSpanId) ?? [];
            list.push(s);
            childrenMap.set(s.parentSpanId, list);
        } else {
            roots.push(s);
        }
    }

    const buildNode = (span: ParsedSpan, depth: number): TreeNode => {
        const kids = (childrenMap.get(span.spanId) ?? [])
            .sort((a, b) => a.startMs - b.startMs)
            .map((c) => buildNode(c, depth + 1));
        return { span, depth, children: kids };
    };

    const nodes = roots.map((r) => buildNode(r, 0));
    const serviceSet = new Set<string>();
    let errorCount = 0;
    for (const s of spans) {
        serviceSet.add(s.service);
        if (s.isError) errorCount++;
    }

    return {
        nodes,
        totalStartMs: minStart,
        totalDurationMs: Math.max(0.5, maxEnd - minStart),
        services: Array.from(serviceSet),
        totalLogs: logRows.length,
        errorCount,
    };
}

export function TracesView({
    activeTraceId,
    onSelectTrace,
    refreshNonce,
    onExploreService,
    onSeedDemo,
    seeding,
}: {
    activeTraceId: string;
    onSelectTrace: (traceId: string) => void;
    refreshNonce: number;
    onExploreService: (service: string) => void;
    onSeedDemo: () => void;
    seeding: boolean;
}) {
    const [searchInput, setSearchInput] = useState(activeTraceId);
    const [recentTraces, setRecentTraces] = useState<TraceSummary[]>([]);
    const [traceRows, setTraceRows] = useState<EventRow[]>([]);
    const [fetchMs, setFetchMs] = useState<number>(0);
    const [prunedStats, setPrunedStats] = useState<string>('');
    const [loadingList, setLoadingList] = useState(false);
    const [loadingTrace, setLoadingTrace] = useState(false);
    const [error, setError] = useState<string | null>(null);
    const [collapsed, setCollapsed] = useState<Set<string>>(new Set());
    const [selectedSpan, setSelectedSpan] = useState<ParsedSpan | null>(null);

    useEffect(() => {
        setSearchInput(activeTraceId);
    }, [activeTraceId]);

    const loadRecentTraces = useCallback(async () => {
        setLoadingList(true);
        try {
            const { data } = await runKQL('@all | kind == span | sort(ts, desc) | take(300)');
            const grouped = new Map<string, EventRow[]>();
            for (const row of data.rows ?? []) {
                if (!row.trace_id) continue;
                const list = grouped.get(row.trace_id) ?? [];
                list.push(row);
                grouped.set(row.trace_id, list);
            }

            const summaries: TraceSummary[] = [];
            for (const [tid, rows] of grouped) {
                let minStart = Infinity;
                let maxEnd = 0;
                let rootRow = rows[0]!;
                let hasError = false;
                const svcs = new Set<string>();

                for (const r of rows) {
                    const a = parseAttrs(r.attrs);
                    const svc = a['service'] ?? 'unknown';
                    svcs.add(svc);
                    const startMs = r.timestamp_ns / 1e6;
                    const lat = Number(a['latency_ms']);
                    const endMs = startMs + (Number.isFinite(lat) ? lat : 1);
                    if (startMs < minStart) minStart = startMs;
                    if (endMs > maxEnd) maxEnd = endMs;
                    if (!a['parent_span_id']) rootRow = r;
                    if (r.severity >= 17 || a['status.code']?.toUpperCase() === 'ERROR') hasError = true;
                }

                const rootAttrs = parseAttrs(rootRow.attrs);
                summaries.push({
                    traceId: tid,
                    rootService: rootAttrs['service'] ?? 'unknown',
                    rootOp: rootAttrs['span.name'] ?? 'trace',
                    spanCount: rows.length,
                    serviceCount: svcs.size,
                    durationMs: Math.max(0.1, maxEnd - minStart),
                    startNS: Math.round(minStart * 1e6),
                    hasError,
                });
            }

            summaries.sort((a, b) => b.startNS - a.startNS);
            setRecentTraces(summaries);
            if (!activeTraceId && summaries.length > 0) {
                onSelectTrace(summaries[0]!.traceId);
            }
        } catch (err) {
            setError(err instanceof Error ? err.message : String(err));
        } finally {
            setLoadingList(false);
        }
    }, [activeTraceId, onSelectTrace]);

    const loadTrace = useCallback(async (tid: string) => {
        const clean = tid.trim().replace(/^0x/, '');
        if (!clean) return;
        setLoadingTrace(true);
        setError(null);
        setCollapsed(new Set());
        try {
            const { data, elapsedMs } = await runKQL(`@all | trace_id == "${clean}" | sort(ts, asc) | take(1000)`);
            setTraceRows(data.rows ?? []);
            setFetchMs(elapsedMs);
            if (data.stats.granules_total > 0) {
                const pct = ((data.stats.granules_pruned / data.stats.granules_total) * 100).toFixed(1);
                setPrunedStats(`${pct}% granules pruned`);
            } else {
                setPrunedStats('memtable scan');
            }
        } catch (err) {
            setError(err instanceof Error ? err.message : String(err));
        } finally {
            setLoadingTrace(false);
        }
    }, []);

    useEffect(() => {
        void loadRecentTraces();
    }, [loadRecentTraces, refreshNonce]);

    useEffect(() => {
        if (activeTraceId) {
            void loadTrace(activeTraceId);
        }
    }, [activeTraceId, loadTrace, refreshNonce]);

    const tree = useMemo(() => buildSpanTree(traceRows), [traceRows]);

    const flatVisible = useMemo(() => {
        const out: { node: TreeNode; hasChildren: boolean }[] = [];
        const walk = (node: TreeNode) => {
            out.push({ node, hasChildren: node.children.length > 0 });
            if (collapsed.has(node.span.spanId)) return;
            for (const c of node.children) {
                walk(c);
            }
        };
        for (const root of tree.nodes) walk(root);
        return out;
    }, [tree.nodes, collapsed]);

    const toggleCollapse = (spanId: string) => {
        setCollapsed((prev) => {
            const next = new Set(prev);
            if (next.has(spanId)) next.delete(spanId);
            else next.add(spanId);
            return next;
        });
    };

    const handleSearchSubmit = (e: React.FormEvent) => {
        e.preventDefault();
        const tid = searchInput.trim();
        if (tid) {
            onSelectTrace(tid);
            void loadTrace(tid);
        }
    };

    const rootSpan = tree.nodes[0]?.span;

    return (
        <div data-component="traces-view">
            <form data-component="trace-toolbar" onSubmit={handleSearchSubmit}>
                <div data-slot="search">
                    <Search size={14} style={{ color: 'var(--color-ink-faint)' }} />
                    <input
                        value={searchInput}
                        onChange={(e) => setSearchInput(e.target.value)}
                        placeholder="Paste 32-hex trace_id for Bloom-pruned waterfall lookup…"
                        aria-label="Trace ID"
                    />
                </div>
                <button type="submit" data-component="btn" data-variant="primary" disabled={loadingTrace}>
                    <span>{loadingTrace ? 'Fetching…' : 'Inspect Trace'}</span>
                </button>
                <button
                    type="button"
                    data-component="btn"
                    disabled={loadingList}
                    onClick={() => void loadRecentTraces()}
                >
                    <RefreshCw size={13} />
                    <span>Refresh</span>
                </button>
            </form>

            <div data-component="trace-layout">
                <aside data-component="trace-list">
                    <div data-slot="section-head">
                        <span>Recent Traces</span>
                        <span>{recentTraces.length}</span>
                    </div>
                    {recentTraces.length === 0 ? (
                        <div data-component="empty-state" style={{ padding: '24px 16px' }}>
                            <div data-slot="title">No traces yet</div>
                            <div data-slot="desc">Seed demo OTLP traces to explore parent→child waterfalls.</div>
                            <button
                                type="button"
                                data-component="btn"
                                data-variant="primary"
                                disabled={seeding}
                                onClick={onSeedDemo}
                            >
                                <Sparkles size={13} />
                                <span>{seeding ? 'Seeding…' : 'Seed Demo'}</span>
                            </button>
                        </div>
                    ) : (
                        recentTraces.map((tr) => (
                            <button
                                key={tr.traceId}
                                type="button"
                                data-slot="card"
                                data-active={tr.traceId === activeTraceId || undefined}
                                data-error={tr.hasError || undefined}
                                onClick={() => onSelectTrace(tr.traceId)}
                            >
                                <div data-slot="card-top">
                                    <span data-slot="op">{tr.rootOp}</span>
                                    <span data-slot="dur">{formatDurationMs(tr.durationMs)}</span>
                                </div>
                                <div data-slot="meta">
                                    <span>{tr.rootService}</span>
                                    <span>
                                        {tr.spanCount} spans · {tr.serviceCount} svcs
                                    </span>
                                </div>
                                <div data-slot="meta">
                                    <span>{tr.traceId.slice(0, 12)}…</span>
                                    <span>{formatTimestamp(tr.startNS)}</span>
                                </div>
                            </button>
                        ))
                    )}
                </aside>

                <div data-component="waterfall">
                    {error && (
                        <div data-component="toast" data-tone="error">
                            <span data-slot="title">{error}</span>
                        </div>
                    )}

                    {flatVisible.length > 0 ? (
                        <>
                            <div data-slot="summary">
                                <div>
                                    <div data-slot="trace-title">
                                        {rootSpan ? `${rootSpan.service} · ${rootSpan.name}` : 'Distributed Trace'}
                                    </div>
                                    <div data-slot="trace-id">trace_id: {activeTraceId}</div>
                                </div>
                                <div data-slot="stats">
                                    <span data-component="badge" data-tone="info">
                                        {formatDurationMs(tree.totalDurationMs)}
                                    </span>
                                    <span data-component="badge" data-tone="neutral">
                                        {flatVisible.length} spans · {tree.totalLogs} correlated logs
                                    </span>
                                    {tree.errorCount > 0 && (
                                        <span data-component="badge" data-tone="error">
                                            {tree.errorCount} error spans
                                        </span>
                                    )}
                                    <span data-component="badge" data-tone="ok">
                                        {formatDurationMs(fetchMs)} · {prunedStats}
                                    </span>
                                </div>
                            </div>

                            <div data-slot="service-pills">
                                {tree.services.map((svc) => (
                                    <span key={svc} data-slot="service-pill">
                                        <span data-slot="service-dot" style={{ background: serviceColor(svc) }} />
                                        {svc}
                                    </span>
                                ))}
                            </div>

                            <div data-slot="board">
                                <div data-slot="ruler">
                                    <div data-slot="ruler-left">Service &amp; Span Hierarchy</div>
                                    <div data-slot="ruler-ticks">
                                        <span>0ms</span>
                                        <span>{formatDurationMs(tree.totalDurationMs * 0.25)}</span>
                                        <span>{formatDurationMs(tree.totalDurationMs * 0.5)}</span>
                                        <span>{formatDurationMs(tree.totalDurationMs * 0.75)}</span>
                                        <span>{formatDurationMs(tree.totalDurationMs)}</span>
                                    </div>
                                </div>

                                {flatVisible.map(({ node, hasChildren }) => {
                                    const s = node.span;
                                    const leftPct = Math.max(
                                        0,
                                        Math.min(99, ((s.startMs - tree.totalStartMs) / tree.totalDurationMs) * 100),
                                    );
                                    const widthPct = Math.max(
                                        0.7,
                                        Math.min(100 - leftPct, (s.durationMs / tree.totalDurationMs) * 100),
                                    );
                                    const labelOnLeft = leftPct + widthPct > 78;
                                    const color = s.isError ? 'var(--color-crimson)' : serviceColor(s.service);
                                    const isCollapsed = collapsed.has(s.spanId);

                                    return (
                                        <div
                                            key={s.spanId}
                                            data-slot="span-row"
                                            data-error={s.isError || undefined}
                                            data-selected={selectedSpan?.spanId === s.spanId || undefined}
                                            onClick={() => setSelectedSpan(s)}
                                        >
                                            <div
                                                data-slot="span-tree"
                                                style={{ paddingLeft: `${12 + node.depth * 18}px` }}
                                            >
                                                {hasChildren ? (
                                                    <button
                                                        type="button"
                                                        data-slot="toggle"
                                                        onClick={(e) => {
                                                            e.stopPropagation();
                                                            toggleCollapse(s.spanId);
                                                        }}
                                                        aria-label={
                                                            isCollapsed ? 'Expand child spans' : 'Collapse child spans'
                                                        }
                                                    >
                                                        {isCollapsed ? (
                                                            <ChevronRight size={13} />
                                                        ) : (
                                                            <ChevronDown size={13} />
                                                        )}
                                                    </button>
                                                ) : (
                                                    <span style={{ width: '18px', flexShrink: 0 }} />
                                                )}
                                                <span data-slot="service-dot" style={{ background: color }} />
                                                <div data-slot="span-label">
                                                    <span data-slot="span-svc">{s.service}</span>
                                                    <span data-slot="span-op" title={s.name}>
                                                        {s.name}
                                                    </span>
                                                </div>
                                            </div>
                                            <div data-slot="timeline">
                                                <div
                                                    data-slot="bar"
                                                    data-error={s.isError || undefined}
                                                    style={{
                                                        left: `${leftPct}%`,
                                                        width: `${widthPct}%`,
                                                        background: color,
                                                    }}
                                                >
                                                    <span data-slot="bar-dur" data-inside={labelOnLeft || undefined}>
                                                        {formatDurationMs(s.durationMs)}
                                                    </span>
                                                </div>
                                                {s.logs.map((lg, li) => {
                                                    const logPct = Math.max(
                                                        0.5,
                                                        Math.min(99.5, (lg.offsetMs / tree.totalDurationMs) * 100),
                                                    );
                                                    const sev = severityMeta(lg.row.severity);
                                                    return (
                                                        <span
                                                            key={li}
                                                            data-slot="log-diamond"
                                                            data-tone={sev.tone}
                                                            style={{ left: `${logPct}%` }}
                                                            title={`[${sev.label}] ${lg.attrs['body'] ?? lg.row.attrs}`}
                                                        />
                                                    );
                                                })}
                                            </div>
                                        </div>
                                    );
                                })}
                            </div>
                        </>
                    ) : (
                        <div data-component="empty-state">
                            <div data-slot="title">Select a trace to render its waterfall</div>
                            <div data-slot="desc">
                                Click any trace on the left or any trace_id badge in the KQL Explorer. Kiba uses its
                                per-granule Split-Block Bloom filter to assemble distributed spans and correlated logs
                                in microseconds.
                            </div>
                        </div>
                    )}
                </div>
            </div>

            <Sheet
                open={selectedSpan !== null}
                onOpenChange={(open) => {
                    if (!open) setSelectedSpan(null);
                }}
                title={selectedSpan ? selectedSpan.name : 'Span Detail'}
                subtitle={selectedSpan ? `${selectedSpan.service} · span_id ${selectedSpan.spanId}` : undefined}
                footer={
                    selectedSpan ? (
                        <button
                            type="button"
                            data-component="btn"
                            data-variant="primary"
                            onClick={() => {
                                const svc = selectedSpan.service;
                                setSelectedSpan(null);
                                onExploreService(svc);
                            }}
                        >
                            Query {selectedSpan.service} in KQL
                        </button>
                    ) : undefined
                }
            >
                {selectedSpan && (
                    <>
                        <div style={{ display: 'flex', gap: '8px', flexWrap: 'wrap' }}>
                            <span data-component="badge" data-tone={selectedSpan.isError ? 'error' : 'ok'}>
                                {selectedSpan.isError ? 'ERROR' : 'OK'}
                            </span>
                            <span data-component="badge" data-tone="info">
                                {formatDurationMs(selectedSpan.durationMs)}
                            </span>
                            <span data-component="badge" data-tone="neutral">
                                +{formatDurationMs(Math.max(0, selectedSpan.startMs - tree.totalStartMs))} offset
                            </span>
                        </div>

                        <table data-component="kv-table">
                            <tbody>
                                <tr>
                                    <th>start</th>
                                    <td>{formatDateTime(selectedSpan.row.timestamp_ns)}</td>
                                </tr>
                                <tr>
                                    <th>trace_id</th>
                                    <td>{selectedSpan.row.trace_id}</td>
                                </tr>
                                <tr>
                                    <th>span_id</th>
                                    <td>{selectedSpan.spanId}</td>
                                </tr>
                                {selectedSpan.parentSpanId && (
                                    <tr>
                                        <th>parent_span_id</th>
                                        <td>{selectedSpan.parentSpanId}</td>
                                    </tr>
                                )}
                                {Object.entries(selectedSpan.attrs)
                                    .filter(([k]) => k !== 'parent_span_id')
                                    .sort(([a], [b]) => a.localeCompare(b))
                                    .map(([k, v]) => (
                                        <tr key={k}>
                                            <th>{k}</th>
                                            <td>{v}</td>
                                        </tr>
                                    ))}
                            </tbody>
                        </table>

                        {selectedSpan.logs.length > 0 && (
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
                                    Correlated Logs ({selectedSpan.logs.length})
                                </div>
                                <div style={{ display: 'flex', flexDirection: 'column', gap: '8px' }}>
                                    {selectedSpan.logs.map((lg, i) => {
                                        const sev = severityMeta(lg.row.severity);
                                        return (
                                            <div
                                                key={i}
                                                style={{
                                                    padding: '10px 12px',
                                                    border: '1px solid var(--color-rule)',
                                                    borderRadius: 'var(--radius-md)',
                                                    background: 'var(--color-canvas)',
                                                    fontFamily: 'var(--font-mono)',
                                                    fontSize: '12px',
                                                }}
                                            >
                                                <div
                                                    style={{
                                                        display: 'flex',
                                                        justifyContent: 'space-between',
                                                        marginBottom: '4px',
                                                    }}
                                                >
                                                    <span data-component="badge" data-tone={sev.tone}>
                                                        {sev.label}
                                                    </span>
                                                    <span style={{ color: 'var(--color-ink-muted)', fontSize: '11px' }}>
                                                        +{formatDurationMs(Math.max(0, lg.offsetMs))}
                                                    </span>
                                                </div>
                                                <div>{lg.attrs['body'] ?? lg.row.attrs}</div>
                                            </div>
                                        );
                                    })}
                                </div>
                            </div>
                        )}
                    </>
                )}
            </Sheet>
        </div>
    );
}
