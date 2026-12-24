import { ChevronDown, ChevronRight, RefreshCw, Search, Sparkles } from 'lucide-react';
import { useCallback, useEffect, useMemo, useRef, useState } from 'react';

import { Sheet } from '../components/ui/Sheet';
import {
    type EventRow,
    escapeKqlString,
    formatDateTime,
    formatDurationMs,
    formatTimestamp,
    parseAttrs,
    runKQL,
    serviceColor,
    severityMeta,
} from '../lib/api';

interface ParsedSpan {
    rowKey: string;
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
    totalSpans: number;
    totalLogs: number;
    orphanLogs: { row: EventRow; attrs: Record<string, string> }[];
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
        const spanId = row.span_id || `span-${idx}`;
        return {
            rowKey: `${spanId}-${idx}`,
            row,
            attrs,
            spanId,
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
        if (!byId.has(s.spanId)) {
            byId.set(s.spanId, s);
        }
    }

    let minStart = spans.length > 0 ? spans[0]!.startMs : 0;
    let maxEnd = minStart;
    for (const s of spans) {
        if (s.startMs < minStart) minStart = s.startMs;
        if (s.startMs + s.durationMs > maxEnd) maxEnd = s.startMs + s.durationMs;
    }

    const orphanLogs: { row: EventRow; attrs: Record<string, string> }[] = [];
    for (const lr of logRows) {
        const attrs = parseAttrs(lr.attrs);
        const target = (lr.span_id ? byId.get(lr.span_id) : undefined) ?? spans[0];
        if (target) {
            target.logs.push({
                row: lr,
                attrs,
                offsetMs: lr.timestamp_ns / 1e6 - minStart,
            });
        } else {
            orphanLogs.push({ row: lr, attrs });
        }
    }

    const childrenMap = new Map<string, ParsedSpan[]>();
    const roots: ParsedSpan[] = [];
    for (const s of spans) {
        const parent = s.parentSpanId ? byId.get(s.parentSpanId) : undefined;
        if (parent && parent.rowKey !== s.rowKey) {
            const list = childrenMap.get(parent.rowKey) ?? [];
            list.push(s);
            childrenMap.set(parent.rowKey, list);
        } else {
            roots.push(s);
        }
    }

    const visited = new Set<string>();
    const buildNode = (span: ParsedSpan, depth: number): TreeNode | null => {
        if (visited.has(span.rowKey)) return null;
        visited.add(span.rowKey);
        const kids = (childrenMap.get(span.rowKey) ?? [])
            .sort((a, b) => a.startMs - b.startMs)
            .map((c) => buildNode(c, depth + 1))
            .filter((n): n is TreeNode => n !== null);
        return { span, depth, children: kids };
    };

    const nodes: TreeNode[] = [];
    for (const r of roots) {
        const n = buildNode(r, 0);
        if (n) nodes.push(n);
    }
    // Promote any unvisited spans belonging to cycles so they remain visible.
    for (const s of spans) {
        if (!visited.has(s.rowKey)) {
            const n = buildNode(s, 0);
            if (n) nodes.push(n);
        }
    }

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
        totalSpans: spans.length,
        totalLogs: logRows.length,
        orphanLogs,
        errorCount,
    };
}

export function TracesView({
    activeTraceId,
    onSelectTrace,
    refreshNonce,
    readonly,
    onExploreService,
    onFilterSpan,
    onSeedDemo,
    seeding,
}: {
    activeTraceId: string;
    onSelectTrace: (traceId: string) => void;
    refreshNonce: number;
    readonly: boolean;
    onExploreService: (service: string) => void;
    onFilterSpan?: (spanId: string) => void;
    onSeedDemo: () => void;
    seeding: boolean;
}) {
    const [searchInput, setSearchInput] = useState(activeTraceId);
    const [recentTraces, setRecentTraces] = useState<TraceSummary[]>([]);
    const [traceRows, setTraceRows] = useState<EventRow[]>([]);
    const [traceMatchedRows, setTraceMatchedRows] = useState<number>(0);
    const [fetchMs, setFetchMs] = useState<number>(0);
    const [prunedStats, setPrunedStats] = useState<string>('');
    const [loadingList, setLoadingList] = useState(false);
    const [loadingTrace, setLoadingTrace] = useState(false);
    const [error, setError] = useState<string | null>(null);
    const [collapsed, setCollapsed] = useState<Set<string>>(new Set());
    const [selectedSpan, setSelectedSpan] = useState<ParsedSpan | null>(null);

    const activeTraceIdRef = useRef<string>(activeTraceId);
    const listAbortRef = useRef<AbortController | null>(null);
    const traceAbortRef = useRef<AbortController | null>(null);

    useEffect(() => {
        activeTraceIdRef.current = activeTraceId;
        setSearchInput(activeTraceId);
    }, [activeTraceId]);

    useEffect(() => {
        return () => {
            listAbortRef.current?.abort();
            traceAbortRef.current?.abort();
        };
    }, []);

    const loadRecentTraces = useCallback(async () => {
        listAbortRef.current?.abort();
        const ctrl = new AbortController();
        listAbortRef.current = ctrl;

        setLoadingList(true);
        try {
            const { data } = await runKQL('@all | kind == span | sort(ts, desc) | take(300)', undefined, ctrl.signal);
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
            if (!activeTraceIdRef.current && summaries.length > 0) {
                onSelectTrace(summaries[0]!.traceId);
            }
        } catch (err) {
            if (err instanceof DOMException && err.name === 'AbortError') return;
            setError(err instanceof Error ? err.message : String(err));
        } finally {
            setLoadingList(false);
        }
    }, [onSelectTrace]);

    const loadTrace = useCallback(async (tid: string) => {
        const clean = tid.trim().replace(/^0x/, '');
        if (!clean) return;
        if (!/^[0-9a-fA-F]{1,32}$/.test(clean)) {
            setError('Trace ID must be 1–32 hexadecimal characters.');
            setTraceRows([]);
            setTraceMatchedRows(0);
            setSelectedSpan(null);
            return;
        }

        traceAbortRef.current?.abort();
        const ctrl = new AbortController();
        traceAbortRef.current = ctrl;

        setLoadingTrace(true);
        setError(null);
        setCollapsed(new Set());
        setSelectedSpan(null);
        setTraceRows([]);
        setTraceMatchedRows(0);
        try {
            const escaped = escapeKqlString(clean);
            const { data, elapsedMs } = await runKQL(
                `@all | trace_id == "${escaped}" | sort(ts, asc) | take(1000)`,
                undefined,
                ctrl.signal,
            );
            setTraceRows(data.rows ?? []);
            setTraceMatchedRows(data.matched_rows);
            setFetchMs(elapsedMs);
            if (data.stats.granules_total > 0) {
                const pct = ((data.stats.granules_pruned / data.stats.granules_total) * 100).toFixed(1);
                setPrunedStats(`${pct}% granules pruned`);
            } else {
                setPrunedStats('memtable scan');
            }
        } catch (err) {
            if (err instanceof DOMException && err.name === 'AbortError') return;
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
            if (collapsed.has(node.span.rowKey)) return;
            for (const c of node.children) {
                walk(c);
            }
        };
        for (const root of tree.nodes) walk(root);
        return out;
    }, [tree.nodes, collapsed]);

    const toggleCollapse = (rowKey: string) => {
        setCollapsed((prev) => {
            const next = new Set(prev);
            if (next.has(rowKey)) next.delete(rowKey);
            else next.add(rowKey);
            return next;
        });
    };

    const handleSearchSubmit = (e: React.FormEvent) => {
        e.preventDefault();
        const tid = searchInput.trim();
        if (!tid) return;
        const clean = tid.replace(/^0x/, '');
        if (!/^[0-9a-fA-F]{1,32}$/.test(clean)) {
            setError('Trace ID must be 1–32 hexadecimal characters.');
            return;
        }
        onSelectTrace(clean);
        if (clean === activeTraceId) {
            void loadTrace(clean);
        }
    };

    const rootSpan = tree.nodes[0]?.span;
    const isTruncated = traceMatchedRows > traceRows.length;

    return (
        <div data-component="traces-view">
            <form data-component="trace-toolbar" onSubmit={handleSearchSubmit}>
                <div data-slot="search">
                    <Search size={14} data-slot="search-icon" />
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
                        <div data-component="empty-state" data-compact="">
                            <div data-slot="title">No traces yet</div>
                            <div data-slot="desc">
                                {readonly
                                    ? 'Ingest OTLP traces to explore parent→child waterfalls.'
                                    : 'Seed demo OTLP traces to explore parent→child waterfalls.'}
                            </div>
                            {!readonly && (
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
                            )}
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
                                        {tree.totalSpans} spans · {tree.totalLogs} correlated logs
                                    </span>
                                    {isTruncated && (
                                        <span data-component="badge" data-tone="warn">
                                            Showing {traceRows.length} of {traceMatchedRows.toLocaleString()} events
                                        </span>
                                    )}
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
                                    const barSide =
                                        leftPct + widthPct > 78 ? (leftPct > 18 ? 'left' : 'inside') : 'right';
                                    const color = s.isError ? 'var(--color-crimson)' : serviceColor(s.service);
                                    const isCollapsed = collapsed.has(s.rowKey);
                                    const indentDepth = Math.min(node.depth, 10);

                                    return (
                                        <div
                                            key={s.rowKey}
                                            data-slot="span-row"
                                            data-error={s.isError || undefined}
                                            data-selected={selectedSpan?.rowKey === s.rowKey || undefined}
                                            tabIndex={0}
                                            onClick={() => setSelectedSpan(s)}
                                            onKeyDown={(e) => {
                                                if (e.key === 'Enter' || e.key === ' ') {
                                                    e.preventDefault();
                                                    setSelectedSpan(s);
                                                }
                                            }}
                                        >
                                            <div
                                                data-slot="span-tree"
                                                style={{ paddingLeft: `${12 + indentDepth * 18}px` }}
                                            >
                                                {hasChildren ? (
                                                    <button
                                                        type="button"
                                                        data-slot="toggle"
                                                        onClick={(e) => {
                                                            e.stopPropagation();
                                                            toggleCollapse(s.rowKey);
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
                                                    <span data-slot="toggle-spacer" />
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
                                                <div data-slot="timeline-track">
                                                    <div
                                                        data-slot="bar"
                                                        data-error={s.isError || undefined}
                                                        style={{
                                                            left: `${leftPct}%`,
                                                            width: `${widthPct}%`,
                                                            background: color,
                                                        }}
                                                    >
                                                        <span data-slot="bar-dur" data-side={barSide}>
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
                                        </div>
                                    );
                                })}
                            </div>
                        </>
                    ) : tree.orphanLogs.length > 0 ? (
                        <div data-slot="orphan-card">
                            <div data-slot="trace-title">Correlated Logs ({tree.orphanLogs.length})</div>
                            <div data-slot="trace-id">
                                trace_id: {activeTraceId} (no span events found in this trace)
                            </div>
                            <div data-slot="log-list">
                                {tree.orphanLogs.map((lg, i) => {
                                    const sev = severityMeta(lg.row.severity);
                                    return (
                                        <div key={i} data-slot="log-item">
                                            <div data-slot="log-item-head">
                                                <span data-component="badge" data-tone={sev.tone}>
                                                    {sev.label}
                                                </span>
                                                <span data-slot="log-item-ts">
                                                    {formatTimestamp(lg.row.timestamp_ns)}
                                                </span>
                                            </div>
                                            <div>{lg.attrs['body'] ?? lg.row.attrs}</div>
                                        </div>
                                    );
                                })}
                            </div>
                        </div>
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
                        <div data-slot="badge-row">
                            {onFilterSpan && (
                                <button
                                    type="button"
                                    data-component="btn"
                                    onClick={() => {
                                        const sid = selectedSpan.spanId;
                                        setSelectedSpan(null);
                                        onFilterSpan(sid);
                                    }}
                                >
                                    Filter span_id in KQL
                                </button>
                            )}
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
                        </div>
                    ) : undefined
                }
            >
                {selectedSpan && (
                    <>
                        <div data-slot="badge-row">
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
                                    <td>
                                        {onFilterSpan ? (
                                            <button
                                                type="button"
                                                data-slot="filter-link"
                                                onClick={() => {
                                                    const sid = selectedSpan.spanId;
                                                    setSelectedSpan(null);
                                                    onFilterSpan(sid);
                                                }}
                                            >
                                                {selectedSpan.spanId}
                                            </button>
                                        ) : (
                                            selectedSpan.spanId
                                        )}
                                    </td>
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
                                <div data-slot="section-label">Correlated Logs ({selectedSpan.logs.length})</div>
                                <div data-slot="log-list">
                                    {selectedSpan.logs.map((lg, i) => {
                                        const sev = severityMeta(lg.row.severity);
                                        return (
                                            <div key={i} data-slot="log-item">
                                                <div data-slot="log-item-head">
                                                    <span data-component="badge" data-tone={sev.tone}>
                                                        {sev.label}
                                                    </span>
                                                    <span data-slot="log-item-ts">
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
