import { Pause, Play, Radio, Trash2 } from 'lucide-react';
import { useEffect, useMemo, useRef, useState } from 'react';

import { Sheet } from '../components/ui/Sheet';
import { type TailEvent, buildTailUrl, formatDateTime, formatTimestamp, severityMeta } from '../lib/api';

const MAX_TAIL_ROWS = 500;

type StreamState = 'live' | 'paused' | 'reconnecting';

function kindToneStr(kind: string): 'neutral' | 'info' | 'metric' | 'ok' {
    switch (kind) {
        case 'span':
            return 'info';
        case 'metric':
            return 'metric';
        case 'event':
            return 'ok';
        default:
            return 'neutral';
    }
}

export function TailView({
    onOpenTrace,
    onFilterSpan,
}: {
    onOpenTrace: (traceId: string) => void;
    onFilterSpan: (spanId: string) => void;
}) {
    const [events, setEvents] = useState<TailEvent[]>([]);
    const [paused, setPaused] = useState(false);
    const [streamState, setStreamState] = useState<StreamState>('reconnecting');
    const [service, setService] = useState('');
    const [kind, setKind] = useState('');
    const [minSev, setMinSev] = useState('0');
    const [traceId, setTraceId] = useState('');
    const [query, setQuery] = useState('');
    const [eps, setEps] = useState(0);
    const [selected, setSelected] = useState<TailEvent | null>(null);
    const countWindowRef = useRef<number>(0);

    const tailUrl = useMemo(
        () =>
            buildTailUrl({
                service,
                kind,
                min_sev: Number(minSev) || 0,
                trace_id: traceId,
                q: query,
            }),
        [service, kind, minSev, traceId, query],
    );

    useEffect(() => {
        const id = window.setInterval(() => {
            setEps(countWindowRef.current);
            countWindowRef.current = 0;
        }, 1000);
        return () => window.clearInterval(id);
    }, []);

    useEffect(() => {
        if (paused) {
            setStreamState('paused');
            return;
        }
        setStreamState('reconnecting');
        const es = new EventSource(tailUrl);

        es.onopen = () => {
            setStreamState('live');
        };
        es.addEventListener('ready', () => {
            setStreamState('live');
        });
        es.onerror = () => {
            setStreamState('reconnecting');
        };
        es.addEventListener('kiba', (msg) => {
            setStreamState('live');
            countWindowRef.current += 1;
            try {
                const ev = JSON.parse((msg as MessageEvent<string>).data) as TailEvent;
                setEvents((prev) => {
                    const next = [ev, ...prev];
                    return next.length > MAX_TAIL_ROWS ? next.slice(0, MAX_TAIL_ROWS) : next;
                });
            } catch {
                // Ignore malformed SSE frame.
            }
        });

        return () => {
            es.close();
        };
    }, [tailUrl, paused]);

    const parsedAttrs = useMemo(() => {
        if (!selected?.attrs) return [];
        return Object.entries(selected.attrs).sort(([a], [b]) => a.localeCompare(b));
    }, [selected]);

    return (
        <div data-component="explorer">
            <div data-component="query-bar">
                <div data-slot="tail-controls">
                    <span data-component="tail-status" data-state={streamState}>
                        <Radio size={12} />
                        <span>
                            {streamState === 'live' ? 'Live' : streamState === 'paused' ? 'Paused' : 'Reconnecting'}
                        </span>
                    </span>
                    <input
                        data-slot="tail-input"
                        value={service}
                        onChange={(e) => setService(e.target.value)}
                        placeholder="service…"
                        aria-label="Filter by service"
                    />
                    <select
                        data-slot="tail-input"
                        value={kind}
                        onChange={(e) => setKind(e.target.value)}
                        aria-label="Filter by kind"
                    >
                        <option value="">All kinds</option>
                        <option value="log">log</option>
                        <option value="span">span</option>
                        <option value="metric">metric</option>
                        <option value="event">event</option>
                    </select>
                    <select
                        data-slot="tail-input"
                        value={minSev}
                        onChange={(e) => setMinSev(e.target.value)}
                        aria-label="Filter by minimum severity"
                    >
                        <option value="0">Any sev</option>
                        <option value="9">INFO+ (9)</option>
                        <option value="13">WARN+ (13)</option>
                        <option value="17">ERROR+ (17)</option>
                        <option value="21">FATAL (21)</option>
                    </select>
                    <input
                        data-slot="tail-input"
                        value={query}
                        onChange={(e) => setQuery(e.target.value)}
                        placeholder="contains text…"
                        aria-label="Filter by text query"
                    />
                    <input
                        data-slot="tail-input"
                        value={traceId}
                        onChange={(e) => setTraceId(e.target.value)}
                        placeholder="trace_id…"
                        aria-label="Filter by trace_id"
                    />
                    <button
                        type="button"
                        data-component="btn"
                        data-variant={paused ? 'primary' : undefined}
                        onClick={() => setPaused((p) => !p)}
                    >
                        {paused ? <Play size={13} /> : <Pause size={13} />}
                        <span>{paused ? 'Resume' : 'Pause'}</span>
                    </button>
                    <button type="button" data-component="btn" onClick={() => setEvents([])}>
                        <Trash2 size={13} />
                        <span>Clear</span>
                    </button>
                </div>
            </div>

            <div data-component="telemetry-strip">
                <span data-slot="metric">
                    <span data-slot="label">Rate</span>
                    <span data-slot="val" data-tone="accent">
                        {eps} ev/s
                    </span>
                </span>
                <span data-slot="metric">
                    <span data-slot="label">Buffered</span>
                    <span data-slot="val">
                        {events.length}/{MAX_TAIL_ROWS}
                    </span>
                </span>
                <span data-slot="metric">
                    <span data-slot="label">Stream</span>
                    <span data-slot="val" data-tone="cyan">
                        {tailUrl}
                    </span>
                </span>
            </div>

            <section data-component="results-section">
                <div data-slot="head">
                    <span data-slot="title">Real-Time SSE Stream</span>
                </div>
                {events.length === 0 ? (
                    <div data-component="empty-state">
                        <div data-slot="title">{paused ? 'Stream paused' : 'Waiting for live telemetry events…'}</div>
                        <div data-slot="desc">
                            Ingest events via POST /v1/ingest, OTLP/HTTP (:8080), OTLP/gRPC (:4317), or click Seed Demo
                            to watch them stream in real time with zero polling.
                        </div>
                    </div>
                ) : (
                    <div data-component="data-table">
                        <div data-slot="scroll">
                            <table>
                                <thead>
                                    <tr>
                                        <th>Time</th>
                                        <th>Sev</th>
                                        <th>Kind</th>
                                        <th>Service</th>
                                        <th>Body</th>
                                        <th>Trace</th>
                                        <th>Span</th>
                                    </tr>
                                </thead>
                                <tbody>
                                    {events.map((ev, idx) => {
                                        const sev = severityMeta(ev.severity);
                                        const body = ev.body ?? (ev.attrs ? JSON.stringify(ev.attrs) : '—');
                                        return (
                                            <tr
                                                key={`${ev.timestamp_ns_str}-${ev.span_id ?? idx}-${idx}`}
                                                data-clickable=""
                                                tabIndex={0}
                                                onClick={() => setSelected(ev)}
                                                onKeyDown={(e) => {
                                                    if (e.key === 'Enter' || e.key === ' ') {
                                                        e.preventDefault();
                                                        setSelected(ev);
                                                    }
                                                }}
                                            >
                                                <td data-slot="ts">{formatTimestamp(ev.timestamp_ns)}</td>
                                                <td>
                                                    <span data-component="badge" data-tone={sev.tone}>
                                                        {sev.label}
                                                    </span>
                                                </td>
                                                <td>
                                                    <span data-component="badge" data-tone={kindToneStr(ev.kind)}>
                                                        {ev.kind}
                                                    </span>
                                                </td>
                                                <td>{ev.service || '—'}</td>
                                                <td data-slot="msg" title={body}>
                                                    {body}
                                                </td>
                                                <td>
                                                    {ev.trace_id ? (
                                                        <button
                                                            type="button"
                                                            data-slot="trace-link"
                                                            onClick={(e) => {
                                                                e.stopPropagation();
                                                                if (ev.trace_id) onOpenTrace(ev.trace_id);
                                                            }}
                                                        >
                                                            {ev.trace_id.slice(0, 10)}…
                                                        </button>
                                                    ) : (
                                                        <span data-slot="ts">—</span>
                                                    )}
                                                </td>
                                                <td>
                                                    {ev.span_id ? (
                                                        <button
                                                            type="button"
                                                            data-slot="filter-link"
                                                            onClick={(e) => {
                                                                e.stopPropagation();
                                                                if (ev.span_id) onFilterSpan(ev.span_id);
                                                            }}
                                                        >
                                                            {ev.span_id.slice(0, 8)}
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
                )}
            </section>

            <Sheet
                open={selected !== null}
                onOpenChange={(open) => {
                    if (!open) setSelected(null);
                }}
                title="Live Event Inspector"
                subtitle={selected ? formatDateTime(selected.timestamp_ns) : undefined}
                footer={
                    selected?.trace_id || selected?.span_id ? (
                        <div data-slot="badge-row">
                            {selected.span_id && (
                                <button
                                    type="button"
                                    data-component="btn"
                                    onClick={() => {
                                        const sid = selected.span_id;
                                        setSelected(null);
                                        if (sid) onFilterSpan(sid);
                                    }}
                                >
                                    Filter span_id in KQL
                                </button>
                            )}
                            {selected.trace_id && (
                                <button
                                    type="button"
                                    data-component="btn"
                                    data-variant="primary"
                                    onClick={() => {
                                        const tid = selected.trace_id;
                                        setSelected(null);
                                        if (tid) onOpenTrace(tid);
                                    }}
                                >
                                    Open Trace Waterfall
                                </button>
                            )}
                        </div>
                    ) : undefined
                }
            >
                {selected && (
                    <>
                        <div data-slot="badge-row">
                            <span data-component="badge" data-tone={severityMeta(selected.severity).tone}>
                                {severityMeta(selected.severity).label} ({selected.severity})
                            </span>
                            <span data-component="badge" data-tone={kindToneStr(selected.kind)}>
                                {selected.kind}
                            </span>
                        </div>
                        <table data-component="kv-table">
                            <tbody>
                                <tr>
                                    <th>timestamp_ns</th>
                                    <td>{selected.timestamp_ns_str}</td>
                                </tr>
                                {selected.service && (
                                    <tr>
                                        <th>service</th>
                                        <td>{selected.service}</td>
                                    </tr>
                                )}
                                {selected.trace_id && (
                                    <tr>
                                        <th>trace_id</th>
                                        <td>{selected.trace_id}</td>
                                    </tr>
                                )}
                                {selected.span_id && (
                                    <tr>
                                        <th>span_id</th>
                                        <td>{selected.span_id}</td>
                                    </tr>
                                )}
                            </tbody>
                        </table>
                        {parsedAttrs.length > 0 && (
                            <div>
                                <div data-slot="section-label">Schema-less Attributes ({parsedAttrs.length})</div>
                                <table data-component="kv-table">
                                    <tbody>
                                        {parsedAttrs.map(([k, v]) => (
                                            <tr key={k}>
                                                <th>{k}</th>
                                                <td>{typeof v === 'string' ? v : JSON.stringify(v)}</td>
                                            </tr>
                                        ))}
                                    </tbody>
                                </table>
                            </div>
                        )}
                    </>
                )}
            </Sheet>
        </div>
    );
}
