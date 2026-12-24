import { useEffect, useRef, useState } from 'react';
import uPlot from 'uplot';

export interface BucketPoint {
    tsSec: number;
    count: number;
    errors: number;
    p99Ms: number | null;
}

export interface MultiSeriesData {
    title: string;
    metricLabel: string;
    xs: number[];
    series: { label: string; values: (number | null)[] }[];
}

interface TooltipItem {
    label: string;
    value: string;
    color: string;
}

interface TooltipState {
    x: number;
    y: number;
    flipLeft: boolean;
    timeLabel: string;
    items: TooltipItem[];
}

function readVar(name: string, fallback: string): string {
    const val = getComputedStyle(document.documentElement).getPropertyValue(name).trim();
    return val || fallback;
}

function formatBucketTime(tsSec: number): string {
    return new Date(tsSec * 1000).toLocaleTimeString([], {
        hour12: false,
        hour: '2-digit',
        minute: '2-digit',
        second: '2-digit',
    });
}

const CHART_HINT = 'Drag to zoom @[start..end]';

export function TimeSeriesChart({
    points,
    multiSeries,
    themeKey,
    onBrushRange,
}: {
    points: BucketPoint[];
    multiSeries?: MultiSeriesData | null;
    themeKey: string;
    onBrushRange?: (startNs: number, endNs: number) => void;
}) {
    const wrapRef = useRef<HTMLDivElement | null>(null);
    const plotRef = useRef<uPlot | null>(null);
    const roRef = useRef<ResizeObserver | null>(null);
    const pointsRef = useRef<BucketPoint[]>(points);
    const multiRef = useRef<MultiSeriesData | null | undefined>(multiSeries);
    const themeRef = useRef<string>(themeKey);
    const modeKeyRef = useRef<string>('');
    const onBrushRef = useRef<((startNs: number, endNs: number) => void) | undefined>(onBrushRange);
    const [tooltip, setTooltip] = useState<TooltipState | null>(null);

    useEffect(() => {
        onBrushRef.current = onBrushRange;
    }, [onBrushRange]);

    const isMulti = Boolean(multiSeries && multiSeries.xs.length > 0 && multiSeries.series.length > 0);
    const seriesSig = isMulti
        ? `multi:${multiSeries!.series.map((s) => s.label).join(',')}:${multiSeries!.metricLabel}`
        : 'single';

    useEffect(() => {
        pointsRef.current = points;
        multiRef.current = multiSeries;
        setTooltip(null);

        const host = wrapRef.current;
        if (!host) return;

        const hasData = isMulti ? (multiSeries?.xs.length ?? 0) > 0 : points.length > 0;
        if (!hasData) {
            if (roRef.current) {
                roRef.current.disconnect();
                roRef.current = null;
            }
            if (plotRef.current) {
                plotRef.current.destroy();
                plotRef.current = null;
            }
            modeKeyRef.current = '';
            return;
        }

        const data: uPlot.AlignedData = isMulti
            ? [multiSeries!.xs, ...multiSeries!.series.map((s) => s.values)]
            : [
                  points.map((p) => p.tsSec),
                  points.map((p) => p.count),
                  points.map((p) => p.errors),
                  points.map((p) => p.p99Ms),
              ];

        if (plotRef.current && themeRef.current === themeKey && modeKeyRef.current === seriesSig) {
            plotRef.current.setData(data);
            return;
        }

        if (roRef.current) {
            roRef.current.disconnect();
            roRef.current = null;
        }
        if (plotRef.current) {
            plotRef.current.destroy();
            plotRef.current = null;
        }
        themeRef.current = themeKey;
        modeKeyRef.current = seriesSig;

        const rule = readVar('--kiba-rule', '#334155');
        const muted = readVar('--kiba-ink-muted', '#94a3b8');
        const width = Math.max(320, host.clientWidth - 24);

        const computeCoords = (u: uPlot): { x: number; y: number; flipLeft: boolean } | null => {
            const left = u.cursor.left;
            if (left === undefined || left < 0) return null;
            const hostEl = wrapRef.current;
            if (!hostEl) return null;
            const overRect = u.over.getBoundingClientRect();
            const hostRect = hostEl.getBoundingClientRect();
            const x = overRect.left - hostRect.left + left;
            const rawY = overRect.top - hostRect.top + (u.cursor.top ?? overRect.height / 2);
            const y = Math.max(28, Math.min(hostRect.height - 28, rawY));
            return { x, y, flipLeft: x > hostRect.width * 0.6 };
        };

        const setSelectHook = (u: uPlot) => {
            setTooltip(null);
            if (u.select.width < 4) return;
            const x0 = u.posToVal(u.select.left, 'x');
            const x1 = u.posToVal(u.select.left + u.select.width, 'x');
            u.setSelect({ left: 0, width: 0, top: 0, height: 0 }, false);
            if (!Number.isFinite(x0) || !Number.isFinite(x1) || x1 <= x0) return;
            onBrushRef.current?.(Math.round(x0 * 1e9), Math.round(x1 * 1e9));
        };

        let opts: uPlot.Options;
        if (isMulti && multiSeries) {
            const palette = [
                readVar('--kiba-svc-1', '#25d396'),
                readVar('--kiba-svc-2', '#38bdf8'),
                readVar('--kiba-svc-3', '#a78bfa'),
                readVar('--kiba-svc-4', '#fbbf24'),
                readVar('--kiba-svc-5', '#f472b6'),
                readVar('--kiba-svc-6', '#2dd4bf'),
                readVar('--kiba-svc-7', '#fb923c'),
                readVar('--kiba-svc-8', '#818cf8'),
            ];
            opts = {
                width,
                height: 176,
                padding: [10, 12, 0, 14],
                legend: { show: false },
                cursor: {
                    drag: { x: true, y: false, setScale: false },
                    points: { size: 6 },
                },
                scales: {
                    x: { time: true },
                    y: { auto: true, range: (_u, _min, max) => [0, Math.max(1, max * 1.15)] },
                },
                axes: [
                    {
                        stroke: muted,
                        grid: { stroke: rule, width: 1, dash: [2, 4] },
                        ticks: { stroke: rule, width: 1 },
                        font: '11px "Geist Mono Variable", ui-monospace, monospace',
                    },
                    {
                        scale: 'y',
                        stroke: muted,
                        grid: { stroke: rule, width: 1, dash: [2, 4] },
                        ticks: { show: false },
                        size: 54,
                        font: '11px "Geist Mono Variable", ui-monospace, monospace',
                    },
                ],
                series: [
                    {},
                    ...multiSeries.series.map((s, idx) => ({
                        label: s.label,
                        scale: 'y',
                        stroke: palette[idx % palette.length],
                        width: 2,
                        spanGaps: true,
                    })),
                ],
                hooks: {
                    setSelect: [setSelectHook],
                    setCursor: [
                        (u) => {
                            const idx = u.cursor.idx;
                            const ms = multiRef.current;
                            if (idx === null || idx === undefined || u.select.width > 0 || !ms) {
                                setTooltip(null);
                                return;
                            }
                            const tsSec = ms.xs[idx];
                            const coords = computeCoords(u);
                            if (tsSec === undefined || !coords) {
                                setTooltip(null);
                                return;
                            }
                            const items: TooltipItem[] = ms.series
                                .map((s, origIdx) => {
                                    const raw = s.values[idx];
                                    return {
                                        label: s.label,
                                        numeric: raw !== null && raw !== undefined ? raw : -Infinity,
                                        value: raw !== null && raw !== undefined ? raw.toFixed(1) : '—',
                                        color: `var(--kiba-svc-${(origIdx % 8) + 1})`,
                                    };
                                })
                                .sort((a, b) => b.numeric - a.numeric)
                                .map(({ label, value, color }) => ({ label, value, color }));

                            setTooltip({
                                ...coords,
                                timeLabel: formatBucketTime(tsSec),
                                items,
                            });
                        },
                    ],
                },
            };
        } else {
            const accent = readVar('--kiba-accent', '#25d396');
            const accentFill = readVar('--kiba-accent-soft', 'rgba(37, 211, 150, 0.16)');
            const cyan = readVar('--kiba-cyan', '#38bdf8');
            const crimson = readVar('--kiba-crimson', '#f43f5e');
            const bars = uPlot.paths.bars?.({ size: [0.64, 48], radius: 0.25 });

            opts = {
                width,
                height: 176,
                padding: [10, 12, 0, 14],
                legend: { show: false },
                cursor: {
                    drag: { x: true, y: false, setScale: false },
                    points: { size: 6 },
                },
                scales: {
                    x: { time: true },
                    y: { auto: true, range: (_u, _min, max) => [0, Math.max(1, max * 1.15)] },
                    ms: { auto: true, range: (_u, _min, max) => [0, Math.max(10, max * 1.2)] },
                },
                axes: [
                    {
                        stroke: muted,
                        grid: { stroke: rule, width: 1, dash: [2, 4] },
                        ticks: { stroke: rule, width: 1 },
                        font: '11px "Geist Mono Variable", ui-monospace, monospace',
                    },
                    {
                        scale: 'y',
                        stroke: muted,
                        grid: { stroke: rule, width: 1, dash: [2, 4] },
                        ticks: { show: false },
                        size: 46,
                        font: '11px "Geist Mono Variable", ui-monospace, monospace',
                    },
                    {
                        side: 1,
                        scale: 'ms',
                        stroke: cyan,
                        grid: { show: false },
                        ticks: { show: false },
                        size: 54,
                        values: (_u, vals) => vals.map((v) => `${Math.round(v)}ms`),
                        font: '11px "Geist Mono Variable", ui-monospace, monospace',
                    },
                ],
                series: [
                    {},
                    {
                        label: 'events',
                        scale: 'y',
                        stroke: accent,
                        fill: accentFill,
                        width: 1.5,
                        paths: bars,
                    },
                    {
                        label: 'errors',
                        scale: 'y',
                        stroke: crimson,
                        fill: crimson,
                        width: 1.5,
                        paths: bars,
                    },
                    {
                        label: 'p99',
                        scale: 'ms',
                        stroke: cyan,
                        width: 2,
                        spanGaps: true,
                    },
                ],
                hooks: {
                    setSelect: [setSelectHook],
                    setCursor: [
                        (u) => {
                            const idx = u.cursor.idx;
                            const pt = idx !== null && idx !== undefined ? pointsRef.current[idx] : undefined;
                            if (!pt || u.select.width > 0) {
                                setTooltip(null);
                                return;
                            }
                            const coords = computeCoords(u);
                            if (!coords) {
                                setTooltip(null);
                                return;
                            }
                            const errValue =
                                pt.errors > 0 && pt.count > 0
                                    ? `${pt.errors.toLocaleString()} (${((pt.errors / pt.count) * 100).toFixed(1)}%)`
                                    : pt.errors.toLocaleString();
                            setTooltip({
                                ...coords,
                                timeLabel: formatBucketTime(pt.tsSec),
                                items: [
                                    { label: 'Events', value: pt.count.toLocaleString(), color: 'var(--kiba-accent)' },
                                    { label: 'Errors', value: errValue, color: 'var(--kiba-crimson)' },
                                    {
                                        label: 'P99',
                                        value: pt.p99Ms !== null ? `${pt.p99Ms.toFixed(1)}ms` : '—',
                                        color: 'var(--kiba-cyan)',
                                    },
                                ],
                            });
                        },
                    ],
                },
            };
        }

        const plot = new uPlot(opts, data, host);
        plotRef.current = plot;

        const ro = new ResizeObserver(() => {
            if (!wrapRef.current || !plotRef.current) return;
            const nextW = Math.max(320, wrapRef.current.clientWidth - 24);
            plotRef.current.setSize({ width: nextW, height: 176 });
        });
        ro.observe(host);
        roRef.current = ro;
    }, [points, multiSeries, isMulti, seriesSig, themeKey]);

    useEffect(() => {
        return () => {
            if (roRef.current) {
                roRef.current.disconnect();
                roRef.current = null;
            }
            if (plotRef.current) {
                plotRef.current.destroy();
                plotRef.current = null;
            }
        };
    }, []);

    const hasAny = isMulti ? (multiSeries?.xs.length ?? 0) > 0 : points.length > 0;

    return (
        <div data-component="chart-panel">
            <div data-slot="head">
                <span data-slot="title">
                    {isMulti && multiSeries ? multiSeries.title : 'Time-Bucketed Volume & P99 Latency'}
                </span>
                <div data-slot="legend">
                    <span data-slot="hover-readout">{CHART_HINT}</span>
                    {isMulti && multiSeries ? (
                        multiSeries.series.map((s, idx) => (
                            <span key={s.label} data-slot="legend-item">
                                <span
                                    data-slot="swatch"
                                    style={{ backgroundColor: `var(--kiba-svc-${(idx % 8) + 1})` }}
                                />
                                {s.label}
                            </span>
                        ))
                    ) : (
                        <>
                            <span data-slot="legend-item">
                                <span data-slot="swatch" data-series="events" />
                                Events
                            </span>
                            <span data-slot="legend-item">
                                <span data-slot="swatch" data-series="errors" />
                                Errors
                            </span>
                            <span data-slot="legend-item">
                                <span data-slot="swatch" data-series="p99" />
                                P99 ms
                            </span>
                        </>
                    )}
                </div>
            </div>
            <div data-slot="canvas-wrap" ref={wrapRef} onMouseLeave={() => setTooltip(null)}>
                {!hasAny && (
                    <div data-slot="empty">
                        No time-bucketed points in this window — widen @window or ingest telemetry.
                    </div>
                )}
                {tooltip && (
                    <div
                        data-slot="chart-tooltip"
                        data-flip={tooltip.flipLeft || undefined}
                        style={{ left: `${tooltip.x}px`, top: `${tooltip.y}px` }}
                    >
                        <div data-slot="tooltip-time">{tooltip.timeLabel}</div>
                        <div data-slot="tooltip-rows">
                            {tooltip.items.map((item) => (
                                <div key={item.label} data-slot="tooltip-row">
                                    <span data-slot="tooltip-key">
                                        <span data-slot="tooltip-dot" style={{ backgroundColor: item.color }} />
                                        <span>{item.label}</span>
                                    </span>
                                    <span data-slot="tooltip-val">{item.value}</span>
                                </div>
                            ))}
                        </div>
                    </div>
                )}
            </div>
        </div>
    );
}
