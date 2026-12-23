import { useEffect, useRef, useState } from 'react';
import uPlot from 'uplot';

export interface BucketPoint {
    tsSec: number;
    count: number;
    errors: number;
    p99Ms: number | null;
}

function readVar(name: string, fallback: string): string {
    const val = getComputedStyle(document.documentElement).getPropertyValue(name).trim();
    return val || fallback;
}

const DEFAULT_HOVER_TEXT = 'Hover chart for bucket metrics';

export function TimeSeriesChart({ points, themeKey }: { points: BucketPoint[]; themeKey: string }) {
    const wrapRef = useRef<HTMLDivElement | null>(null);
    const plotRef = useRef<uPlot | null>(null);
    const roRef = useRef<ResizeObserver | null>(null);
    const pointsRef = useRef<BucketPoint[]>(points);
    const themeRef = useRef<string>(themeKey);
    const [hoverText, setHoverText] = useState<string>(DEFAULT_HOVER_TEXT);

    useEffect(() => {
        pointsRef.current = points;
        setHoverText(DEFAULT_HOVER_TEXT);

        const host = wrapRef.current;
        if (!host) return;

        if (points.length === 0) {
            if (roRef.current) {
                roRef.current.disconnect();
                roRef.current = null;
            }
            if (plotRef.current) {
                plotRef.current.destroy();
                plotRef.current = null;
            }
            return;
        }

        const xs = points.map((p) => p.tsSec);
        const counts = points.map((p) => p.count);
        const errs = points.map((p) => p.errors);
        const p99s = points.map((p) => p.p99Ms);
        const data: uPlot.AlignedData = [xs, counts, errs, p99s];

        if (plotRef.current && themeRef.current === themeKey) {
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

        const accent = readVar('--kiba-accent', '#25d396');
        const accentFill = readVar('--kiba-accent-soft', 'rgba(37, 211, 150, 0.16)');
        const cyan = readVar('--kiba-cyan', '#38bdf8');
        const crimson = readVar('--kiba-crimson', '#f43f5e');
        const rule = readVar('--kiba-rule', '#334155');
        const muted = readVar('--kiba-ink-muted', '#94a3b8');

        const bars = uPlot.paths.bars?.({ size: [0.64, 48], radius: 0.25 });

        const width = Math.max(320, host.clientWidth - 24);
        const opts: uPlot.Options = {
            width,
            height: 176,
            padding: [10, 12, 0, 14],
            legend: { show: false },
            cursor: {
                drag: { x: false, y: false },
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
                setCursor: [
                    (u) => {
                        const idx = u.cursor.idx;
                        const pt = idx !== null && idx !== undefined ? pointsRef.current[idx] : undefined;
                        if (!pt) {
                            setHoverText(DEFAULT_HOVER_TEXT);
                            return;
                        }
                        const ts = new Date(pt.tsSec * 1000).toLocaleTimeString([], {
                            hour12: false,
                            hour: '2-digit',
                            minute: '2-digit',
                            second: '2-digit',
                        });
                        const p99 = pt.p99Ms !== null ? `${pt.p99Ms.toFixed(1)}ms` : '—';
                        setHoverText(`${ts} · ${pt.count.toLocaleString()} events · ${pt.errors} errors · p99 ${p99}`);
                    },
                ],
            },
        };

        const plot = new uPlot(opts, data, host);
        plotRef.current = plot;

        const ro = new ResizeObserver(() => {
            if (!wrapRef.current || !plotRef.current) return;
            const nextW = Math.max(320, wrapRef.current.clientWidth - 24);
            plotRef.current.setSize({ width: nextW, height: 176 });
        });
        ro.observe(host);
        roRef.current = ro;
    }, [points, themeKey]);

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

    return (
        <div data-component="chart-panel">
            <div data-slot="head">
                <span data-slot="title">Time-Bucketed Volume &amp; P99 Latency</span>
                <div data-slot="legend">
                    <span data-slot="hover-readout">{hoverText}</span>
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
                </div>
            </div>
            <div data-slot="canvas-wrap" ref={wrapRef}>
                {points.length === 0 && (
                    <div data-slot="empty">
                        No time-bucketed points in this window — widen @window or ingest telemetry.
                    </div>
                )}
            </div>
        </div>
    );
}
