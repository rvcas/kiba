import { Activity, GitBranch, Moon, Radio, Server, Sparkles, Sun, Terminal } from 'lucide-react';
import { useCallback, useEffect, useMemo, useState } from 'react';

import { CommandPalette, type PaletteAction } from './components/CommandPalette';
import { Menu } from './components/ui/Menu';
import { Select, type SelectOption } from './components/ui/Select';
import { Tabs, type TabOption } from './components/ui/Tabs';
import { type TimeWindow, type UIStatusResponse, escapeKqlString, fetchUIStatus, replaceWindowPrefix } from './lib/api';
import { seedDemoTraffic } from './lib/seed';
import { ClusterView } from './views/ClusterView';
import { ExplorerView, KQL_PRESETS } from './views/ExplorerView';
import { TailView } from './views/TailView';
import { TracesView } from './views/TracesView';

type ViewMode = 'explorer' | 'traces' | 'tail' | 'cluster';
type RefreshRate = 'off' | '5s' | '15s';
type ThemeMode = 'dark' | 'light';

interface ToastItem {
    id: number;
    tone: 'ok' | 'error';
    title: string;
    detail?: string;
}

const VIEW_TABS: readonly TabOption<ViewMode>[] = [
    { value: 'explorer', label: 'Explorer', icon: <Terminal size={13} /> },
    { value: 'traces', label: 'Traces', icon: <GitBranch size={13} /> },
    { value: 'tail', label: 'Live Tail', icon: <Radio size={13} /> },
    { value: 'cluster', label: 'Cluster', icon: <Server size={13} /> },
];

const WINDOW_OPTIONS: readonly SelectOption<TimeWindow>[] = [
    { value: '@5m', label: '@5m' },
    { value: '@15m', label: '@15m' },
    { value: '@1h', label: '@1h' },
    { value: '@6h', label: '@6h' },
    { value: '@24h', label: '@24h' },
    { value: '@all', label: '@all' },
];

function initialTheme(): ThemeMode {
    const attr = document.documentElement.getAttribute('data-theme');
    if (attr === 'light' || attr === 'dark') return attr;
    if (window.matchMedia('(prefers-color-scheme: light)').matches) return 'light';
    return 'dark';
}

export function App() {
    const [view, setView] = useState<ViewMode>('explorer');
    const [timeWindow, setTimeWindow] = useState<TimeWindow>('@15m');
    const [dsl, setDsl] = useState<string>(KQL_PRESETS[0]!.dsl);
    const [activeTraceId, setActiveTraceId] = useState<string>('');
    const [refreshRate, setRefreshRate] = useState<RefreshRate>('off');
    const [refreshNonce, setRefreshNonce] = useState<number>(0);
    const [status, setStatus] = useState<UIStatusResponse | null>(null);
    const [disconnected, setDisconnected] = useState<boolean>(false);
    const [theme, setTheme] = useState<ThemeMode>(initialTheme);
    const [paletteOpen, setPaletteOpen] = useState(false);
    const [seeding, setSeeding] = useState(false);
    const [toasts, setToasts] = useState<ToastItem[]>([]);

    const isReadonly = status?.readonly ?? true;

    const notify = useCallback((tone: 'ok' | 'error', title: string, detail?: string) => {
        const id = Date.now() + Math.random();
        setToasts((prev) => [...prev.slice(-3), { id, tone, title, detail }]);
        window.setTimeout(() => {
            setToasts((prev) => prev.filter((t) => t.id !== id));
        }, 4500);
    }, []);

    const loadStatus = useCallback(async (signal?: AbortSignal) => {
        try {
            const s = await fetchUIStatus(signal);
            setStatus(s);
            setDisconnected(false);
        } catch (err) {
            if (err instanceof DOMException && err.name === 'AbortError') return;
            setDisconnected(true);
        }
    }, []);

    useEffect(() => {
        const ctrl = new AbortController();
        void loadStatus(ctrl.signal);
        const ms = refreshRate === '5s' ? 5000 : refreshRate === '15s' ? 15000 : 5000;
        const id = window.setInterval(() => {
            if (refreshRate !== 'off') {
                setRefreshNonce((n) => n + 1);
            }
            void loadStatus(ctrl.signal);
        }, ms);
        return () => {
            ctrl.abort();
            window.clearInterval(id);
        };
    }, [refreshRate, loadStatus]);

    useEffect(() => {
        const onKeyDown = (e: KeyboardEvent) => {
            if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === 'k') {
                e.preventDefault();
                setPaletteOpen((o) => !o);
            }
        };
        window.addEventListener('keydown', onKeyDown);
        return () => window.removeEventListener('keydown', onKeyDown);
    }, []);

    const toggleTheme = useCallback(() => {
        setTheme((prev) => {
            const next: ThemeMode = prev === 'dark' ? 'light' : 'dark';
            document.documentElement.setAttribute('data-theme', next);
            try {
                localStorage.setItem('kiba-theme', next);
            } catch {
                // Ignore storage errors in sandboxed contexts.
            }
            return next;
        });
    }, []);

    const handleWindowChange = useCallback((nextWin: TimeWindow) => {
        setTimeWindow(nextWin);
        setDsl((cur) => replaceWindowPrefix(cur, nextWin));
    }, []);

    const handleOpenTrace = useCallback((traceId: string) => {
        setActiveTraceId(traceId);
        setView('traces');
    }, []);

    const handleExploreService = useCallback(
        (service: string) => {
            const escaped = escapeKqlString(service);
            setDsl(`${timeWindow} | service == "${escaped}" | sort(ts, desc) | take(100)`);
            setView('explorer');
            setRefreshNonce((n) => n + 1);
        },
        [timeWindow],
    );

    const handleFilterSpan = useCallback((spanId: string) => {
        const escaped = escapeKqlString(spanId);
        setDsl(`@all | span_id == "${escaped}" | sort(ts, desc) | take(100)`);
        setView('explorer');
        setRefreshNonce((n) => n + 1);
    }, []);

    const handleSeedDemo = useCallback(async () => {
        if (seeding || isReadonly) return;
        setSeeding(true);
        try {
            const res = await seedDemoTraffic();
            notify(
                'ok',
                'Demo OTLP traffic seeded & flushed',
                `${res.traces} traces · ${res.spans} spans · ${res.logs} logs · ${res.metrics} metrics`,
            );
            setRefreshNonce((n) => n + 1);
            await loadStatus();
        } catch (err) {
            notify('error', 'Demo seed failed', err instanceof Error ? err.message : String(err));
        } finally {
            setSeeding(false);
        }
    }, [seeding, isReadonly, notify, loadStatus]);

    const paletteActions = useMemo<PaletteAction[]>(
        () => [
            { id: 'v-exp', group: 'View', label: 'KQL Explorer', hint: 'Explorer', run: () => setView('explorer') },
            {
                id: 'v-tr',
                group: 'View',
                label: 'Distributed Trace Waterfall',
                hint: 'Traces',
                run: () => setView('traces'),
            },
            {
                id: 'v-tail',
                group: 'View',
                label: 'Live Tail SSE Stream',
                hint: 'Live Tail',
                run: () => setView('tail'),
            },
            {
                id: 'v-cl',
                group: 'View',
                label: 'Cluster Health & 64-Vbucket Ring',
                hint: 'Cluster',
                run: () => setView('cluster'),
            },
            ...KQL_PRESETS.map((p) => ({
                id: `preset-${p.id}`,
                group: 'Preset',
                label: p.label,
                hint: p.dsl,
                run: () => {
                    setDsl(replaceWindowPrefix(p.dsl, timeWindow));
                    setView('explorer');
                    setRefreshNonce((n) => n + 1);
                },
            })),
            ...(isReadonly
                ? []
                : [
                      {
                          id: 'act-seed',
                          group: 'Action',
                          label: 'Seed Demo Traces, Logs & Metrics',
                          hint: 'OTLP',
                          run: () => void handleSeedDemo(),
                      },
                  ]),
            {
                id: 'act-theme',
                group: 'Theme',
                label: `Switch to ${theme === 'dark' ? 'Light' : 'Dark'} Mode`,
                hint: theme,
                run: toggleTheme,
            },
        ],
        [timeWindow, isReadonly, handleSeedDemo, theme, toggleTheme],
    );

    const healthyCount = status ? status.shards.filter((s) => s.healthy).length : 0;
    const totalShards = status ? status.shards.length : 0;
    const pillState = disconnected ? 'degraded' : (status?.status ?? 'connecting');
    const pillLabel = disconnected
        ? 'disconnected'
        : status
          ? `${status.status === 'ok' ? 'OK' : status.status === 'degraded_ha' ? 'DEGRADED HA' : 'DEGRADED'} · ${healthyCount}/${totalShards} · RF=${status.replication_factor}`
          : 'connecting…';

    return (
        <div data-component="shell">
            <div data-slot="band">
                <header data-slot="frame" data-component="topbar">
                    <div data-slot="brand">
                        <span data-slot="mark">K</span>
                        <span data-slot="wordmark">kiba</span>
                        <button
                            type="button"
                            data-component="status-pill"
                            data-state={pillState}
                            onClick={() => setView('cluster')}
                            title="Inspect cluster health, RF placement ring, and storage segments"
                        >
                            <span data-slot="dot" />
                            <span>{pillLabel}</span>
                        </button>
                    </div>

                    <div data-slot="center">
                        <Tabs value={view} options={VIEW_TABS} onChange={setView} />
                        <button type="button" data-component="command-trigger" onClick={() => setPaletteOpen(true)}>
                            <span>Quick jump…</span>
                            <span data-slot="kbd">⌘K</span>
                        </button>
                    </div>

                    <div data-slot="controls">
                        <Select
                            label="Time Window"
                            value={timeWindow}
                            options={WINDOW_OPTIONS}
                            onChange={handleWindowChange}
                        />
                        <Menu
                            label={
                                <>
                                    <Activity size={13} />
                                    <span>{refreshRate === 'off' ? 'Live: Off' : `Live: ${refreshRate}`}</span>
                                </>
                            }
                            items={[
                                { label: 'Auto-refresh Off', hint: 'manual', onSelect: () => setRefreshRate('off') },
                                { label: 'Every 5 seconds', hint: '5s', onSelect: () => setRefreshRate('5s') },
                                { label: 'Every 15 seconds', hint: '15s', onSelect: () => setRefreshRate('15s') },
                                {
                                    label: 'Refresh now',
                                    hint: 'sync',
                                    onSelect: () => {
                                        setRefreshNonce((n) => n + 1);
                                        void loadStatus();
                                    },
                                },
                            ]}
                        />
                        {!isReadonly && (
                            <button
                                type="button"
                                data-component="btn"
                                disabled={seeding}
                                onClick={() => void handleSeedDemo()}
                                title="Send realistic multi-service OTLP traces, correlated logs, and metrics to this cluster"
                            >
                                <Sparkles size={13} />
                                <span data-slot="swap-label">
                                    <span data-hidden={seeding || undefined} aria-hidden={seeding || undefined}>
                                        Seed Demo
                                    </span>
                                    <span data-hidden={!seeding || undefined} aria-hidden={!seeding || undefined}>
                                        Seeding…
                                    </span>
                                </span>
                            </button>
                        )}
                        <button
                            type="button"
                            data-component="btn"
                            data-size="icon"
                            onClick={toggleTheme}
                            aria-label={`Switch to ${theme === 'dark' ? 'light' : 'dark'} theme`}
                            title="Toggle dark / light theme"
                        >
                            {theme === 'dark' ? <Sun size={14} /> : <Moon size={14} />}
                        </button>
                    </div>
                </header>
            </div>

            {disconnected && (
                <div data-component="disconnect-banner" role="status">
                    <span>Lost connection to Kiba gateway — retrying every 5s…</span>
                    <button type="button" data-component="btn" onClick={() => void loadStatus()}>
                        Retry now
                    </button>
                </div>
            )}

            <main data-slot="frame" data-main="">
                {view === 'explorer' && (
                    <ExplorerView
                        dsl={dsl}
                        onDslChange={setDsl}
                        timeWindow={timeWindow}
                        themeKey={theme}
                        refreshNonce={refreshNonce}
                        readonly={isReadonly}
                        onOpenTrace={handleOpenTrace}
                        onSeedDemo={() => void handleSeedDemo()}
                        seeding={seeding}
                    />
                )}
                {view === 'traces' && (
                    <TracesView
                        activeTraceId={activeTraceId}
                        onSelectTrace={setActiveTraceId}
                        refreshNonce={refreshNonce}
                        readonly={isReadonly}
                        onExploreService={handleExploreService}
                        onFilterSpan={handleFilterSpan}
                        onSeedDemo={() => void handleSeedDemo()}
                        seeding={seeding}
                    />
                )}
                {view === 'tail' && <TailView onOpenTrace={handleOpenTrace} onFilterSpan={handleFilterSpan} />}
                {view === 'cluster' && <ClusterView status={status} onRefresh={loadStatus} onNotify={notify} />}
            </main>

            <CommandPalette open={paletteOpen} onOpenChange={setPaletteOpen} actions={paletteActions} />

            {toasts.length > 0 && (
                <div data-component="toast-stack" aria-live="polite">
                    {toasts.map((t) => (
                        <div key={t.id} data-component="toast" data-tone={t.tone}>
                            <div>
                                <div data-slot="title">{t.title}</div>
                                {t.detail && <div data-slot="detail">{t.detail}</div>}
                            </div>
                        </div>
                    ))}
                </div>
            )}
        </div>
    );
}
