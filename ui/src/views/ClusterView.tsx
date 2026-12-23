import { Database, Layers, Lock, RefreshCw, Shuffle } from 'lucide-react';
import { useState } from 'react';

import {
    type UIStatusResponse,
    adminCompact,
    adminFlush,
    adminRebalance,
    formatBytes,
    formatDurationMs,
    formatNumber,
    shardColor,
} from '../lib/api';

export function ClusterView({
    status,
    onRefresh,
    onNotify,
}: {
    status: UIStatusResponse | null;
    onRefresh: () => Promise<void>;
    onNotify: (tone: 'ok' | 'error', title: string, detail?: string) => void;
}) {
    const [busyAction, setBusyAction] = useState<'flush' | 'compact' | 'rebalance' | null>(null);

    if (!status) {
        return (
            <div data-component="cluster-view">
                <div data-component="empty-state">
                    <div data-slot="title">Connecting to Kiba gateway…</div>
                    <div data-slot="desc">
                        Fetching live Odin shard health, RF placement ring, and gateway telemetry.
                    </div>
                </div>
            </div>
        );
    }

    const healthyCount = status.shards.filter((s) => s.healthy).length;
    const totalSegRows = status.shards.reduce((acc, s) => acc + s.total_segment_rows, 0);
    const totalMemRows = status.shards.reduce((acc, s) => acc + s.memtable_rows, 0);
    const totalBytes = status.shards.reduce((acc, s) => acc + s.total_segment_bytes, 0);
    const totalL0 = status.shards.reduce((acc, s) => acc + s.l0_count, 0);
    const totalL1 = status.shards.reduce((acc, s) => acc + s.l1_count, 0);
    const totalQueries = status.metrics.queries_dsl + status.metrics.queries_plan;
    const totalIngested =
        status.metrics.ingest_kiba +
        status.metrics.ingest_otlp_logs +
        status.metrics.ingest_otlp_traces +
        status.metrics.ingest_otlp_metrics;
    const totalGranules = status.metrics.granules_pruned + status.metrics.granules_scanned;
    const prunePct = totalGranules > 0 ? ((status.metrics.granules_pruned / totalGranules) * 100).toFixed(1) : '—';

    const statusTone = status.status === 'ok' ? 'ok' : status.status === 'degraded_ha' ? 'warn' : 'error';
    const statusText =
        status.status === 'ok' ? 'HEALTHY' : status.status === 'degraded_ha' ? 'DEGRADED HA' : 'DEGRADED';

    const handleAction = async (kind: 'flush' | 'compact' | 'rebalance') => {
        setBusyAction(kind);
        try {
            if (kind === 'flush') {
                await adminFlush();
                onNotify('ok', 'Memtables flushed', 'All reachable shards wrote immutable .kseg segments.');
            } else if (kind === 'compact') {
                const res = await adminCompact();
                onNotify('ok', 'Compaction complete', `compacted_per_shard=[${res.compacted_per_shard.join(', ')}]`);
            } else {
                const res = await adminRebalance();
                onNotify(
                    'ok',
                    'Virtual-bucket ring rebalanced',
                    `vbuckets=${res.vbuckets_copied} rows_copied=${res.rows_copied} rows_pruned=${res.rows_pruned}`,
                );
            }
            await onRefresh();
        } catch (err) {
            onNotify('error', `${kind} failed`, err instanceof Error ? err.message : String(err));
        } finally {
            setBusyAction(null);
        }
    };

    return (
        <div data-component="cluster-view">
            <div data-component="kpi-grid">
                <div data-slot="card">
                    <span data-slot="label">Cluster Quorum</span>
                    <span data-slot="value" data-tone={statusTone}>
                        {statusText}
                    </span>
                    <span data-slot="sub">
                        {healthyCount}/{status.shards.length} shards online · RF={status.replication_factor}
                    </span>
                </div>
                <div data-slot="card">
                    <span data-slot="label">Stored Rows (Physical)</span>
                    <span data-slot="value">{formatNumber(totalSegRows + totalMemRows)}</span>
                    <span data-slot="sub">
                        {formatNumber(totalSegRows)} .kseg · {formatNumber(totalMemRows)} memtable
                    </span>
                </div>
                <div data-slot="card">
                    <span data-slot="label">Disk &amp; LSM Levels</span>
                    <span data-slot="value">{formatBytes(totalBytes)}</span>
                    <span data-slot="sub">
                        L0={totalL0} · L1={totalL1} immutable segments
                    </span>
                </div>
                <div data-slot="card">
                    <span data-slot="label">Gateway Ingest</span>
                    <span data-slot="value">{formatNumber(totalIngested)}</span>
                    <span data-slot="sub">
                        logs {formatNumber(status.metrics.ingest_otlp_logs)} · spans{' '}
                        {formatNumber(status.metrics.ingest_otlp_traces)} · metrics{' '}
                        {formatNumber(status.metrics.ingest_otlp_metrics)}
                    </span>
                </div>
                <div data-slot="card">
                    <span data-slot="label">Queries &amp; Pruning</span>
                    <span data-slot="value">{formatNumber(totalQueries)}</span>
                    <span data-slot="sub">
                        avg {formatDurationMs(status.metrics.avg_query_ms)} · {prunePct}% pruned
                    </span>
                </div>
            </div>

            <div data-component="ops-bar">
                <div data-slot="info">
                    <span data-slot="title">Cluster Operations</span>
                    <span data-slot="desc">
                        Flush hot SoA memtables to .kseg, compact L0 → L1 segments, or trigger online 64-vbucket
                        rebalancing &amp; replica repair.
                    </span>
                </div>
                <div data-slot="actions">
                    {status.readonly ? (
                        <span data-component="badge" data-tone="warn">
                            <Lock size={11} />
                            Read-Only Mode (-ui-readonly)
                        </span>
                    ) : (
                        <>
                            <button
                                type="button"
                                data-component="btn"
                                disabled={busyAction !== null}
                                onClick={() => void handleAction('flush')}
                            >
                                <Database size={13} />
                                <span>{busyAction === 'flush' ? 'Flushing…' : 'Flush Memtables'}</span>
                            </button>
                            <button
                                type="button"
                                data-component="btn"
                                disabled={busyAction !== null}
                                onClick={() => void handleAction('compact')}
                            >
                                <Layers size={13} />
                                <span>{busyAction === 'compact' ? 'Compacting…' : 'Compact L0 → L1'}</span>
                            </button>
                            <button
                                type="button"
                                data-component="btn"
                                data-variant="primary"
                                disabled={busyAction !== null}
                                onClick={() => void handleAction('rebalance')}
                            >
                                <Shuffle size={13} />
                                <span>{busyAction === 'rebalance' ? 'Rebalancing…' : 'Rebalance / Repair Ring'}</span>
                            </button>
                        </>
                    )}
                    <button type="button" data-component="btn" onClick={() => void onRefresh()}>
                        <RefreshCw size={13} />
                        <span>Refresh</span>
                    </button>
                </div>
            </div>

            {status.ring.length > 0 && (
                <div data-component="ring-panel">
                    <div data-slot="head">
                        <span data-slot="title">64-Virtual-Bucket Placement Ring (RF={status.replication_factor})</span>
                        <div
                            style={{
                                display: 'flex',
                                gap: '12px',
                                flexWrap: 'wrap',
                                fontSize: '11px',
                                fontFamily: 'var(--font-mono)',
                            }}
                        >
                            {status.shards.map((s, idx) => (
                                <span key={s.addr} style={{ display: 'inline-flex', alignItems: 'center', gap: '6px' }}>
                                    <span
                                        style={{
                                            width: '8px',
                                            height: '8px',
                                            borderRadius: '999px',
                                            background: shardColor(idx),
                                        }}
                                    />
                                    <span>shard-{idx}</span>
                                </span>
                            ))}
                        </div>
                    </div>
                    <div data-slot="cells">
                        {status.ring.map((owners, vb) => (
                            <div
                                key={vb}
                                data-slot="cell"
                                title={`vbucket ${vb}: owners [${owners.map((o) => `shard-${o}`).join(', ')}]`}
                            >
                                <span>{String(vb).padStart(2, '0')}</span>
                                <span data-slot="replicas">
                                    {owners.map((o, oi) => (
                                        <span
                                            key={o}
                                            data-slot="dot"
                                            style={{
                                                background: shardColor(o),
                                                opacity: oi === 0 ? 1 : 0.65,
                                            }}
                                        />
                                    ))}
                                </span>
                            </div>
                        ))}
                    </div>
                </div>
            )}

            <div data-component="shard-grid">
                {status.shards.map((sh, idx) => (
                    <div key={sh.addr} data-slot="card" data-healthy={String(sh.healthy)}>
                        <div data-slot="card-head">
                            <span data-slot="addr" title={sh.addr}>
                                <span data-slot="swatch" style={{ background: shardColor(idx) }} />
                                <span>
                                    shard-{idx} · {sh.addr}
                                </span>
                            </span>
                            <span data-component="badge" data-tone={sh.healthy ? 'ok' : 'error'}>
                                {sh.healthy ? 'UP' : 'DOWN'}
                            </span>
                        </div>
                        {sh.error ? (
                            <div
                                style={{
                                    fontFamily: 'var(--font-mono)',
                                    fontSize: '11.5px',
                                    color: 'var(--color-crimson)',
                                }}
                            >
                                {sh.error}
                            </div>
                        ) : (
                            <div data-slot="metrics">
                                <div data-slot="metric-box">
                                    <div data-slot="m-label">.kseg Rows</div>
                                    <div data-slot="m-val">{sh.total_segment_rows.toLocaleString()}</div>
                                </div>
                                <div data-slot="metric-box">
                                    <div data-slot="m-label">Memtable Rows</div>
                                    <div data-slot="m-val">{sh.memtable_rows.toLocaleString()}</div>
                                </div>
                                <div data-slot="metric-box">
                                    <div data-slot="m-label">LSM Segments</div>
                                    <div data-slot="m-val">
                                        L0 {sh.l0_count} · L1 {sh.l1_count}
                                    </div>
                                </div>
                                <div data-slot="metric-box">
                                    <div data-slot="m-label">Disk Footprint</div>
                                    <div data-slot="m-val">{formatBytes(sh.total_segment_bytes)}</div>
                                </div>
                            </div>
                        )}
                    </div>
                ))}
            </div>
        </div>
    );
}
