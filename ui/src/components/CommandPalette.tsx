import { Dialog } from '@base-ui/react/dialog';
import { useEffect, useMemo, useState } from 'react';

export interface PaletteAction {
    id: string;
    group: string;
    label: string;
    hint?: string;
    run: () => void;
}

export function CommandPalette({
    open,
    onOpenChange,
    actions,
}: {
    open: boolean;
    onOpenChange: (open: boolean) => void;
    actions: readonly PaletteAction[];
}) {
    const [query, setQuery] = useState('');
    const [activeIdx, setActiveIdx] = useState(0);

    const filtered = useMemo(() => {
        const q = query.trim().toLowerCase();
        if (!q) return actions;
        return actions.filter(
            (a) =>
                a.label.toLowerCase().includes(q) ||
                a.group.toLowerCase().includes(q) ||
                (a.hint?.toLowerCase().includes(q) ?? false),
        );
    }, [actions, query]);

    useEffect(() => {
        setActiveIdx(0);
    }, [query, open]);

    useEffect(() => {
        if (!open) setQuery('');
    }, [open]);

    const handleKeyDown = (e: React.KeyboardEvent<HTMLInputElement>) => {
        if (e.key === 'ArrowDown') {
            e.preventDefault();
            setActiveIdx((i) => (filtered.length > 0 ? (i + 1) % filtered.length : 0));
        } else if (e.key === 'ArrowUp') {
            e.preventDefault();
            setActiveIdx((i) => (filtered.length > 0 ? (i - 1 + filtered.length) % filtered.length : 0));
        } else if (e.key === 'Enter' && filtered[activeIdx]) {
            e.preventDefault();
            const item = filtered[activeIdx];
            onOpenChange(false);
            item.run();
        }
    };

    return (
        <Dialog.Root open={open} onOpenChange={onOpenChange}>
            <Dialog.Portal>
                <Dialog.Backdrop data-component="backdrop" />
                <Dialog.Popup data-component="palette">
                    <input
                        data-slot="query"
                        autoFocus
                        value={query}
                        onChange={(e) => setQuery(e.target.value)}
                        onKeyDown={handleKeyDown}
                        placeholder="Jump to view, run KQL preset, switch window, or seed demo traffic…"
                        aria-label="Command palette"
                    />
                    <ul data-slot="results">
                        {filtered.length === 0 ? (
                            <li style={{ color: 'var(--color-ink-muted)', cursor: 'default' }}>No matching commands</li>
                        ) : (
                            filtered.map((item, idx) => (
                                <li
                                    key={item.id}
                                    data-active={idx === activeIdx || undefined}
                                    onMouseEnter={() => setActiveIdx(idx)}
                                    onClick={() => {
                                        onOpenChange(false);
                                        item.run();
                                    }}
                                >
                                    <span data-slot="group">{item.group}</span>
                                    <span data-slot="label">{item.label}</span>
                                    {item.hint && <span data-slot="hint">{item.hint}</span>}
                                </li>
                            ))
                        )}
                    </ul>
                </Dialog.Popup>
            </Dialog.Portal>
        </Dialog.Root>
    );
}
