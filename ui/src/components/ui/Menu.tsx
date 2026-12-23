import { Menu as BaseMenu } from '@base-ui/react/menu';
import type { ReactNode } from 'react';

export interface MenuItem {
    label: string;
    hint?: string;
    onSelect: () => void;
    disabled?: boolean;
}

export function Menu({ label, items }: { label: ReactNode; items: readonly MenuItem[] }) {
    return (
        <BaseMenu.Root>
            <BaseMenu.Trigger data-component="menu-trigger">{label}</BaseMenu.Trigger>
            <BaseMenu.Portal>
                <BaseMenu.Positioner data-component="menu-positioner" sideOffset={6} align="end">
                    <BaseMenu.Popup data-component="menu-popup">
                        {items.map((item) => (
                            <BaseMenu.Item
                                key={item.label}
                                data-component="menu-item"
                                disabled={item.disabled}
                                onClick={item.onSelect}
                            >
                                <span>{item.label}</span>
                                {item.hint && <span data-slot="hint">{item.hint}</span>}
                            </BaseMenu.Item>
                        ))}
                    </BaseMenu.Popup>
                </BaseMenu.Positioner>
            </BaseMenu.Portal>
        </BaseMenu.Root>
    );
}
