import { Tabs as BaseTabs } from '@base-ui/react/tabs';
import type { ReactNode } from 'react';

export interface TabOption<Value extends string> {
    value: Value;
    label: string;
    icon?: ReactNode;
}

export function Tabs<Value extends string>({
    value,
    options,
    onChange,
}: {
    value: Value;
    options: readonly TabOption<Value>[];
    onChange: (value: Value) => void;
}) {
    return (
        <BaseTabs.Root
            value={value}
            onValueChange={(next) => {
                if (typeof next === 'string') onChange(next as Value);
            }}
        >
            <BaseTabs.List data-component="tabs-list">
                {options.map((opt) => (
                    <BaseTabs.Tab key={opt.value} value={opt.value} data-component="tabs-tab">
                        {opt.icon}
                        <span>{opt.label}</span>
                    </BaseTabs.Tab>
                ))}
            </BaseTabs.List>
        </BaseTabs.Root>
    );
}
