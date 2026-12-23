import { Select as BaseSelect } from '@base-ui/react/select';
import { Check, ChevronDown } from 'lucide-react';

export interface SelectOption<Value extends string> {
    value: Value;
    label: string;
}

export function Select<Value extends string>({
    label,
    value,
    options,
    onChange,
    disabled,
}: {
    label: string;
    value: Value;
    options: readonly SelectOption<Value>[];
    onChange: (value: Value) => void;
    disabled?: boolean;
}) {
    return (
        <BaseSelect.Root
            items={options}
            value={value}
            disabled={disabled}
            onValueChange={(next) => {
                if (next !== null) onChange(next);
            }}
        >
            <BaseSelect.Trigger data-component="select-trigger" aria-label={label}>
                <BaseSelect.Value />
                <BaseSelect.Icon data-slot="icon">
                    <ChevronDown size={13} strokeWidth={1.75} />
                </BaseSelect.Icon>
            </BaseSelect.Trigger>
            <BaseSelect.Portal>
                <BaseSelect.Positioner data-component="select-positioner" sideOffset={6} alignItemWithTrigger={false}>
                    <BaseSelect.Popup data-component="select-popup">
                        {options.map((option) => (
                            <BaseSelect.Item key={option.value} value={option.value} data-component="select-item">
                                <BaseSelect.ItemText>{option.label}</BaseSelect.ItemText>
                                <BaseSelect.ItemIndicator data-slot="check">
                                    <Check size={13} strokeWidth={2} />
                                </BaseSelect.ItemIndicator>
                            </BaseSelect.Item>
                        ))}
                    </BaseSelect.Popup>
                </BaseSelect.Positioner>
            </BaseSelect.Portal>
        </BaseSelect.Root>
    );
}
