import { Dialog } from '@base-ui/react/dialog';
import { X } from 'lucide-react';
import type { ReactNode } from 'react';

export function Sheet({
    open,
    onOpenChange,
    title,
    subtitle,
    footer,
    children,
}: {
    open: boolean;
    onOpenChange: (open: boolean) => void;
    title: string;
    subtitle?: string;
    footer?: ReactNode;
    children: ReactNode;
}) {
    return (
        <Dialog.Root open={open} onOpenChange={onOpenChange}>
            <Dialog.Portal>
                <Dialog.Backdrop data-component="backdrop" />
                <Dialog.Popup data-component="sheet">
                    <div data-slot="head">
                        <div>
                            <Dialog.Title data-slot="title">{title}</Dialog.Title>
                            {subtitle && <div data-slot="subtitle">{subtitle}</div>}
                        </div>
                        <Dialog.Close data-component="btn" data-variant="ghost" data-size="icon" aria-label="Close">
                            <X size={15} />
                        </Dialog.Close>
                    </div>
                    <div data-slot="body">{children}</div>
                    {footer && <div data-slot="footer">{footer}</div>}
                </Dialog.Popup>
            </Dialog.Portal>
        </Dialog.Root>
    );
}
