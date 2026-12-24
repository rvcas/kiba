import {
    type Completion,
    type CompletionContext,
    type CompletionResult,
    autocompletion,
    completionKeymap,
} from '@codemirror/autocomplete';
import { defaultKeymap, history, historyKeymap } from '@codemirror/commands';
import { HighlightStyle, StreamLanguage, syntaxHighlighting } from '@codemirror/language';
import { EditorState, Prec } from '@codemirror/state';
import { EditorView, keymap } from '@codemirror/view';
import { tags } from '@lezer/highlight';
import { useEffect, useRef } from 'react';

import type { FieldSummary } from '../lib/api';

const kqlLanguage = StreamLanguage.define({
    token(stream) {
        if (stream.eatSpace()) return null;

        if (stream.match(/^@(?:\[[^\]]*\]|[0-9a-zA-Z_]+)/)) {
            return 'meta';
        }
        if (stream.match(/^(==|!=|>=|<=|~=|!~|=~|&&|\|\||!|>|<)/)) {
            return 'operator';
        }
        if (stream.match(/^->/) || stream.match(/^\|/)) {
            return 'punctuation';
        }
        if (stream.match(/^"([^"\\]|\\.)*"?/)) {
            return 'string';
        }
        if (stream.match(/^\b(by|sort|top|take|as|in|exists|not|starts_with|ends_with)\b/i)) {
            return 'keyword';
        }
        if (stream.match(/^\b(count|sum|min|max|avg|p50|p95|p99|p999|rate)\b/i)) {
            return 'variableName.function';
        }
        if (stream.match(/^\b(trace|debug|info|warn|error|fatal|log|span|metric|event|true|false|null)\b/i)) {
            return 'atom';
        }
        if (stream.match(/^\b\d+(\.\d+)?(ns|us|ms|s|m|h|d)?\b/)) {
            return 'number';
        }
        if (stream.match(/^[a-zA-Z_][a-zA-Z0-9_.-]*/)) {
            return 'variableName';
        }
        stream.next();
        return null;
    },
});

const kqlHighlight = HighlightStyle.define([
    { tag: tags.meta, color: 'var(--color-accent)', fontWeight: '600' },
    { tag: tags.keyword, color: 'var(--color-violet)', fontWeight: '600' },
    { tag: tags.function(tags.variableName), color: 'var(--color-cyan)', fontWeight: '600' },
    { tag: tags.string, color: 'var(--color-amber)' },
    { tag: tags.number, color: 'var(--color-cyan)' },
    { tag: tags.atom, color: 'var(--color-crimson)', fontWeight: '600' },
    { tag: tags.operator, color: 'var(--color-ink-muted)' },
    { tag: tags.punctuation, color: 'var(--color-accent)', fontWeight: '700' },
    { tag: tags.variableName, color: 'var(--color-ink)' },
]);

// Override CodeMirror's unlayered baseTheme defaults (which set caret/cursor to black and beat @layer components).
const kqlEditorTheme = EditorView.theme({
    '&': {
        backgroundColor: 'transparent',
        color: 'var(--kiba-ink)',
    },
    '&.cm-focused': {
        outline: 'none',
    },
    '.cm-content': {
        caretColor: 'var(--kiba-accent)',
    },
    '.cm-cursor, .cm-dropCursor': {
        borderLeftColor: 'var(--kiba-accent)',
        borderLeftWidth: '2px',
    },
    '&.cm-focused > .cm-scroller > .cm-selectionLayer .cm-selectionBackground, .cm-selectionBackground, .cm-content ::selection':
        {
            backgroundColor: 'var(--kiba-accent-soft)',
        },
});

const STATIC_COMPLETIONS: readonly Completion[] = [
    { label: '==', type: 'operator', detail: 'equals' },
    { label: '!=', type: 'operator', detail: 'not equals' },
    { label: '~=', type: 'operator', detail: 'contains (trigram)' },
    { label: '=~', type: 'operator', detail: 'regex match' },
    { label: '!~', type: 'operator', detail: 'regex not match' },
    { label: 'starts_with', type: 'keyword', detail: 'prefix match' },
    { label: 'ends_with', type: 'keyword', detail: 'suffix match' },
    { label: 'in', type: 'keyword', detail: 'set membership' },
    { label: 'exists', type: 'keyword', detail: 'field present' },
    { label: 'by', type: 'keyword', detail: 'group by' },
    { label: 'sort', type: 'keyword', detail: 'sort(ts, desc)' },
    { label: 'top', type: 'keyword', detail: 'top(N, col)' },
    { label: 'take', type: 'keyword', detail: 'take(N)' },
    { label: 'as', type: 'keyword', detail: 'alias' },
    { label: 'not', type: 'keyword', detail: 'negate' },
    { label: 'count()', type: 'function', detail: 'agg' },
    { label: 'avg(', type: 'function', detail: 'agg' },
    { label: 'sum(', type: 'function', detail: 'agg' },
    { label: 'min(', type: 'function', detail: 'agg' },
    { label: 'max(', type: 'function', detail: 'agg' },
    { label: 'p50(', type: 'function', detail: 'quantile' },
    { label: 'p95(', type: 'function', detail: 'quantile' },
    { label: 'p99(', type: 'function', detail: 'quantile' },
    { label: 'p999(', type: 'function', detail: 'quantile' },
    { label: 'rate(', type: 'function', detail: 'error %' },
    { label: '@5m', type: 'constant', detail: 'window' },
    { label: '@15m', type: 'constant', detail: 'window' },
    { label: '@1h', type: 'constant', detail: 'window' },
    { label: '@24h', type: 'constant', detail: 'window' },
    { label: '@all', type: 'constant', detail: 'window' },
];

export function KqlEditor({
    value,
    onChange,
    onSubmit,
    fields,
}: {
    value: string;
    onChange: (next: string) => void;
    onSubmit: () => void;
    fields?: readonly FieldSummary[];
}) {
    const containerRef = useRef<HTMLDivElement | null>(null);
    const viewRef = useRef<EditorView | null>(null);
    const onChangeRef = useRef(onChange);
    const onSubmitRef = useRef(onSubmit);
    const fieldsRef = useRef<readonly FieldSummary[]>(fields ?? []);

    useEffect(() => {
        onChangeRef.current = onChange;
        onSubmitRef.current = onSubmit;
    }, [onChange, onSubmit]);

    useEffect(() => {
        fieldsRef.current = fields ?? [];
    }, [fields]);

    useEffect(() => {
        const parent = containerRef.current;
        if (!parent) return;

        const kqlCompletions = (ctx: CompletionContext): CompletionResult | null => {
            const lineBefore = ctx.state.sliceDoc(ctx.state.doc.lineAt(ctx.pos).from, ctx.pos);

            // Suggest observed sample values inside quotes after string operators.
            const strMatch = /([a-zA-Z_][a-zA-Z0-9_.-]*)\s*(?:==|!=|~=|starts_with|ends_with)\s*"([^"]*)$/.exec(
                lineBefore,
            );
            if (strMatch) {
                const fieldName = strMatch[1] ?? '';
                const partial = strMatch[2] ?? '';
                const meta = fieldsRef.current.find((f) => f.name === fieldName);
                const samples = meta?.samples ?? [];
                if (samples.length === 0) return null;
                return {
                    from: ctx.pos - partial.length,
                    options: samples.map((s) => ({
                        label: s,
                        type: 'text',
                        detail: fieldName,
                    })),
                    validFor: /^[^"]*$/,
                };
            }

            const word = ctx.matchBefore(/[@a-zA-Z0-9_.-]+/);
            if (!word && !ctx.explicit) return null;

            const fieldOptions: Completion[] = fieldsRef.current.map((f) => ({
                label: f.name,
                type: f.types.includes('envelope') ? 'property' : 'variable',
                detail: f.types.join('|') || 'attr',
                boost: 2,
            }));

            return {
                from: word ? word.from : ctx.pos,
                options: [...fieldOptions, ...STATIC_COMPLETIONS],
                validFor: /^[@a-zA-Z0-9_.-]*$/,
            };
        };

        const submitKeymap = Prec.highest(
            keymap.of([
                {
                    key: 'Mod-Enter',
                    run: () => {
                        onSubmitRef.current();
                        return true;
                    },
                },
            ]),
        );

        const state = EditorState.create({
            doc: value,
            extensions: [
                submitKeymap,
                history(),
                autocompletion({ override: [kqlCompletions], activateOnTyping: true }),
                keymap.of([...completionKeymap, ...defaultKeymap, ...historyKeymap]),
                kqlEditorTheme,
                kqlLanguage,
                syntaxHighlighting(kqlHighlight),
                EditorView.lineWrapping,
                EditorView.contentAttributes.of({ 'aria-label': 'KQL query editor' }),
                EditorView.updateListener.of((update) => {
                    if (update.docChanged) {
                        onChangeRef.current(update.state.doc.toString());
                    }
                }),
            ],
        });

        const view = new EditorView({ state, parent });
        viewRef.current = view;

        return () => {
            view.destroy();
            viewRef.current = null;
        };
        // eslint-disable-next-line react-hooks/exhaustive-deps
    }, []);

    useEffect(() => {
        const view = viewRef.current;
        if (!view) return;
        const cur = view.state.doc.toString();
        if (cur !== value) {
            view.dispatch({
                changes: { from: 0, to: cur.length, insert: value },
            });
        }
    }, [value]);

    return <div ref={containerRef} data-slot="editor-shell" />;
}
