import { defaultKeymap, history, historyKeymap } from '@codemirror/commands';
import { HighlightStyle, StreamLanguage, syntaxHighlighting } from '@codemirror/language';
import { EditorState, Prec } from '@codemirror/state';
import { EditorView, keymap } from '@codemirror/view';
import { tags } from '@lezer/highlight';
import { useEffect, useRef } from 'react';

const kqlLanguage = StreamLanguage.define({
    token(stream) {
        if (stream.eatSpace()) return null;

        if (stream.match(/^@(?:\[[^\]]*\]|[0-9a-zA-Z_]+)/)) {
            return 'meta';
        }
        if (stream.match(/^(==|!=|>=|<=|~=|&&|\|\||!|>|<)/)) {
            return 'operator';
        }
        if (stream.match(/^->/) || stream.match(/^\|/)) {
            return 'punctuation';
        }
        if (stream.match(/^"([^"\\]|\\.)*"?/)) {
            return 'string';
        }
        if (stream.match(/^\b(by|sort|top|take|as|in|exists|not)\b/i)) {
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

export function KqlEditor({
    value,
    onChange,
    onSubmit,
}: {
    value: string;
    onChange: (next: string) => void;
    onSubmit: () => void;
}) {
    const containerRef = useRef<HTMLDivElement | null>(null);
    const viewRef = useRef<EditorView | null>(null);
    const onChangeRef = useRef(onChange);
    const onSubmitRef = useRef(onSubmit);

    useEffect(() => {
        onChangeRef.current = onChange;
        onSubmitRef.current = onSubmit;
    }, [onChange, onSubmit]);

    useEffect(() => {
        const parent = containerRef.current;
        if (!parent) return;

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
                keymap.of([...defaultKeymap, ...historyKeymap]),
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
