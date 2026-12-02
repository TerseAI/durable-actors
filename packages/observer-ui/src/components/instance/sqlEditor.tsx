import { useEffect, useRef, useState } from "react"

import { autocompletion, completionKeymap } from "@codemirror/autocomplete"
import { defaultKeymap, history, historyKeymap } from "@codemirror/commands"
import { SQLite, sql } from "@codemirror/lang-sql"
import { HighlightStyle, syntaxHighlighting } from "@codemirror/language"
import { Compartment, EditorState, Prec } from "@codemirror/state"
import { EditorView, keymap, placeholder } from "@codemirror/view"
import { tags } from "@lezer/highlight"
import { format } from "sql-formatter"

const highlighting = HighlightStyle.define([
    { tag: tags.keyword, color: "var(--tk-keyword)" },
    { tag: [tags.string, tags.special(tags.string)], color: "var(--tk-string)" },
    { tag: [tags.number, tags.bool, tags.null, tags.typeName], color: "var(--tk-type)" },
    { tag: tags.standard(tags.name), color: "var(--tk-function)" },
    { tag: [tags.lineComment, tags.blockComment], color: "var(--tk-comment)", fontStyle: "italic" },
    { tag: tags.special(tags.name), color: "var(--tk-property)" },
    { tag: [tags.name, tags.operator, tags.punctuation], color: "var(--tk-plain)" }
])

const theme = EditorView.theme({
    "&": { fontSize: "13px", backgroundColor: "transparent" },
    "&.cm-focused": { outline: "none" },
    ".cm-scroller": { fontFamily: "var(--font-mono, ui-monospace, monospace)", lineHeight: "1.55" },
    ".cm-content": { padding: "10px 0", minHeight: "96px", caretColor: "var(--foreground)" },
    ".cm-line": { padding: "0 12px" },
    ".cm-placeholder": { color: "var(--muted-foreground)" },
    ".cm-selectionBackground, &.cm-focused .cm-selectionBackground": { backgroundColor: "color-mix(in oklch, var(--ring) 30%, transparent)" },
    ".cm-tooltip": { border: "1px solid var(--border)", borderRadius: "8px", backgroundColor: "var(--popover)", color: "var(--popover-foreground)", overflow: "hidden" },
    ".cm-tooltip-autocomplete > ul": { fontFamily: "var(--font-mono, ui-monospace, monospace)", fontSize: "12px", maxHeight: "16em" },
    ".cm-tooltip-autocomplete > ul > li": { padding: "2px 8px" },
    ".cm-tooltip-autocomplete > ul > li[aria-selected]": { backgroundColor: "var(--muted)", color: "var(--foreground)" },
    ".cm-completionDetail": { color: "var(--muted-foreground)", fontStyle: "normal", marginLeft: "8px" },
    ".cm-completionMatchedText": { textDecoration: "none", fontWeight: "600" }
})

/** Table or view name to its column names, for completion. */
export type SqlSchema = Record<string, string[]>

/** Formats SQL in SQLite's dialect; SQL it cannot parse comes back unchanged. */
export function formatSql(text: string): string {
    try {
        return format(text, { language: "sqlite", keywordCase: "upper", tabWidth: 2 })
    } catch {
        return text
    }
}

type SqlEditorProps = {
    value: string
    onChange: (value: string) => void
    onRun: (value: string) => void
    schema: SqlSchema
}

/** SQLite-highlighted SQL input that completes table and column names: ⌘↵ runs it and ⇧⌥F formats it. */
export function SqlEditor({ value, onChange, onRun, schema }: SqlEditorProps) {
    const host = useRef<HTMLDivElement>(null)
    const view = useRef<EditorView | null>(null)
    const [language] = useState(() => new Compartment())
    // The editor is built once, so its handlers read the latest props through this.
    const props = useRef({ onChange, onRun })
    props.current = { onChange, onRun }

    useEffect(() => {
        const editor = new EditorView({
            parent: host.current!,
            state: EditorState.create({
                doc: value,
                extensions: [
                    history(),
                    language.of(sql({ dialect: SQLite, schema })),
                    autocompletion({ icons: false }),
                    syntaxHighlighting(highlighting),
                    theme,
                    placeholder("Write one read-only SQL statement"),
                    EditorView.lineWrapping,
                    EditorView.contentAttributes.of({ "aria-label": "SQL" }),
                    Prec.highest(
                        keymap.of([
                            { key: "Mod-Enter", run: target => (props.current.onRun(target.state.doc.toString()), true) },
                            { key: "Shift-Alt-f", run: target => (replace(target, formatSql(target.state.doc.toString())), true) }
                        ])
                    ),
                    keymap.of([...completionKeymap, ...defaultKeymap, ...historyKeymap]),
                    EditorView.updateListener.of(update => {
                        if (update.docChanged) props.current.onChange(update.state.doc.toString())
                    })
                ]
            })
        })
        view.current = editor
        return () => editor.destroy()
    }, [])

    useEffect(() => {
        view.current?.dispatch({ effects: language.reconfigure(sql({ dialect: SQLite, schema })) })
    }, [schema])

    useEffect(() => {
        if (view.current && view.current.state.doc.toString() !== value) replace(view.current, value)
    }, [value])

    return <div ref={host} />
}

function replace(view: EditorView, text: string) {
    view.dispatch({ changes: { from: 0, to: view.state.doc.length, insert: text } })
}
