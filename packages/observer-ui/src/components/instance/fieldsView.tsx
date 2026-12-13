import { useEffect, useState } from "react"
import { JsonView, defaultStyles } from "react-json-view-lite"

import { Braces, Search } from "lucide-react"

import type { DataClient } from "../../client/dataClient.js"
import { cn } from "../../lib/utils.js"
import { CopyJsonButton, JsonBlock } from "../ui/jsonView.js"
import { SegmentedControl } from "../ui/segmentedControl.js"
import { Skeleton } from "../ui/skeleton.js"

type Actor = { actorName: string; actorId: string }
type FieldKey = { name: string; type: string; bytes: number; items: number | null }
type Opened = { kind: "loading"; key: FieldKey } | { kind: "value"; key: FieldKey; value: unknown; raw: string | null } | { kind: "error"; key: FieldKey; message: string }

/** Values larger than this are shown as their first bytes of raw text. */
const maxShownBytes = 1 << 20

const keysSql = `SELECT f.name, json_type(f.value) AS type, octet_length(f.value) AS bytes,
  CASE json_type(f.value) WHEN 'array' THEN json_array_length(f.value) WHEN 'object' THEN (SELECT count(*) FROM json_each(f.value)) END AS items
FROM __terse_fields f ORDER BY f.name`

const treeStyle = {
    ...defaultStyles,
    container: "font-mono text-xs leading-relaxed",
    basicChildStyle: "pl-4",
    childFieldsContainer: "",
    label: "mr-1 text-(--tk-plain)",
    clickableLabel: "mr-1 cursor-pointer text-(--tk-plain)",
    stringValue: "text-(--tk-string) break-all",
    numberValue: "text-(--tk-type)",
    booleanValue: "text-(--tk-type)",
    nullValue: "text-muted-foreground",
    undefinedValue: "text-muted-foreground",
    otherValue: "text-foreground",
    punctuation: "text-muted-foreground",
    expandIcon: "mr-1 inline-block w-3 cursor-pointer text-muted-foreground after:content-['▸']",
    collapseIcon: "mr-1 inline-block w-3 cursor-pointer text-muted-foreground after:content-['▾']",
    collapsedContent: "cursor-pointer px-1 text-muted-foreground after:content-['…']"
}

/** The actor's fields as a key-value store: keys on the left, the opened key's value on the right. */
export function FieldsView({ client, actor }: { client: DataClient; actor: Actor }) {
    const [keys, setKeys] = useState<FieldKey[] | null>(null)
    const [truncated, setTruncated] = useState(false)
    const [error, setError] = useState<string | null>(null)
    const [filter, setFilter] = useState("")
    const [opened, setOpened] = useState<Opened | null>(null)
    const [mode, setMode] = useState<"tree" | "raw">("tree")

    useEffect(() => {
        client.query(actor, keysSql).then(
            result => {
                const listed = result.rows.map(([name, type, bytes, items]) => ({
                    name: String(name),
                    type: type === "true" || type === "false" ? "boolean" : String(type),
                    bytes: Number(bytes),
                    items: items === null ? null : Number(items)
                }))
                setKeys(listed)
                setTruncated(result.truncated)
                if (listed[0]) void open(listed[0])
            },
            failure => setError(message(failure))
        )
    }, [client, actor.actorName, actor.actorId])

    async function open(key: FieldKey) {
        setOpened({ kind: "loading", key })
        const large = key.bytes > maxShownBytes
        const column = large ? `substr(value, 1, ${maxShownBytes})` : "value"
        try {
            const result = await client.query(actor, `SELECT ${column} FROM __terse_fields WHERE name = '${key.name.replaceAll("'", "''")}'`)
            const text = String(result.rows[0]?.[0] ?? "null")
            setOpened(large ? { kind: "value", key, value: null, raw: text } : { kind: "value", key, value: JSON.parse(text), raw: null })
        } catch (failure) {
            setOpened({ kind: "error", key, message: message(failure) })
        }
    }

    if (error) return <p className="text-[13px] text-destructive">{error}</p>
    if (keys === null) return <KeysSkeleton />
    if (keys.length === 0)
        return (
            <div className="flex flex-col items-center gap-1.5 rounded-lg border border-dashed px-6 py-10 text-center">
                <Braces className="mb-1 size-5 text-muted-foreground" aria-hidden />
                <p className="text-[13px] font-medium">No fields yet</p>
                <p className="max-w-sm text-[13px] text-muted-foreground">Fields appear when the actor saves a persisted value.</p>
            </div>
        )

    const shown = keys.filter(key => key.name.toLowerCase().includes(filter.trim().toLowerCase()))
    const total = keys.reduce((sum, key) => sum + key.bytes, 0)
    return (
        <div className="flex flex-col gap-2">
            <p className="text-xs text-muted-foreground tabular-nums">
                {truncated ? `First ${keys.length.toLocaleString()} keys` : `${keys.length} ${keys.length === 1 ? "key" : "keys"}`} · {formatBytes(total)}
                {truncated && " · query __terse_fields to see the rest"}
            </p>
            <div className="grid min-h-80 overflow-hidden rounded-lg border md:grid-cols-[260px_minmax(0,1fr)]">
                <div className="flex min-w-0 flex-col border-b md:border-r md:border-b-0">
                    <label className="flex items-center gap-2 border-b px-3 py-2">
                        <Search className="size-3.5 text-muted-foreground" aria-hidden />
                        <input
                            className="w-full bg-transparent text-[13px] outline-none placeholder:text-muted-foreground"
                            placeholder="Filter keys"
                            value={filter}
                            onChange={event => setFilter(event.target.value)}
                        />
                    </label>
                    <ul className="max-h-96 overflow-auto py-1" aria-label="Field keys">
                        {shown.map(key => (
                            <li key={key.name}>
                                <button
                                    type="button"
                                    aria-current={opened?.key.name === key.name || undefined}
                                    onClick={() => void open(key)}
                                    className="flex w-full items-center gap-2 px-3 py-1.5 text-left hover:bg-muted aria-current:bg-muted"
                                >
                                    <span className="min-w-0 flex-1 truncate font-mono text-[12px]">{key.name}</span>
                                    <span className="text-[11px] text-muted-foreground">{key.type}</span>
                                    <span className="w-14 text-right text-[11px] text-muted-foreground tabular-nums">{formatBytes(key.bytes)}</span>
                                </button>
                            </li>
                        ))}
                        {shown.length === 0 && <li className="px-3 py-6 text-center text-[13px] text-muted-foreground">No keys match.</li>}
                    </ul>
                </div>
                <div className="min-w-0 p-4">{opened ? <ValuePanel opened={opened} mode={mode} onMode={setMode} /> : <p className="text-[13px] text-muted-foreground">Select a key.</p>}</div>
            </div>
        </div>
    )
}

function ValuePanel({ opened, mode, onMode }: { opened: Opened; mode: "tree" | "raw"; onMode: (mode: "tree" | "raw") => void }) {
    const { key } = opened
    return (
        <div className="flex flex-col gap-3">
            <div className="flex flex-wrap items-start justify-between gap-3">
                <div className="min-w-0">
                    <p className="truncate font-mono text-[13px] font-medium">{key.name}</p>
                    <p className="mt-0.5 text-xs text-muted-foreground tabular-nums">
                        {key.type}
                        {key.items !== null && ` · ${key.items} ${key.type === "array" ? (key.items === 1 ? "item" : "items") : key.items === 1 ? "field" : "fields"}`} · {formatBytes(key.bytes)}
                    </p>
                </div>
                {opened.kind === "value" && opened.raw === null && (
                    <div className="flex items-center gap-2">
                        <SegmentedControl
                            label="Value view"
                            value={mode}
                            onChange={onMode}
                            options={[
                                { value: "tree", label: "Tree" },
                                { value: "raw", label: "Raw" }
                            ]}
                        />
                        <CopyJsonButton value={opened.value} />
                    </div>
                )}
            </div>
            {opened.kind === "loading" && (
                <div className="flex flex-col gap-1.5" aria-busy>
                    {[0, 1, 2].map(index => (
                        <Skeleton key={index} className="h-4 w-2/3" />
                    ))}
                </div>
            )}
            {opened.kind === "error" && <p className="text-[13px] text-destructive">{opened.message}</p>}
            {opened.kind === "value" &&
                (opened.raw !== null ? (
                    <>
                        <p className="text-xs text-muted-foreground">Large value: {formatBytes(key.bytes)}. Showing the first 1 MiB as text. Export the database to see all of it.</p>
                        <pre className="max-h-96 overflow-auto rounded-lg border px-3.5 py-2.5 font-mono text-xs break-all whitespace-pre-wrap">{opened.raw}</pre>
                    </>
                ) : mode === "raw" ? (
                    <JsonBlock value={opened.value} />
                ) : isContainer(opened.value) ? (
                    <div className="max-h-96 overflow-auto rounded-lg border px-3.5 py-2.5">
                        <JsonView data={opened.value} style={treeStyle} shouldExpandNode={level => level < 2} />
                    </div>
                ) : (
                    <JsonBlock value={opened.value} />
                ))}
        </div>
    )
}

function KeysSkeleton() {
    return (
        <div className="grid min-h-80 overflow-hidden rounded-lg border md:grid-cols-[260px_minmax(0,1fr)]" aria-busy>
            <div className="flex flex-col gap-2 p-3 md:border-r">
                {[0, 1, 2, 3].map(index => (
                    <Skeleton key={index} className={cn("h-5", index % 2 ? "w-3/4" : "w-full")} />
                ))}
            </div>
            <div className="p-4">
                <Skeleton className="h-4 w-40" />
            </div>
        </div>
    )
}

function isContainer(value: unknown): value is object {
    return typeof value === "object" && value !== null
}

function formatBytes(bytes: number): string {
    if (bytes < 1024) return `${bytes} B`
    if (bytes < 1024 ** 2) return `${(bytes / 1024).toFixed(1)} KiB`
    return `${(bytes / 1024 ** 2).toFixed(1)} MiB`
}

function message(error: unknown): string {
    return (error instanceof Error ? error.message : String(error)).split("\n")[0]!
}
