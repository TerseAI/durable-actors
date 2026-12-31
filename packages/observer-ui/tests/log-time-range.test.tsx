import type { ReactNode } from "react"

import { afterAll, afterEach, expect, mock, spyOn, test } from "bun:test"
import { JSDOM } from "jsdom"

import type { EntryRecord } from "../src/types/Entries.js"
import type { ActorLog } from "../src/types/Logs.js"

const dom = new JSDOM("<!doctype html><html><body></body></html>", { url: "http://localhost", pretendToBeVisual: true })
const globals = {
    window: dom.window,
    document: dom.window.document,
    HTMLElement: dom.window.HTMLElement,
    Event: dom.window.Event,
    MutationObserver: dom.window.MutationObserver,
    IS_REACT_ACT_ENVIRONMENT: true
}
const previous = new Map([...Object.keys(globals), "EventSource"].map(key => [key, Object.getOwnPropertyDescriptor(globalThis, key)]))
Object.assign(globalThis, globals)

const { act, cleanup, renderHook, waitFor } = await import("@testing-library/react")
const { SWRConfig } = await import("swr")
const { DataProvider } = await import("../src/client/DatatContext.js")
const { TimeRangeProvider, useSetTimeRange, useTimeWindow } = await import("../src/client/TimeRangeContext.js")
const { HttpObserverClient } = await import("../src/client/observerClient.js")
const { useEntries } = await import("../src/hooks/useEntries.js")
const { emptyHistogram } = await import("../src/lib/entries.js")
const { emptyQuery } = await import("../src/lib/query.js")

const sources: TestEventSource[] = []

class TestEventSource {
    private readonly listeners = new Map<string, ((event: { data: string }) => void)[]>()

    constructor(readonly url: string) {
        sources.push(this)
    }

    addEventListener(type: string, listener: (event: { data: string }) => void) {
        this.listeners.set(type, [...(this.listeners.get(type) ?? []), listener])
    }

    close() {}

    emitLogs(logs: ActorLog[]) {
        for (const listener of this.listeners.get("log") ?? []) listener({ data: JSON.stringify(logs) })
    }
}

globalThis.EventSource = TestEventSource as unknown as typeof EventSource

afterEach(() => {
    cleanup()
    sources.length = 0
    mock.restore()
})

afterAll(() => {
    dom.window.close()
    for (const [key, descriptor] of previous) {
        if (descriptor) Object.defineProperty(globalThis, key, descriptor)
        else Reflect.deleteProperty(globalThis, key)
    }
})

function log(logId: string, timestampMs: number): ActorLog {
    return { logId, actorName: "Room", actorId: "one", requestId: null, timestampMs, level: "info", message: logId }
}

function observeLogs(history: ActorLog[] = []) {
    const client = HttpObserverClient.prototype
    spyOn(client, "listEntries").mockImplementation(async (_filter, bounds) => ({
        records: history.filter(item => item.timestampMs >= bounds.fromMs && item.timestampMs <= bounds.toMs).map((item): EntryRecord => ({ type: "log", item })),
        nextCursor: null,
        cutoffMs: null
    }))
    spyOn(client, "getEntryHistogram").mockImplementation(async (_filter, bounds, bucketMs) => emptyHistogram(bounds, bucketMs))
    spyOn(client, "listResidency").mockResolvedValue({ periods: [], truncated: false })
    spyOn(client, "getRequestHistogram").mockImplementation(async (_filter, bounds, bucketMs) => ({ fromMs: bounds.fromMs, bucketMs, buckets: [] }))

    function Wrapper({ children }: { children: ReactNode }) {
        return (
            <SWRConfig value={{ provider: () => new Map(), dedupingInterval: 0 }}>
                <TimeRangeProvider initialRange={{ mode: "live", durationMs: 60_000 }}>
                    <DataProvider baseUrl="/probe">{children}</DataProvider>
                </TimeRangeProvider>
            </SWRConfig>
        )
    }

    return renderHook(
        () => ({
            logs: useEntries("/probe", useTimeWindow(), { actorName: "Room", actorId: "one", query: emptyQuery }),
            setRange: useSetTimeRange()
        }),
        { wrapper: Wrapper }
    )
}

async function streamLogs(logs: ActorLog[]) {
    const source = sources.find(source => source.url.includes("logs"))
    if (!source) throw new Error("No log event stream")
    await act(async () => {
        source.emitLogs(logs)
        await new Promise(resolve => setTimeout(resolve, 100))
    })
}

test("filters cached live logs by the historical range without losing its boundary entries", async () => {
    const now = Date.now()
    const fromMs = now - 40_000
    const toMs = now - 20_000
    const { result } = observeLogs([log("historical", now - 30_000)])
    await waitFor(() => expect(result.current.logs.entries?.map(entry => entry.key)).toEqual(["log:historical"]))

    await streamLogs([log("before", fromMs - 1), log("start", fromMs), log("end", toMs), log("after", toMs + 1)])
    await waitFor(() => expect(result.current.logs.entries).toHaveLength(5))
    await act(async () => result.current.setRange({ mode: "static", fromMs, toMs }))
    await waitFor(() => expect(result.current.logs.entries?.map(entry => entry.key)).toEqual(["log:end", "log:historical", "log:start"]))
})

test("drops expired cached logs when the live window shrinks and still shows fresh live logs", async () => {
    const now = Date.now()
    const { result } = observeLogs()
    await waitFor(() => expect(result.current.logs.entries).toEqual([]))
    await streamLogs([log("expired", now - 30_000), log("fresh", now - 1_000)])
    await waitFor(() => expect(result.current.logs.entries?.map(entry => entry.key)).toEqual(["log:fresh", "log:expired"]))

    await act(async () => result.current.setRange({ mode: "live", durationMs: 10_000 }))
    await waitFor(() => expect(result.current.logs.entries?.map(entry => entry.key)).toEqual(["log:fresh"]))
    await streamLogs([log("just-arrived", Date.now())])
    await waitFor(() => expect(result.current.logs.entries?.map(entry => entry.key)).toEqual(["log:just-arrived", "log:fresh"]))
})
