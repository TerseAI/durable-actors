import { renderToStaticMarkup } from "react-dom/server"
import { MemoryRouter } from "react-router"

import { expect, test } from "bun:test"
import { JSDOM } from "jsdom"

import { DrawerProvider } from "../src/client/DrawerContext.js"
import { RequestDetails } from "../src/components/instance/requestDetails.js"
import { Drawer } from "../src/components/ui/drawer.js"
import type { RequestTrace } from "../src/types/Requests.js"

function renderRequest(overrides: Partial<RequestTrace>) {
    const call: RequestTrace = {
        sequence: 1,
        eventId: "event",
        hostId: "host",
        sessionId: "session",
        requestId: "request",
        actorName: "Room",
        actorId: "room",
        kind: "method",
        operation: "read",
        connectionId: null,
        startedAtMs: 0,
        routingMs: 0,
        durationMs: 50,
        queueWaitMs: 20,
        hostState: "warm",
        outcome: "completed",
        ...overrides
    }
    const markup = renderToStaticMarkup(
        <MemoryRouter>
            <DrawerProvider>
                <Drawer>
                    <RequestDetails call={call} blocker={undefined} onShowLogs={() => {}} />
                </Drawer>
            </DrawerProvider>
        </MemoryRouter>
    )
    return new JSDOM(markup).window.document.body
}

function timing(body: HTMLElement, label: string) {
    const element = Array.from(body.querySelectorAll("div")).find(element => element.textContent === label)
    return element?.nextElementSibling?.textContent
}

test("includes cold-start time without counting queue wait twice", () => {
    const body = renderRequest({ hostState: "cold", routingMs: 150 })
    expect(timing(body, "Overall")).toBe("200ms")
    expect(timing(body, "Routing & startup")).toBe("150ms")
    expect(timing(body, "Queue wait")).toBe("20ms")
    expect(timing(body, "In actor")).toBe("30ms")
    expect(body.querySelector("[data-slot=queue-stripes]")?.getAttribute("style")).toBe("width:10%")
})

test("preserves the breakdown for a warm request with no routing time", () => {
    const body = renderRequest({})
    expect(timing(body, "Overall")).toBe("50ms")
    expect(timing(body, "Routing & startup")).toBe("0ms")
    expect(timing(body, "Queue wait")).toBe("20ms")
    expect(timing(body, "In actor")).toBe("30ms")
})

test("does not report actor execution for a request that never began processing", () => {
    const body = renderRequest({ outcome: "rejected", routingMs: 25, queueWaitMs: null })
    expect(timing(body, "Overall")).toBe("75ms")
    expect(timing(body, "Routing & startup")).toBe("25ms")
    expect(timing(body, "At host")).toBe("50ms")
    expect(timing(body, "In actor")).toBeUndefined()
    expect(body.textContent).toContain("Did not begin processing.")
})
