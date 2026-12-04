import { ActorInvocationError, ActorSessionRejectedError, errorMessage } from "./errors.js"
import { isRecord, parseActorHostReply } from "./http.js"
import type { ActorSession } from "./session.js"
import { validateActorComponent, validateOrigin } from "./settings.js"
import type { ActorRpcTransport } from "./stub.js"

export interface ActorConnectionOptions {
    readonly actorName: string
    readonly actorId: string
    /** Fetches a session for this actor from your backend. Throw ActorSessionRejectedError to stop reconnecting. */
    readonly getSession: () => Promise<ActorSession>
}

export interface ActorConnectionDependencies {
    readonly WebSocket?: new (url: string, protocols: string[]) => WebSocket
    readonly now?: () => number
    readonly schedule?: (callback: () => void, delayMs: number) => () => void
    readonly random?: () => number
}

export interface ActorConnectionEvents {
    readonly message: unknown
    readonly open: undefined
    readonly close: { readonly code: number; readonly reason: string }
}

export type ActorConnectionStatus = "connecting" | "open" | "closed"

interface PendingCall {
    readonly resolve: (value: unknown) => void
    readonly reject: (error: Error) => void
    sent: boolean
}

/**
 * One WebSocket to one actor, opened with a session from your backend. It carries method calls
 * and actor messages, which the actor handles in the order they are sent. The session is renewed
 * on the open socket 30 seconds before it expires.
 *
 * After a drop it reconnects, unless the gateway closed it with a code from 4000 to 4099.
 * Calls in flight during a drop fail with `outcome_unknown` and are not resent; calls made
 * while disconnected are sent once it reconnects.
 */
export class ActorConnection implements ActorRpcTransport {
    status: ActorConnectionStatus = "connecting"
    private socket: WebSocket | undefined
    private readonly outbox: { frame: string; call?: number }[] = []
    private readonly calls = new Map<number, PendingCall>()
    private readonly listeners = new Map<keyof ActorConnectionEvents, Set<(value: never) => void>>()
    private nextCall = 0
    private attempts = 0
    private cancelTimer: (() => void) | undefined
    private readonly WebSocket: new (url: string, protocols: string[]) => WebSocket
    private readonly now: () => number
    private readonly schedule: (callback: () => void, delayMs: number) => () => void
    private readonly random: () => number

    constructor(
        private readonly options: ActorConnectionOptions,
        dependencies: ActorConnectionDependencies = {}
    ) {
        validateActorComponent("actor name", options.actorName)
        validateActorComponent("actor ID", options.actorId)
        this.WebSocket = dependencies.WebSocket ?? globalThis.WebSocket
        this.now = dependencies.now ?? Date.now
        this.schedule =
            dependencies.schedule ??
            ((callback, delayMs) => {
                const timer = setTimeout(callback, delayMs)
                return () => clearTimeout(timer)
            })
        this.random = dependencies.random ?? Math.random
        void this.connect()
    }

    on<Event extends keyof ActorConnectionEvents>(
        event: Event,
        listener: (value: ActorConnectionEvents[Event]) => void
    ): () => void {
        const listeners = this.listeners.get(event) ?? new Set()
        listeners.add(listener)
        this.listeners.set(event, listeners)
        return () => listeners.delete(listener)
    }

    /** Sends a message to the actor's `onMessage`. */
    send(message: unknown): void {
        if (this.status === "closed") throw new Error("Actor connection is closed")
        this.write({ frame: JSON.stringify(message) })
    }

    invoke(actorName: string, actorId: string, method: string, args: readonly unknown[]): Promise<unknown> {
        if (actorName !== this.options.actorName || actorId !== this.options.actorId)
            throw new Error(`This connection is for ${this.options.actorName}/${this.options.actorId}`)
        if (this.status === "closed") return Promise.reject(new Error("Actor connection is closed"))
        const call = ++this.nextCall
        return new Promise((resolve, reject) => {
            this.calls.set(call, { resolve, reject, sent: false })
            this.write({ frame: JSON.stringify({ $call: call, method, args }), call })
        })
    }

    close(): void {
        this.stop(1000, "closed by client")
        this.socket?.close(1000)
    }

    private get stopped(): boolean {
        return this.status === "closed"
    }

    private async connect(): Promise<void> {
        this.status = "connecting"
        let session: ActorSession
        try {
            session = await this.options.getSession()
        } catch (error) {
            if (this.stopped) return
            if (error instanceof ActorSessionRejectedError) this.stop(4001, errorMessage(error))
            else this.retry()
            return
        }
        if (this.stopped) return
        let socket: WebSocket
        try {
            socket = new this.WebSocket(socketUrl(session, this.options), ["durable-actors", session.token])
        } catch (error) {
            this.stop(4000, errorMessage(error))
            return
        }
        this.socket = socket
        socket.onopen = () => this.opened(session)
        socket.onmessage = event => this.receive(String(event.data))
        socket.onclose = event => this.dropped(socket, event.code, event.reason)
    }

    private opened(session: ActorSession): void {
        this.status = "open"
        this.attempts = 0
        for (const item of this.outbox.splice(0)) this.write(item)
        this.scheduleRenewal(session.expiresAtMs)
        this.emit("open", undefined)
    }

    private write(item: { frame: string; call?: number }): void {
        if (this.status !== "open" || !this.socket) {
            this.outbox.push(item)
            return
        }
        if (item.call !== undefined) {
            const call = this.calls.get(item.call)
            if (!call) return
            call.sent = true
        }
        this.socket.send(item.frame)
    }

    private receive(data: string): void {
        let message: unknown = data
        try {
            message = JSON.parse(data)
        } catch {}
        if (isRecord(message) && Object.hasOwn(message, "$auth")) return
        if (isRecord(message) && typeof message.$call === "number") {
            this.settle(message.$call, message.outcome)
            return
        }
        this.emit("message", message)
    }

    private settle(id: number, outcome: unknown): void {
        const call = this.calls.get(id)
        if (!call) return
        this.calls.delete(id)
        try {
            const reply = parseActorHostReply(outcome)
            if (reply.type === "completed") call.resolve(reply.result)
            else if (reply.type === "failed")
                call.reject(new ActorInvocationError(reply.code, String(id), reply.message))
            else call.reject(new ActorInvocationError("unavailable", String(id), "the actor did not run the call"))
        } catch (error) {
            call.reject(error as Error)
        }
    }

    private dropped(socket: WebSocket, code: number, reason: string): void {
        if (socket !== this.socket) return
        this.socket = undefined
        this.cancelTimer?.()
        for (const [id, call] of this.calls)
            if (call.sent) {
                this.calls.delete(id)
                call.reject(
                    new ActorInvocationError(
                        "outcome_unknown",
                        String(id),
                        "the connection closed before the call's outcome arrived"
                    )
                )
            }
        if (this.status === "closed") return
        if (code >= 4000 && code < 4100) return this.stop(code, reason)
        this.emit("close", { code, reason })
        if (code >= 4100 && code < 4200) void this.connect()
        else this.retry()
    }

    private retry(): void {
        this.status = "connecting"
        const delayMs = Math.min(10_000, 250 * 2 ** this.attempts++) * (0.8 + 0.4 * this.random())
        this.cancelTimer = this.schedule(() => void this.connect(), delayMs)
    }

    private scheduleRenewal(expiresAtMs: number): void {
        this.cancelTimer?.()
        const delayMs = Math.max(1_000, expiresAtMs - this.now() - 30_000)
        this.cancelTimer = this.schedule(() => void this.renew(expiresAtMs), delayMs)
    }

    private async renew(expiresAtMs: number): Promise<void> {
        const socket = this.socket
        let session: ActorSession
        try {
            session = await this.options.getSession()
        } catch (error) {
            if (socket !== this.socket || this.stopped) return
            if (error instanceof ActorSessionRejectedError) this.close()
            else if (expiresAtMs - this.now() > 5_000)
                this.cancelTimer = this.schedule(() => void this.renew(expiresAtMs), 5_000)
            return
        }
        if (!socket || socket !== this.socket || this.stopped) return
        socket.send(JSON.stringify({ $auth: session.token }))
        this.scheduleRenewal(session.expiresAtMs)
    }

    private stop(code: number, reason: string): void {
        if (this.status === "closed") return
        this.status = "closed"
        this.cancelTimer?.()
        for (const [id, call] of this.calls)
            call.reject(new ActorInvocationError("unavailable", String(id), `the connection closed: ${reason}`))
        this.calls.clear()
        this.outbox.length = 0
        this.emit("close", { code, reason })
    }

    private emit<Event extends keyof ActorConnectionEvents>(event: Event, value: ActorConnectionEvents[Event]): void {
        for (const listener of this.listeners.get(event) ?? []) (listener as (value: unknown) => void)(value)
    }
}

/** Opens a connection to one actor for a browser or another untrusted client. */
export function connectActor(options: ActorConnectionOptions): ActorConnection {
    return new ActorConnection(options)
}

function socketUrl(session: ActorSession, options: ActorConnectionOptions): string {
    const url = new URL("/v1/socket", validateOrigin(session.controlPlaneUrl))
    if (url.protocol !== "https:" && !["localhost", "127.0.0.1", "[::1]"].includes(url.hostname))
        throw new Error("Actor sessions require HTTPS outside localhost")
    url.protocol = url.protocol === "https:" ? "wss:" : "ws:"
    url.searchParams.set("project", session.projectId)
    url.searchParams.set("actorName", options.actorName)
    url.searchParams.set("actorId", options.actorId)
    return url.toString()
}
