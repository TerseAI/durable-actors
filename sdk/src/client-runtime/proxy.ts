import { ActorProtocolError, ActorSerializationError, ActorValidationError } from "./errors.js"
import { isRecord } from "./http.js"
import type { ActorSession } from "./session.js"
import {
    authorizationHeaders,
    configuredSettings,
    environmentSettings,
    projectActorPath,
    validateActorComponent
} from "./settings.js"

/** Overrides for the backend's DURABLE_ACTORS environment settings. */
interface SocketProxyOptions {
    readonly projectId?: string
    readonly controlPlaneUrl?: string
    readonly apiKey?: string
    /** Defaults to 180000 ms; accepts 1000–600000 ms. */
    readonly setupTimeoutMs?: number
}

interface SocketProxyDependencies {
    readonly fetch?: typeof globalThis.fetch
}

interface ProxyActor<Metadata = unknown> {
    readonly types?: Metadata
}

/** Actor access your backend has already authorized. */
type SocketAuthorization<Actors extends Record<string, ProxyActor>> = {
    [Name in keyof Actors & string]: {
        readonly actorName: Name
        readonly actorId: string
        readonly metadata: Actors[Name] extends ProxyActor<infer Metadata> ? Metadata : never
        readonly homeRegion?: string
    }
}[keyof Actors & string]

/** One actor a browser may call directly for a few minutes, on behalf of `subject`. */
type SessionAuthorization<Actors extends Record<string, ProxyActor>> = {
    [Name in keyof Actors & string]: {
        readonly actorName: Name
        readonly actorId: string
        /** Your user's ID. The actor reads it as `this.caller.subject`. */
        readonly subject: string
        /** JSON the actor reads as `this.caller.metadata`, such as the user's role. */
        readonly metadata?: unknown
        /** Defaults to 300000 ms, the longest a session lasts; accepts 10000–300000 ms. */
        readonly ttlMs?: number
    }
}[keyof Actors & string]

/** Sessions to refuse on one actor: one user's, or every user's when `subject` is omitted. */
type SessionRevocation<Actors extends Record<string, ProxyActor>> = {
    [Name in keyof Actors & string]: {
        readonly actorName: Name
        readonly actorId: string
        readonly subject?: string
    }
}[keyof Actors & string]

/** Sessions issued before this time, in Unix milliseconds, are refused. */
interface RevokedSessions {
    revokedBeforeMs: number
}

/** Browser connection URL and admission deadline in Unix milliseconds. Treat the URL as a credential. */
interface SocketGrant {
    websocketUrl: string
    homeRegion: string
    connectByMs: number
}

/** Issues browser connection URLs and actor sessions from your backend. */
class SocketProxy<Actors extends Record<string, ProxyActor>> {
    private readonly projectId: string
    private readonly origin: string
    private readonly apiKey: string | undefined
    private readonly setupTimeoutMs: number
    private readonly fetchRequest: typeof globalThis.fetch

    constructor(
        private readonly actors: Actors,
        options: SocketProxyOptions = {},
        dependencies: SocketProxyDependencies = {}
    ) {
        this.setupTimeoutMs = options.setupTimeoutMs ?? 180000
        if (!Number.isSafeInteger(this.setupTimeoutMs) || this.setupTimeoutMs < 1000 || this.setupTimeoutMs > 600000)
            throw new Error("Socket setup timeout must be between one second and ten minutes")
        const settings = configuredSettings(proxySettings(options))
        this.origin = settings.controlPlaneUrl
        this.apiKey = settings.credential
        this.projectId = settings.projectId
        this.fetchRequest = dependencies.fetch ?? ((input, init) => globalThis.fetch(input, init))
    }

    /**
     * Call after authenticating the user and checking actor access.
     * Pass `websocketUrl` to the browser's `new WebSocket()`.
     */
    async handle(authorization: SocketAuthorization<Actors>): Promise<SocketGrant> {
        const actorName = validateActorComponent("actor name", authorization.actorName)
        const actorId = validateActorComponent("actor ID", authorization.actorId)
        if (!Object.hasOwn(this.actors, actorName)) throw new Error(`Unknown actor name: ${actorName}`)
        const metadata = socketMetadata(authorization.metadata)
        const homeRegion =
            authorization.homeRegion === undefined
                ? undefined
                : validateActorComponent("home region", authorization.homeRegion)
        const response = await this.fetchRequest(
            `${this.origin}${projectActorPath(this.projectId, actorName, actorId)}/find-websocket`,
            {
                method: "POST",
                redirect: "manual",
                headers: { ...authorizationHeaders(this.apiKey), "content-type": "application/json" },
                body: JSON.stringify({ metadata, homeRegion }),
                signal: AbortSignal.timeout(this.setupTimeoutMs)
            }
        )
        if (!response.ok) throw new Error(`WebSocket authorization could not be issued (HTTP ${response.status})`)
        return socketGrant(await response.json())
    }

    /**
     * Call after authenticating the user and checking actor access. Needs the administrative secret.
     * Return the session to the browser's `connectActor({ getSession })` or `createActorSessionTransport({ getSession })`.
     */
    async prepareSession(authorization: SessionAuthorization<Actors>): Promise<ActorSession> {
        const actorName = validateActorComponent("actor name", authorization.actorName)
        if (!Object.hasOwn(this.actors, actorName)) throw new Error(`Unknown actor name: ${actorName}`)
        const ttlMs = authorization.ttlMs ?? 300_000
        if (!Number.isSafeInteger(ttlMs) || ttlMs < 10_000 || ttlMs > 300_000)
            throw new Error("Session lifetime must be between ten seconds and five minutes")
        const response = await this.fetchRequest(
            `${this.origin}/v1/projects/${encodeURIComponent(this.projectId)}/sessions`,
            {
                method: "POST",
                redirect: "manual",
                headers: { ...authorizationHeaders(this.apiKey), "content-type": "application/json" },
                body: JSON.stringify({
                    subject: authorization.subject,
                    expiresAtMs: Date.now() + ttlMs,
                    actorName,
                    actorId: validateActorComponent("actor ID", authorization.actorId),
                    metadata: authorization.metadata
                }),
                signal: AbortSignal.timeout(this.setupTimeoutMs)
            }
        )
        if (!response.ok) throw new Error(`Actor session could not be issued (HTTP ${response.status})`)
        return actorSession(await response.json(), this.projectId, this.origin)
    }

    /**
     * Ends a user's access to one actor before their sessions expire. Needs the administrative secret.
     * Their open sockets close with code 4004 and their earlier sessions are refused. Sessions
     * issued after this resolves work, so a backend can revoke and then issue a new session.
     */
    async revokeSessions(revocation: SessionRevocation<Actors>): Promise<RevokedSessions> {
        const actorName = validateActorComponent("actor name", revocation.actorName)
        if (!Object.hasOwn(this.actors, actorName)) throw new Error(`Unknown actor name: ${actorName}`)
        const actorId = validateActorComponent("actor ID", revocation.actorId)
        const response = await this.fetchRequest(
            `${this.origin}${projectActorPath(this.projectId, actorName, actorId)}/revoke-sessions`,
            {
                method: "POST",
                redirect: "manual",
                headers: { ...authorizationHeaders(this.apiKey), "content-type": "application/json" },
                body: JSON.stringify({ subject: revocation.subject }),
                signal: AbortSignal.timeout(this.setupTimeoutMs)
            }
        )
        if (!response.ok) throw new Error(`Actor sessions could not be revoked (HTTP ${response.status})`)
        return revokedSessions(await response.json())
    }
}

function proxySettings(options: SocketProxyOptions) {
    const environment = environmentSettings()
    const controlPlaneUrl = options.controlPlaneUrl ?? environment.controlPlaneUrl
    const apiKey = options.apiKey ?? environment.apiKey
    return {
        projectId: options.projectId ?? environment.projectId,
        controlPlaneUrl: controlPlaneUrl ?? "http://127.0.0.1:7100",
        apiKey
    }
}

export { SocketProxy }
export type {
    ProxyActor,
    RevokedSessions,
    SessionAuthorization,
    SessionRevocation,
    SocketAuthorization,
    SocketGrant,
    SocketProxyDependencies,
    SocketProxyOptions
}

function socketGrant(value: unknown): SocketGrant {
    if (
        !isRecord(value) ||
        typeof value.websocketUrl !== "string" ||
        !URL.canParse(value.websocketUrl) ||
        !/^wss?:$/u.test(new URL(value.websocketUrl).protocol) ||
        typeof value.homeRegion !== "string" ||
        !value.homeRegion ||
        !Number.isSafeInteger(value.connectByMs)
    )
        throw new ActorProtocolError("invalid WebSocket authorization response")
    return {
        websocketUrl: value.websocketUrl,
        homeRegion: value.homeRegion,
        connectByMs: value.connectByMs as number
    }
}

function actorSession(value: unknown, projectId: string, controlPlaneUrl: string): ActorSession {
    if (!isRecord(value) || typeof value.token !== "string" || !Number.isSafeInteger(value.expiresAtMs))
        throw new ActorProtocolError("invalid actor session response")
    // The runtime's public URL, which browsers reach even when this backend uses an internal address.
    const publicUrl = typeof value.controlPlaneUrl === "string" ? value.controlPlaneUrl : controlPlaneUrl
    return { projectId, controlPlaneUrl: publicUrl, token: value.token, expiresAtMs: value.expiresAtMs as number }
}

function revokedSessions(value: unknown): RevokedSessions {
    if (!isRecord(value) || !Number.isSafeInteger(value.revokedBeforeMs))
        throw new ActorProtocolError("invalid session revocation response")
    return { revokedBeforeMs: value.revokedBeforeMs as number }
}

function socketMetadata(value: unknown): unknown {
    let encoded: string
    try {
        encoded = JSON.stringify(value)
        if (!isJsonValue(value)) throw new Error("invalid JSON value")
    } catch (error) {
        throw new ActorSerializationError("socket metadata must be a JSON value", { cause: error })
    }
    if (new TextEncoder().encode(encoded).length > 16 * 1024)
        throw new ActorValidationError("socket metadata exceeds 16384 bytes")
    return value
}

function isJsonValue(value: unknown): boolean {
    if (value === null || typeof value === "string" || typeof value === "boolean") return true
    if (typeof value === "number") return Number.isFinite(value)
    if (Array.isArray(value)) return Array.from(value).every(isJsonValue)
    return (
        isRecord(value) &&
        [Object.prototype, null].includes(Object.getPrototypeOf(value)) &&
        Object.values(value).every(isJsonValue)
    )
}
