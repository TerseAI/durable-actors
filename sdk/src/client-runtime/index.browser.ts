import type { SocketProxy as ServerProxy } from "./proxy.js"
import { createActorStub as sessionStub } from "./stub.js"
import type { createActorTransport as ServerTransport } from "./stub.js"

// Browsers call actors only through a session transport, which never holds the project secret.
const createActorStub: typeof sessionStub = (actorName, actorId, methods, transport) => {
    if (transport === undefined)
        throw new Error("actors must be used on the server, or with an actor session transport")
    return sessionStub(actorName, actorId, methods, transport)
}

const createActorTransport: typeof ServerTransport = () => {
    throw new Error("actors must be used on the server")
}

const SocketProxy = class {
    constructor() {
        throw new Error("ActorProxy must be used on the server")
    }
} as unknown as typeof ServerProxy

export { createActorStub, createActorTransport, SocketProxy }
export { createActorSessionTransport } from "./session.js"
export { connectActor } from "./connection.js"
export type {
    ActorConnection,
    ActorConnectionEvents,
    ActorConnectionOptions,
    ActorConnectionStatus
} from "./connection.js"
export { ActorInvocationError, ActorSessionRejectedError } from "./errors.js"
export type { ActorSession, ActorSessionTransportOptions, ActorSessionTransport } from "./session.js"
