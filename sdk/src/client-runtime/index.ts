export { createActorStub, createActorTransport } from "./stub.js"
export { createActorSessionTransport, ActorSessionRejectedError } from "./session.js"
export { connectActor } from "./connection.js"
export type { ActorConnection, ActorConnectionEventMap, ActorConnectionOptions } from "./connection.js"
export type { ActorSession, ActorSessionTransportOptions, ActorSessionTransport } from "./session.js"
export type { ActorRpcTransport, DurableActorsClientOptions } from "./stub.js"
export { ActorInvocationError } from "./errors.js"
export { SocketProxy } from "./proxy.js"
export type {
    ProxyActor,
    RevokedSessions,
    SessionAuthorization,
    SessionRevocation,
    SocketGrant,
    SocketProxyDependencies,
    SocketProxyOptions
} from "./proxy.js"
