import { AsyncLocalStorage } from "node:async_hooks"

import type { JsonValue } from "../json.js"

/** Who a call made with a scoped actor session runs for. */
interface ActorCaller {
    /** The session's subject, such as your user ID. */
    readonly subject: string
    /** The metadata your backend put in the session, or `null`. */
    readonly metadata: JsonValue
}

const callers = new AsyncLocalStorage<ActorCaller | undefined>()

function runWithActorCaller<T>(caller: ActorCaller | undefined, operation: () => T): T {
    return callers.run(caller, operation)
}

function currentActorCaller(): ActorCaller | undefined {
    return callers.getStore()
}

export { currentActorCaller, runWithActorCaller }
export type { ActorCaller }
