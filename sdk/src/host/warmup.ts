import { pathToFileURL } from "node:url"

import type { SocketLookup } from "../actor/socketProtocol.js"

import type { DatabaseCall, DatabaseResult } from "./database.js"
import type { Invocation } from "./invocation.js"
import type { ActorExecutorReply } from "./protocol.js"
import { ResidentActor } from "./resident-actor.js"

/**
 * Takes the built-in warm-up actor in `artifact` through activation, calls and eviction against an in-memory
 * database, so a customer's first call finds the runtime compiled and its memory already touched.
 */
async function warmUp(artifact: string): Promise<void> {
    const actor = new ResidentActor({ actorEntrypointUrl: pathToFileURL(artifact).href, database: memoryDatabase })
    try {
        const [actorName] = await actor.ready()
        if (actorName === undefined) throw new Error("warm-up artifact exports no actor")
        actor.assign({ project_id: "warmup", actor_name: actorName, actor_id: "warmup" }, noActorCalls, () => {})
        let id = 0
        expect(await actor.handle({ type: "hydrate" }, invocation(++id)))
        for (const method of ["touch", "touch", "read"])
            expect(
                await actor.handle(
                    { type: "invoke", request_id: `warmup-${id}`, method, args: ["warm"] },
                    invocation(++id)
                )
            )
        expect(await actor.handle({ type: "evict", graceful: true }, invocation(++id)))
    } finally {
        actor.close()
    }
}

function memoryDatabase(call: DatabaseCall): DatabaseResult {
    switch (call.op) {
        case "exec":
            return { type: "rows", columns: [], rows: [] }
        case "fields":
            return { type: "fields", fields: {} }
        case "alarm":
            return { type: "alarm", timestamp_ms: null }
        default:
            return { type: "done" }
    }
}

function invocation(id: number): Invocation {
    return {
        id,
        allowNext: () => {},
        publish: () => {},
        connections: async () => [] as unknown as SocketLookup
    }
}

function expect(reply: ActorExecutorReply): void {
    if (reply.type === "failed") throw new Error(`warm-up call failed: ${reply.code}: ${reply.message}`)
}

async function noActorCalls(): Promise<never> {
    throw new Error("the warm-up actor makes no actor calls")
}

export { warmUp }
