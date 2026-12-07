import type { Socket } from "node:net"
import { isAbsolute } from "node:path"
import { z } from "zod"

import { ActorSession, connectSocket, parseHostSettings } from "./actor-host.js"
import { warmUp } from "./warmup.js"

/** Starts before it is known whose code it will run, so that the runtime is already loaded when it is told. */
async function runGenericHost(): Promise<never> {
    const settings = parseHostSettings(process.env)
    const socket = await connectSocket(settings.socketPath)
    const assignment = readAssignment(socket)
    await prepareForAssignment()
    const warmupArtifact = process.env.DURABLE_ACTORS_EXECUTOR_WARMUP
    if (warmupArtifact) {
        await warmUp(warmupArtifact)
        // VMs restored from one snapshot share the engine's Math.random state; each call now draws fresh entropy.
        Math.random = randomFromCrypto
    }
    socket.write(`${JSON.stringify({ type: "warm", protocol: 34 })}\n`)
    const { entrypoint, environment } = await assignment
    Object.assign(process.env, environment)
    const session = new ActorSession({ ...settings, actorEntrypoint: entrypoint }, undefined, socket)
    await session.start()
    await session.waitUntilDisconnected()
    throw new Error("Rust host disconnected")
}

function readAssignment(socket: Socket): Promise<z.infer<typeof assignmentSchema>> {
    return new Promise((resolve, reject) => {
        let buffer = ""
        const fail = (error: Error) => {
            cleanup()
            socket.destroy()
            reject(error)
        }
        const closed = () => fail(new Error("Rust host disconnected before assignment"))
        const read = (chunk: Buffer) => {
            buffer += chunk.toString("utf8")
            if (!buffer.includes("\n")) return
            try {
                const assignment = assignmentSchema.parse(JSON.parse(buffer))
                cleanup()
                resolve(assignment)
            } catch (error) {
                fail(error instanceof Error ? error : new Error(String(error)))
            }
        }
        const cleanup = () => {
            socket.off("data", read)
            socket.off("error", fail)
            socket.off("close", closed)
        }
        socket.on("data", read).once("error", fail).once("close", closed)
    })
}

// zod compiles a schema's parser on its first use, and every actor bundle imports the SDK's entry module.
async function prepareForAssignment(): Promise<void> {
    assignmentSchema.parse({ type: "load", entrypoint: "/", environment: {} })
    await import("durable-actors")
}

function randomFromCrypto(): number {
    const [high = 0, low = 0] = crypto.getRandomValues(new Uint32Array(2))
    return ((high >>> 5) * 67_108_864 + (low >>> 6)) / 9_007_199_254_740_992
}

const assignmentSchema = z.object({
    type: z.literal("load"),
    entrypoint: z.string().refine(isAbsolute, "entrypoint must be absolute"),
    environment: z.record(z.string(), z.string())
})

export { runGenericHost }
