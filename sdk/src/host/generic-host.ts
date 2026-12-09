import type { Socket } from "node:net"
import { isAbsolute } from "node:path"
import { z } from "zod"

import { ActorSession, connectSocket, parseHostSettings } from "./actor-host.js"
import { warmUp } from "./warmup.js"

/** Starts before it is known whose code it will run, so that the runtime is already loaded when it is told. */
async function runGenericHost(): Promise<never> {
    const settings = parseHostSettings(process.env)
    const socket = await connectSocket(settings.socketPath)
    await prepareForAssignment()
    const warmupArtifact = process.env.DURABLE_ACTORS_EXECUTOR_WARMUP
    if (warmupArtifact) {
        await warmUp(warmupArtifact)
        // VMs restored from one snapshot share the engine's Math.random state; each call now draws fresh entropy.
        Math.random = randomFromCrypto
    }
    socket.write(warmLine)
    const { entrypoint, environment } = await assignment(socket)
    discardEntropy()
    Object.assign(process.env, environment)
    const session = new ActorSession({ ...settings, actorEntrypoint: entrypoint }, undefined, socket)
    await session.start().catch((error: unknown) => reportLoadFailure(socket, error))
    await session.waitUntilDisconnected()
    throw new Error("Rust host disconnected")
}

/** Tells the host why the actor's code did not load: it passes that on to the actor's caller. */
async function reportLoadFailure(socket: Socket, error: unknown): Promise<never> {
    const message = error instanceof Error ? `${error.name}: ${error.message}` : String(error)
    const line = `${JSON.stringify({ type: "load_failed", message: message.slice(0, 4096) })}\n`
    if (!socket.destroyed) await new Promise<void>(resolve => socket.write(line, () => resolve()))
    throw error
}

/** The assignment, after importing any module the host asks for ahead of it. */
async function assignment(socket: Socket): Promise<z.infer<typeof assignmentSchema>> {
    for (;;) {
        const message = messageSchema.parse(JSON.parse(await readLine(socket)))
        if (message.type === "load") return message
        await import(message.entrypoint)
        socket.write(warmLine)
    }
}

function readLine(socket: Socket): Promise<string> {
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
            const end = buffer.indexOf("\n")
            if (end < 0) return
            cleanup()
            resolve(buffer.slice(0, end))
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

const entropy = new Uint32Array(1024)
let drawn = entropy.length

function randomFromCrypto(): number {
    if (drawn + 2 > entropy.length) {
        crypto.getRandomValues(entropy)
        drawn = 0
    }
    const high = entropy[drawn++] ?? 0
    const low = entropy[drawn++] ?? 0
    return ((high >>> 5) * 67_108_864 + (low >>> 6)) / 9_007_199_254_740_992
}

/** Entropy drawn before the snapshot would repeat in every VM restored from it. */
function discardEntropy(): void {
    drawn = entropy.length
}

const warmLine = `${JSON.stringify({ type: "warm", protocol: 34 })}\n`

const assignmentSchema = z.object({
    type: z.literal("load"),
    entrypoint: z.string().refine(isAbsolute, "entrypoint must be absolute"),
    environment: z.record(z.string(), z.string())
})

const messageSchema = z.discriminatedUnion("type", [
    assignmentSchema,
    z.object({ type: z.literal("prepare"), entrypoint: z.string().refine(isAbsolute, "entrypoint must be absolute") })
])

export { runGenericHost }
