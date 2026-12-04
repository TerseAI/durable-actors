import assert from "node:assert/strict"
import { test } from "node:test"

import { Actor, registerActorClass } from "../../src/actor/actor.js"
import type { JsonValue } from "../../src/json.js"
import { ActorRuntime, DatabaseProxy } from "../fixtures/actor-runtime.js"
import { HostDatabase } from "../fixtures/host-database.js"

class BackgroundProbe extends Actor {
    async save(documentId: string): Promise<string> {
        return this.background.run("reindex", documentId, { full: true })
    }
    async saveLater(delayMs: number): Promise<string> {
        return this.background.runAfter(delayMs, "reindex", "later", undefined)
    }
    async forget(taskId: string): Promise<void> {
        this.background.cancel(taskId)
    }
    async hook(): Promise<void> {
        this.background.run("onAlarm")
    }
    async reindex(_documentId: string, _options?: object): Promise<void> {}
    async onAlarm(): Promise<void> {}
}

const definition = registerActorClass(BackgroundProbe, { actorName: "BackgroundProbe", fields: [] })

function createRuntime() {
    const host = new HostDatabase()
    const runtime = new ActorRuntime(definition, () => {}, undefined, undefined, new DatabaseProxy(host.call))
    const invoke = (method: string, args: JsonValue[] = []) =>
        runtime.handle({
            type: "invoke",
            request_id: method,
            actor: { project_id: "test", actor_name: "BackgroundProbe", actor_id: "one" },
            method,
            args
        })
    return { runtime, host, invoke }
}

test("an actor queues its own methods as background tasks and cancels them by ID", async context => {
    const { runtime, host, invoke } = createRuntime()
    context.after(async () => {
        await runtime.close(true)
        host.close()
    })

    await invoke("save", ["doc"])
    await invoke("saveLater", [5_000])
    const tasks = host.calls.filter(call => call.op === "run_task")
    await invoke("forget", [tasks[0]!.id])

    assert.deepEqual(
        tasks.map(task => [task.method, task.delay_ms, JSON.parse(Buffer.concat(task.args.chunks).toString())]),
        [
            ["reindex", 0, ["doc", { full: true }]],
            ["reindex", 5_000, ["later"]]
        ]
    )
    assert.deepEqual(host.calls.at(-2), { op: "cancel_task", id: tasks[0]!.id })
})

test("a task names a method a call can invoke", async context => {
    const { runtime, host, invoke } = createRuntime()
    context.after(async () => {
        await runtime.close(true)
        host.close()
    })

    assert.equal((await invoke("hook")).type, "failed")
    assert.equal(host.calls.filter(call => call.op === "run_task").length, 0)
})
