import assert from "node:assert/strict"
import { copyFile, mkdir, mkdtemp, rm, symlink, writeFile } from "node:fs/promises"
import os from "node:os"
import path from "node:path"
import { test } from "node:test"
import { fileURLToPath } from "node:url"

import { createActorTransport } from "../../dist/backend.js"
import { startLocalActors } from "../../dist/localRuntime.js"

const sdk = fileURLToPath(new URL("../..", import.meta.url))

test("background tasks run after the call, after a delay and again after a failure, and a refused one only fails its call", { timeout: 120_000 }, async t => {
    for (const name of ["DURABLE_ACTORS_PROJECT_ID", "DURABLE_ACTORS_SECRET", "DURABLE_ACTORS_API_KEY"]) delete process.env[name]
    const root = await mkdtemp(path.join(os.tmpdir(), "background-tasks-e2e-"))
    let runtime
    t.after(async () => {
        await runtime?.stop()
        await rm(root, { recursive: true, force: true })
    })
    await mkdir(path.join(root, "node_modules"))
    await symlink(sdk, path.join(root, "node_modules/durable-actors"))
    await copyFile(new URL("../fixtures/background-tasks-actor.ts", import.meta.url), path.join(root, "actors.ts"))
    await writeFile(path.join(root, "package.json"), JSON.stringify({ type: "module" }))
    await writeFile(
        path.join(root, "tsconfig.json"),
        JSON.stringify({
            compilerOptions: {
                target: "ES2022",
                module: "NodeNext",
                strict: true,
                skipLibCheck: true,
                typeRoots: [path.join(sdk, "node_modules/@types")]
            }
        })
    )
    runtime = await startLocalActors({
        projectId: "background-tasks",
        project: root,
        entrypoint: "actors.ts",
        quiet: process.env.BACKGROUND_TASKS_TEST_LOGS !== "1"
    })
    const { projectId, controlPlaneUrl, apiKey } = runtime.connection
    const transport = createActorTransport({ projectId, controlPlaneUrl, apiKey })

    await transport.invoke("Worker", "one", "start", [])
    const log = await eventually(async () => {
        const log = await transport.invoke("Worker", "one", "read", [])
        return log.length === 4 ? log : null
    })

    assert.deepEqual(log.toSorted(), ["flaky", "later", "now", "refused"])
})

async function eventually(read) {
    const deadline = Date.now() + 60_000
    while (Date.now() < deadline) {
        const value = await read()
        if (value !== null) return value
        await new Promise(resolve => setTimeout(resolve, 200))
    }
    throw new Error("background tasks did not finish")
}
