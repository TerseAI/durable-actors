import assert from "node:assert/strict"
import { copyFile, mkdir, mkdtemp, rm, symlink, writeFile } from "node:fs/promises"
import os from "node:os"
import path from "node:path"
import { test } from "node:test"
import { fileURLToPath } from "node:url"

import { createActorTransport } from "../../dist/backend.js"
import { startLocalActors } from "../../dist/localRuntime.js"

const sdk = fileURLToPath(new URL("../..", import.meta.url))

test("a throwing onAlarm runs once and is not retried", { timeout: 120_000 }, async t => {
    for (const name of ["DURABLE_ACTORS_PROJECT_ID", "DURABLE_ACTORS_SECRET", "DURABLE_ACTORS_API_KEY"]) delete process.env[name]
    const root = await mkdtemp(path.join(os.tmpdir(), "alarm-retries-e2e-"))
    let runtime
    t.after(async () => {
        await runtime?.stop()
        await rm(root, { recursive: true, force: true })
    })
    await mkdir(path.join(root, "node_modules"))
    await symlink(sdk, path.join(root, "node_modules/durable-actors"))
    await copyFile(new URL("../fixtures/alarm-retries-actor.ts", import.meta.url), path.join(root, "actors.ts"))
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
        projectId: "alarm-retries",
        project: root,
        entrypoint: "actors.ts",
        quiet: process.env.ALARM_RETRIES_TEST_LOGS !== "1"
    })
    const { projectId, controlPlaneUrl, apiKey } = runtime.connection
    const transport = createActorTransport({ projectId, controlPlaneUrl, apiKey })

    await transport.invoke("Flaky", "one", "schedule", [])
    await eventually(async () => (await transport.invoke("Flaky", "one", "read", [])).length > 0)
    // The first retry would come 2 seconds after a failure.
    await new Promise(resolve => setTimeout(resolve, 5_000))

    assert.deepEqual(await transport.invoke("Flaky", "one", "read", []), [0])
})

async function eventually(check) {
    const deadline = Date.now() + 60_000
    while (Date.now() < deadline) {
        if (await check()) return
        await new Promise(resolve => setTimeout(resolve, 200))
    }
    throw new Error("onAlarm did not run")
}
