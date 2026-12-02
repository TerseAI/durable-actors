import assert from "node:assert/strict"
import { execFile } from "node:child_process"
import { once } from "node:events"
import { createServer } from "node:http"
import { test } from "node:test"
import { fileURLToPath } from "node:url"
import { promisify } from "node:util"

import { actorInstance, formatInstance, formatInventory, inspectActors } from "../../src/cli/inspect.js"

const run = promisify(execFile)
const cli = fileURLToPath(new URL("../../../dist/cli.js", import.meta.url))

const inventory = {
    connectionsComplete: true,
    actors: [
        {
            actorName: "Counter",
            live: 1,
            dormant: 1,
            unknown: 0,
            instances: [
                {
                    actorId: "one",
                    status: "live" as const,
                    connections: [{ id: "sock-a", metadata: { user: "alice" } }]
                },
                {
                    actorId: "two",
                    status: "dormant" as const,
                    connections: [],
                    waiting: [{ id: "queued-1", operation: "increment" }]
                }
            ]
        }
    ]
}

const fields = { columns: ["name", "value"], rows: [["count", "3"]], truncated: false }
const fieldsQuery = new URLSearchParams({
    actorName: "Counter",
    actorId: "one",
    sql: "SELECT name, value FROM __terse_fields ORDER BY name"
}).toString()

test("an actor instance is its class and instance ID", () => {
    assert.deepEqual(actorInstance("Room.with.dots", "state-demo"), {
        actorName: "Room.with.dots",
        actorId: "state-demo"
    })
    for (const [actorClass, actorId] of [
        ["", "one"],
        ["Counter", ""],
        ["Counter/one", "two"]
    ])
        assert.throws(() => actorInstance(actorClass!, actorId!))
})

test("inspect inventory text lists instances and an empty project", () => {
    assert.equal(formatInventory({ actors: [], connectionsComplete: true }), "No actor instances.")
    assert.equal(
        formatInventory(inventory),
        ["ACTOR    INSTANCE ID  STATUS", "Counter  one          live", "Counter  two          dormant"].join("\n")
    )
})

test("inspect instance text is status and the state JSON", () => {
    const selector = { actorName: "Counter", actorId: "one" }
    const text = formatInstance(selector, inventory.actors[0]!.instances[0]!, { count: 3 })
    assert.equal(
        text,
        ["Actor: Counter", "Instance ID: one", "Status: live", "State:", "{", '  "count": 3', "}"].join("\n")
    )
    assert.doesNotMatch(text, /sock-a/u)
})

test("inspectActors prints JSON inventory and warns when connections are incomplete", async () => {
    const incomplete = { ...inventory, connectionsComplete: false }
    const result = await inspectActors(
        { listActors: async () => incomplete, queryData: async () => fields },
        { json: true }
    )
    assert.equal(result.warning, "Warning: connection inventory is incomplete.")
    assert.deepEqual(JSON.parse(result.text), incomplete)
})

test("inspectActors reads the instance's state fields", async () => {
    const requests: string[] = []
    const result = await inspectActors(
        {
            listActors: async () => inventory,
            queryData: async (query: URLSearchParams) => {
                requests.push(query.toString())
                return fields
            }
        },
        { actor: { actorName: "Counter", actorId: "one" } }
    )
    assert.deepEqual(requests, [fieldsQuery])
    assert.match(result.text, /Actor: Counter/u)
    assert.match(result.text, /"count": 3/u)
    assert.equal(result.warning, undefined)
})

test("inspectActors pages through every state field", async () => {
    const pages = [
        {
            columns: ["name", "value"],
            rows: [
                ["a", "1"],
                ["it's", "2"]
            ],
            truncated: true
        },
        { columns: ["name", "value"], rows: [["z", "3"]], truncated: false }
    ]
    const queries: string[] = []
    const result = await inspectActors(
        {
            listActors: async () => inventory,
            queryData: async (query: URLSearchParams) => {
                queries.push(query.get("sql")!)
                return pages.shift()
            }
        },
        { actor: { actorName: "Counter", actorId: "one" }, json: true }
    )
    assert.deepEqual(queries, [
        "SELECT name, value FROM __terse_fields ORDER BY name",
        "SELECT name, value FROM __terse_fields WHERE name > 'it''s' ORDER BY name"
    ])
    assert.deepEqual(JSON.parse(result.text).state, { a: 1, "it's": 2, z: 3 })
})

test("inspectActors rejects a selector that is not in inventory", async () => {
    await assert.rejects(
        inspectActors(
            { listActors: async () => inventory, queryData: async () => fields },
            { actor: { actorName: "Counter", actorId: "missing" } }
        ),
        /No actor instance Counter\/missing/u
    )
})

test("inspect CLI lists inventory and reads state from the control plane", async t => {
    const requests: { url: string; authorization: string | undefined }[] = []
    const server = createServer((request, response) => {
        requests.push({ url: request.url!, authorization: request.headers.authorization })
        response.setHeader("content-type", "application/json")
        if (request.url === "/v1/projects/local/observe/actors") response.end(JSON.stringify(inventory))
        else if (request.url === `/v1/projects/local/observe/data/query?${fieldsQuery}`)
            response.end(JSON.stringify(fields))
        else response.writeHead(404).end(JSON.stringify({ error: { message: "not found" } }))
    })
    t.after(() => server.close())
    server.listen(0, "127.0.0.1")
    await once(server, "listening")
    const origin = `http://127.0.0.1:${(server.address() as { port: number }).port}`
    const env = {
        ...Object.fromEntries(Object.entries(process.env).filter(([key]) => !key.startsWith("DURABLE_ACTORS_"))),
        DURABLE_ACTORS_CONTROL_PLANE_URL: "http://unreachable.invalid",
        DURABLE_ACTORS_SECRET: "inspect-key"
    }
    const listed = await run(process.execPath, [cli, "inspect", "--control-plane-url", origin], { env })
    assert.match(listed.stdout, /ACTOR\s+INSTANCE ID\s+STATUS/u)
    assert.match(listed.stdout, /Counter\s+one\s+live/u)
    assert.doesNotMatch(listed.stdout, /connections|waiting/u)
    const json = await run(process.execPath, [cli, "inspect", "--json", "--control-plane-url", origin], { env })
    assert.deepEqual(JSON.parse(json.stdout), inventory)
    const detail = await run(process.execPath, [cli, "inspect", "Counter", "one", "--control-plane-url", origin], {
        env
    })
    assert.match(detail.stdout, /Status: live/u)
    assert.match(detail.stdout, /"count": 3/u)
    assert.doesNotMatch(detail.stdout, /sock-a/u)
    assert.deepEqual(
        requests.map(request => request.url),
        [
            "/v1/projects/local/observe/actors",
            "/v1/projects/local/observe/actors",
            "/v1/projects/local/observe/actors",
            `/v1/projects/local/observe/data/query?${fieldsQuery}`
        ]
    )
    assert.ok(requests.every(request => request.authorization === "Bearer inspect-key"))
})

test("inspect CLI reports a missing instance and an empty project", async t => {
    const server = createServer((request, response) => {
        response.setHeader("content-type", "application/json")
        response.end(
            JSON.stringify(
                request.url?.includes("/observe/actors")
                    ? { actors: [], connectionsComplete: true }
                    : { columns: [], rows: [], truncated: false }
            )
        )
    })
    t.after(() => server.close())
    server.listen(0, "127.0.0.1")
    await once(server, "listening")
    const origin = `http://127.0.0.1:${(server.address() as { port: number }).port}`
    const env = {
        ...Object.fromEntries(Object.entries(process.env).filter(([key]) => !key.startsWith("DURABLE_ACTORS_"))),
        DURABLE_ACTORS_CONTROL_PLANE_URL: origin
    }
    const empty = await run(process.execPath, [cli, "inspect"], { env })
    assert.equal(empty.stdout.trim(), "No actor instances.")
    await assert.rejects(run(process.execPath, [cli, "inspect", "Counter", "one"], { env }), (error: unknown) => {
        const result = error as Error & { code: number; stderr: string; stdout: string }
        assert.equal(result.code, 1)
        assert.equal(result.stdout, "")
        assert.match(result.stderr, /No actor instance Counter\/one/u)
        return true
    })
    await assert.rejects(run(process.execPath, [cli, "inspect", "Counter"], { env }), (error: unknown) => {
        const result = error as Error & { stderr: string }
        assert.match(result.stderr, /Pass the instance ID too/u)
        return true
    })
})
