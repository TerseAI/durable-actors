import { Command } from "commander"
import { z } from "zod"

import { validateActorComponent } from "../actor/identity.js"

import { connectionHelp } from "./connection.js"
import { ControlPlaneClient, createControlPlaneClient } from "./control-plane.js"

interface InspectOptions {
    json?: boolean
    controlPlaneUrl?: string
}

interface ActorSelector {
    actorName: string
    actorId: string
}

const waitingSchema = z.object({ id: z.string(), operation: z.string() })
const connectionSchema = z.object({ id: z.string(), metadata: z.unknown() })
const instanceSchema = z.object({
    actorId: z.string(),
    status: z.enum(["live", "dormant", "unknown"]),
    connections: z.array(connectionSchema),
    waiting: z.array(waitingSchema).nullable().optional()
})
const inventorySchema = z.object({
    connectionsComplete: z.boolean(),
    actors: z.array(
        z.object({
            actorName: z.string(),
            live: z.number().int().nonnegative(),
            dormant: z.number().int().nonnegative(),
            unknown: z.number().int().nonnegative(),
            instances: z.array(instanceSchema)
        })
    )
})
const fieldsSchema = z.object({ rows: z.array(z.tuple([z.string(), z.string()])), truncated: z.boolean() })

type Inventory = z.infer<typeof inventorySchema>
type ActorInstance = z.infer<typeof instanceSchema>

function registerInspectCommand(program: Command): void {
    program
        .command("inspect")
        .argument("[class]", "actor class, e.g. Counter")
        .argument("[id]", "instance ID, e.g. lobby")
        .description("Print actor inventory and an instance's state")
        .option("--json", "print machine-readable JSON")
        .option("--control-plane-url <url>", "control-plane origin (overrides DURABLE_ACTORS_CONTROL_PLANE_URL)")
        .addHelpText("after", connectionHelp)
        .action(inspect)
}

async function inspect(
    actorClass: string | undefined,
    actorId: string | undefined,
    options: InspectOptions
): Promise<void> {
    if (actorClass && !actorId) throw new Error("Pass the instance ID too: durable-actors inspect <class> <id>")
    const client = createControlPlaneClient(
        {
            ...process.env,
            DURABLE_ACTORS_CONTROL_PLANE_URL: options.controlPlaneUrl ?? process.env.DURABLE_ACTORS_CONTROL_PLANE_URL
        },
        fetch
    )
    const actor = actorClass && actorId ? actorInstance(actorClass, actorId) : undefined
    const result = await inspectActors(client, { actor, json: options.json })
    if (result.warning) console.error(result.warning)
    console.log(result.text)
}

async function inspectActors(
    client: Pick<ControlPlaneClient, "listActors" | "queryData">,
    options: { actor?: ActorSelector; json?: boolean } = {}
): Promise<{ text: string; warning?: string }> {
    const inventory = readInventory(await client.listActors())
    const warning = inventory.connectionsComplete ? undefined : "Warning: connection inventory is incomplete."
    const selector = options.actor
    if (!selector) return { text: options.json ? stringify(inventory) : formatInventory(inventory), warning }
    const instance = findInstance(inventory, selector)
    if (!instance) throw new Error(`No actor instance ${selector.actorName}/${selector.actorId}.`)
    const state = await readState(client, selector)
    return {
        text: options.json
            ? stringify({ actorName: selector.actorName, actorId: selector.actorId, instance, state })
            : formatInstance(selector, instance, state),
        warning
    }
}

/** An actor instance from its class and instance ID, as the CLI takes them. */
function actorInstance(actorClass: string, actorId: string): ActorSelector {
    return {
        actorName: validateActorComponent("actorName", actorClass),
        actorId: validateActorComponent("actorId", actorId)
    }
}

function formatInventory(inventory: Inventory): string {
    const rows = inventory.actors.flatMap(actor =>
        actor.instances.map(instance => [actor.actorName, instance.actorId, instance.status])
    )
    if (rows.length === 0) return "No actor instances."
    const header = ["ACTOR", "INSTANCE ID", "STATUS"]
    const width = (index: number) => Math.max(header[index]!.length, ...rows.map(row => row[index]!.length))
    const actorWidth = width(0)
    const idWidth = width(1)
    const line = (actor: string, actorId: string, status: string) =>
        `${actor.padEnd(actorWidth)}  ${actorId.padEnd(idWidth)}  ${status}`
    return [line(header[0]!, header[1]!, header[2]!), ...rows.map(row => line(row[0]!, row[1]!, row[2]!))].join("\n")
}

function formatInstance(selector: ActorSelector, instance: ActorInstance, state: Record<string, unknown>): string {
    return [
        `Actor: ${selector.actorName}`,
        `Instance ID: ${selector.actorId}`,
        `Status: ${instance.status}`,
        "State:",
        stringify(state)
    ].join("\n")
}

function findInstance(inventory: Inventory, selector: ActorSelector): ActorInstance | undefined {
    for (const row of inventory.actors) {
        if (row.actorName !== selector.actorName) continue
        const instance = row.instances.find(item => item.actorId === selector.actorId)
        if (instance) return instance
    }
    return undefined
}

function readInventory(value: unknown): Inventory {
    const result = inventorySchema.safeParse(value)
    if (!result.success) throw new Error("Invalid actor inventory response.")
    return result.data
}

/** Every state field, read a page at a time since one query returns a capped number of rows. */
async function readState(
    client: Pick<ControlPlaneClient, "queryData">,
    actor: ActorSelector
): Promise<Record<string, unknown>> {
    const state: Record<string, unknown> = {}
    let after: string | undefined
    for (;;) {
        const result = fieldsSchema.safeParse(
            await client.queryData(new URLSearchParams({ ...actor, sql: fieldsSql(after) }))
        )
        if (!result.success) throw new Error("Invalid state response.")
        for (const [name, json] of result.data.rows) state[name] = JSON.parse(json)
        after = result.data.rows.at(-1)?.[0]
        if (!result.data.truncated || after === undefined) return state
    }
}

function fieldsSql(after: string | undefined): string {
    const page = after === undefined ? "" : ` WHERE name > '${after.replaceAll("'", "''")}'`
    return `SELECT name, value FROM __terse_fields${page} ORDER BY name`
}

function stringify(value: unknown): string {
    return JSON.stringify(value, null, 2)
}

export { actorInstance, formatInstance, formatInventory, inspectActors, registerInspectCommand }
export type { ActorSelector }
