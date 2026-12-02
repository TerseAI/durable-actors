import { Command } from "commander"
import { createWriteStream } from "node:fs"
import { Readable } from "node:stream"
import { pipeline } from "node:stream/promises"
import type { ReadableStream as NodeReadableStream } from "node:stream/web"
import { z } from "zod"

import { connectionHelp } from "./connection.js"
import { ControlPlaneClient, createControlPlaneClient } from "./control-plane.js"
import { type ActorSelector, actorInstance } from "./inspect.js"

type DataClient = Pick<ControlPlaneClient, "queryData" | "exportData">

const rowsSchema = z.object({
    columns: z.array(z.string()),
    rows: z.array(z.array(z.unknown())),
    truncated: z.boolean()
})
const exportSchema = z.object({ url: z.string(), bytes: z.number() })

type Rows = z.infer<typeof rowsSchema>

function registerDataCommand(program: Command): void {
    const data = program
        .command("data")
        .description("Read and export an actor instance's SQLite database")
        .option("--control-plane-url <url>", "control-plane origin (overrides DURABLE_ACTORS_CONTROL_PLANE_URL)")
        .addHelpText("after", connectionHelp)
    data.command("query")
        .argument("<class>", "actor class, e.g. Counter")
        .argument("<id>", "instance ID, e.g. lobby")
        .argument("<sql>", "one read-only SQL statement")
        .option("--json", "print machine-readable JSON")
        .description("Run read-only SQL on the live database")
        .action(
            reported(async (actorClass: string, actorId: string, sql: string, options: { json?: boolean }) => {
                const rows = await queryData(client(data), actorInstance(actorClass, actorId), sql)
                console.log(options.json ? JSON.stringify(rows, null, 2) : formatRows(rows))
            })
        )
    data.command("export")
        .argument("<class>", "actor class, e.g. Counter")
        .argument("<id>", "instance ID, e.g. lobby")
        .option("-o, --output <file>", "file to write")
        .description("Download the live database as a SQLite file")
        .action(
            reported(async (actorClass: string, actorId: string, options: { output?: string }) => {
                const file = await exportData(client(data), actorInstance(actorClass, actorId), options)
                console.log(`Exported ${file}`)
            })
        )
}

/** Data commands print the control plane's message alone, such as a refused write. */
function reported<Args extends unknown[]>(action: (...args: Args) => Promise<void>): (...args: Args) => Promise<void> {
    return async (...args) => {
        try {
            await action(...args)
        } catch (error) {
            const text = error instanceof Error ? error.message : String(error)
            console.error(`Error: ${text.split("\n")[0]!.replace(/^Control-plane request failed \(HTTP \d+\): /u, "")}`)
            process.exitCode = 1
        }
    }
}

function client(command: Command): ControlPlaneClient {
    const { controlPlaneUrl } = command.opts<{ controlPlaneUrl?: string }>()
    return createControlPlaneClient(
        {
            ...process.env,
            DURABLE_ACTORS_CONTROL_PLANE_URL: controlPlaneUrl ?? process.env.DURABLE_ACTORS_CONTROL_PLANE_URL
        },
        fetch
    )
}

async function queryData(client: DataClient, actor: ActorSelector, sql: string): Promise<Rows> {
    return rowsSchema.parse(await client.queryData(new URLSearchParams({ ...actor, sql })))
}

async function exportData(client: DataClient, actor: ActorSelector, options: { output?: string }): Promise<string> {
    const { url, bytes } = exportSchema.parse(await client.exportData(actor))
    const response = await fetch(url)
    if (!response.ok || !response.body) throw new Error(`Export download failed (HTTP ${response.status}).`)
    const file = options.output ?? `${actor.actorName}-${actor.actorId}.sqlite`
    await pipeline(Readable.fromWeb(response.body as NodeReadableStream), createWriteStream(file))
    return `${file} (${formatBytes(bytes)})`
}

function formatBytes(bytes: number): string {
    if (bytes < 1024) return `${bytes} B`
    if (bytes < 1024 ** 2) return `${(bytes / 1024).toFixed(1)} KiB`
    return `${(bytes / 1024 ** 2).toFixed(1)} MiB`
}

function formatRows(result: Rows): string {
    const cell = (value: unknown) => (typeof value === "string" ? value : JSON.stringify(value))
    const rows = [result.columns, ...result.rows.map(row => row.map(cell))]
    const widths = result.columns.map((_, index) => Math.max(...rows.map(row => row[index]!.length)))
    const lines = rows.map(row =>
        row
            .map((value, index) => value.padEnd(widths[index]!))
            .join("  ")
            .trimEnd()
    )
    if (result.truncated) lines.push(`(first ${result.rows.length} rows)`)
    return lines.join("\n")
}

export { exportData, formatRows, queryData, registerDataCommand }
