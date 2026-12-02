import { Command } from "commander"
import { createWriteStream } from "node:fs"
import { Readable } from "node:stream"
import { pipeline } from "node:stream/promises"
import type { ReadableStream as NodeReadableStream } from "node:stream/web"
import { z } from "zod"

import { connectionHelp } from "./connection.js"
import { ControlPlaneClient, createControlPlaneClient } from "./control-plane.js"
import { parseActorSelector } from "./inspect.js"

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
        .argument("<selector>", "actor instance as ActorName/actorId")
        .argument("<sql>", "one read-only SQL statement")
        .option("--json", "print machine-readable JSON")
        .description("Run read-only SQL on the live database")
        .action(
            reported(async (selector: string, sql: string, options: { json?: boolean }) => {
                const rows = await queryData(client(data), selector, sql)
                console.log(options.json ? JSON.stringify(rows, null, 2) : formatRows(rows))
            })
        )
    data.command("export")
        .argument("<selector>", "actor instance as ActorName/actorId")
        .option("-o, --output <file>", "file to write")
        .description("Download the live database as a SQLite file")
        .action(
            reported(async (selector: string, options: { output?: string }) => {
                const file = await exportData(client(data), selector, options)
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

async function queryData(client: DataClient, selector: string, sql: string): Promise<Rows> {
    return rowsSchema.parse(await client.queryData(new URLSearchParams({ ...parseActorSelector(selector), sql })))
}

async function exportData(client: DataClient, selector: string, options: { output?: string }): Promise<string> {
    const actor = parseActorSelector(selector)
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
