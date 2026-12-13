export type DataRows = { columns: string[]; rows: unknown[][]; truncated: boolean }

type Actor = { actorName: string; actorId: string }

/** Data Studio calls. Queries and exports wake the instance. */
export class DataClient {
    constructor(private readonly baseUrl: string) {}

    async query(actor: Actor, sql: string): Promise<DataRows> {
        return await this.send<DataRows>("GET", `data/query?${new URLSearchParams({ ...actor, sql })}`)
    }

    async export(actor: Actor): Promise<string> {
        return (await this.send<{ url: string }>("POST", "data/export", actor)).url
    }

    private async send<T>(method: "GET" | "POST", path: string, body?: unknown): Promise<T> {
        const response = await fetch(`${this.baseUrl.replace(/\/$/u, "")}/${path}`, {
            method,
            credentials: "include",
            redirect: "error",
            headers: { accept: "application/json", ...(body === undefined ? {} : { "content-type": "application/json" }) },
            body: body === undefined ? undefined : JSON.stringify(body)
        })
        const result = (await response.json().catch(() => null)) as { error?: string | { message?: string } } | null
        if (!response.ok) {
            const error = result?.error
            throw new Error((typeof error === "string" ? error : error?.message) ?? `Request failed (HTTP ${response.status}).`)
        }
        return result as T
    }
}
