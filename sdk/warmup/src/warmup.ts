import { Actor, Persisted } from "durable-actors"

/**
 * Takes a first call through the runtime before any customer code arrives, so later first calls find it compiled.
 * Customer actors share the SDK's registry, so the name is one no customer picks.
 */
export class __TerseRuntimeWarmup extends Actor {
    @Persisted count = 0
    @Persisted labels: string[] = []

    async touch(label: string): Promise<number> {
        return this.db.transaction(async () => {
            this.db.exec("CREATE TABLE IF NOT EXISTS warmup (label TEXT)")
            this.db.exec("INSERT INTO warmup (label) VALUES (?)", label)
            this.count += 1
            this.labels = [...this.labels, label]
            return this.count
        })
    }

    async read(): Promise<number> {
        return this.count
    }
}
