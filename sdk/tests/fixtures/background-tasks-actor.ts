import { Actor, Persisted } from "durable-actors"

export class Worker extends Actor {
    @Persisted log: string[] = []
    @Persisted failures = 0

    async start(): Promise<void> {
        try {
            this.background.run("record", "x".repeat(70_000))
        } catch {
            this.log = [...this.log, "refused"]
        }
        this.background.run("record", "now")
        this.background.runAfter(1_000, "record", "later")
        this.background.run("flaky")
        this.background.cancel(this.background.runAfter(1_000, "record", "cancelled"))
    }

    async read(): Promise<string[]> {
        return this.log
    }

    async record(label: string): Promise<void> {
        this.log = [...this.log, label]
    }

    async flaky(): Promise<void> {
        if (this.failures === 0) {
            this.failures = 1
            throw new Error("not yet")
        }
        this.log = [...this.log, "flaky"]
    }
}
