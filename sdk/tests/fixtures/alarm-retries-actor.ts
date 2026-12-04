import { Actor, type ActorAlarmInfo, Persisted } from "durable-actors"

export class Flaky extends Actor {
    @Persisted attempts: number[] = []

    async schedule(): Promise<void> {
        this.alarm.set(Date.now())
    }

    async read(): Promise<number[]> {
        return this.attempts
    }

    async onAlarm(alarm: ActorAlarmInfo): Promise<void> {
        this.attempts = [...this.attempts, alarm.retryCount]
        if (alarm.retryCount < 2) throw new Error("not yet")
    }
}
