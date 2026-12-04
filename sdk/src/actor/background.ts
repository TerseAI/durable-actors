import type { JsonText } from "../payload/json-text.js"

/**
 * Runs the actor's own methods in the background. Each task is a call of its own: it survives the actor going idle,
 * restarts and deploys, and a throwing task is retried up to 6 times with exponential backoff, starting 2 seconds
 * after the first failure. A task can run more than once, so make its method safe to repeat.
 */
interface ActorBackground<Instance = Record<string, unknown>> {
    /** Queues `method` to run with `args` as soon as the actor is free. Returns the task ID. */
    run(method: keyof Instance & string, ...args: unknown[]): string
    /** Queues `method` to run with `args` once `delayMs` milliseconds have passed. Returns the task ID. */
    runAfter(delayMs: number, method: keyof Instance & string, ...args: unknown[]): string
    /** Drops a task that has not finished. A task already running is not interrupted or retried. */
    cancel(taskId: string): void
}

interface ActorTask {
    readonly id: string
    readonly method: string
    readonly args: JsonText
    readonly delayMs: number
}

interface ActorTaskStorage {
    runTask(task: ActorTask): void
    cancelTask(taskId: string): void
}

export type { ActorBackground, ActorTask, ActorTaskStorage }
