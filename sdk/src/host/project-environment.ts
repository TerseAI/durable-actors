import type * as NodeChildProcess from "node:child_process"
import { existsSync, readFileSync } from "node:fs"
import { resolve } from "node:path"
import { fileURLToPath } from "node:url"
import { promisify } from "node:util"

const ROOT = "/run/environment/root"
const BWRAP = "/usr/bin/bwrap"
const VM_VARIABLES = new Set(["HOME", "HOSTNAME", "PWD", "OLDPWD", "SHLVL", "_"])

type Options = { cwd?: string | URL; shell?: boolean | string; [option: string]: unknown }
type Launch = (file: string, args: string[], options: Options, ...rest: unknown[]) => unknown
type ChildProcess = Pick<
    typeof NodeChildProcess,
    "spawn" | "spawnSync" | "execFile" | "execFileSync" | "exec" | "execSync"
>
type BunSpawn = { spawn: (...args: never[]) => unknown; spawnSync: (...args: never[]) => unknown }
declare const Bun: BunSpawn
type Targets = { childProcess?: ChildProcess; bun?: BunSpawn; env?: NodeJS.ProcessEnv }

/** Runs the processes an actor starts inside its project's image, when the deployment has one. */
export class ProjectEnvironment {
    constructor(
        private readonly root: string,
        private readonly variables: Record<string, string>,
        private readonly bwrap = BWRAP
    ) {}

    static found(root = ROOT): ProjectEnvironment | undefined {
        const recorded = `${root}/.terse/environment`
        if (!existsSync(recorded)) return undefined
        return new ProjectEnvironment(root, imageVariables(readFileSync(recorded, "utf8")))
    }

    install({
        childProcess = process.getBuiltinModule("node:child_process"),
        bun = Bun,
        env = process.env
    }: Targets = {}): void {
        Object.assign(env, this.variables)
        this.#wrapChildProcess(childProcess)
        this.#wrapBun(bun)
    }

    // Bun's execFile and exec start their process through the module's spawn, which is wrapped too.
    command(file: string, args: readonly string[], options: Options = {}): [string, string[], Options] {
        if (file === this.bwrap) return [file, [...args], options]
        const { cwd, shell, ...kept } = options
        const argv = shell ? [shell === true ? "/bin/sh" : shell, "-c", [file, ...args].join(" ")] : [file, ...args]
        return [this.bwrap, ["--dev-bind", this.root, "/", "--chdir", directory(cwd), "--", ...argv], kept]
    }

    #wrapChildProcess(childProcess: ChildProcess): void {
        const launcher =
            (original: Launch) =>
            (file: string, ...rest: unknown[]) => {
                const { args, options, tail } = parseArguments(rest)
                return original(...this.command(file, args, options), ...tail)
            }
        const target = childProcess as Record<keyof ChildProcess, unknown>
        target.spawn = launcher(childProcess.spawn as unknown as Launch)
        target.spawnSync = launcher(childProcess.spawnSync as unknown as Launch)
        const execFile = launcher(childProcess.execFile as unknown as Launch)
        const execFileSync = launcher(childProcess.execFileSync as unknown as Launch)
        target.execFile = withPromisified(execFile)
        target.execFileSync = execFileSync
        const viaShell =
            (launch: Launch) =>
            (command: string, ...rest: unknown[]) => {
                const { options, tail } = parseArguments(rest)
                return launch(shellOf(options), ["-c", command], { ...options, shell: undefined }, ...tail)
            }
        target.exec = withPromisified(viaShell(execFile))
        target.execSync = viaShell(execFileSync)
    }

    #wrapBun(bun: BunSpawn): void {
        const wrap =
            <T extends (...args: never[]) => unknown>(original: T) =>
            (first: string[] | ({ cmd: string[] } & Options), second?: Options) => {
                const [cmd, options] = Array.isArray(first) ? [first, second] : [first.cmd, first]
                const [file, args, kept] = this.command(cmd[0] ?? "", cmd.slice(1), options)
                return (original as unknown as (options: object) => unknown)({ ...kept, cmd: [file, ...args] })
            }
        const target = bun as Record<keyof BunSpawn, unknown>
        target.spawn = wrap(bun.spawn)
        target.spawnSync = wrap(bun.spawnSync)
    }
}

export function imageVariables(recorded: string): Record<string, string> {
    const variables: Record<string, string> = {}
    for (const entry of recorded.split("\0")) {
        const separator = entry.indexOf("=")
        const name = entry.slice(0, separator)
        if (separator > 0 && !VM_VARIABLES.has(name)) variables[name] = entry.slice(separator + 1)
    }
    return variables
}

function parseArguments(rest: unknown[]): { args: string[]; options: Options; tail: unknown[] } {
    const [first, ...others] = rest
    const args = Array.isArray(first) ? (first as string[]) : []
    const after = Array.isArray(first) || (first == null && others.length > 0) ? others : rest
    const [second, ...tail] = after
    if (typeof second === "object" && second !== null) return { args, options: second as Options, tail }
    return { args, options: {}, tail: after }
}

function directory(cwd: string | URL | undefined): string {
    return resolve(process.cwd(), cwd instanceof URL ? fileURLToPath(cwd) : (cwd ?? "."))
}

function shellOf(options: Options): string {
    return typeof options.shell === "string" ? options.shell : "/bin/sh"
}

// Node's exec and execFile promisify to { stdout, stderr }, which a plain wrapper would lose.
function withPromisified(launch: Launch): Launch {
    const promised = (...args: unknown[]) =>
        new Promise((resolve, reject) => {
            ;(launch as (...args: unknown[]) => unknown)(
                ...args,
                (error: Error | null, stdout: unknown, stderr: unknown) =>
                    error ? reject(Object.assign(error, { stdout, stderr })) : resolve({ stdout, stderr })
            )
        })
    return Object.assign(launch, { [promisify.custom]: promised })
}
