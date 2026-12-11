import { existsSync, readFileSync } from "node:fs"

const RECORDED = "/.terse/environment"
const VM_VARIABLES = new Set(["HOME", "HOSTNAME", "PWD", "OLDPWD", "SHLVL", "_"])

/** The variables the deployment's image sets; the VM makes the image the executor's root. */
export function imageEnvironment(recorded = RECORDED): Record<string, string> {
    return existsSync(recorded) ? imageVariables(readFileSync(recorded, "utf8")) : {}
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
