import assert from "node:assert/strict"
import * as nodeChildProcess from "node:child_process"
import { chmodSync, mkdtempSync, writeFileSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { test } from "node:test"
import { promisify } from "node:util"

import { ProjectEnvironment, imageVariables } from "../../src/host/project-environment.js"

declare const Bun: {
    spawn: (cmd: string[], options?: object) => { stdout: ReadableStream; exited: Promise<number> }
    spawnSync: (cmd: string[], options?: object) => { stdout: Buffer }
}

test("every way of starting a process enters the image", async () => {
    const bwrap = join(mkdtempSync(join(tmpdir(), "environment-")), "bwrap")
    writeFileSync(bwrap, '#!/bin/sh\nprintf "%s " "$@"\n')
    chmodSync(bwrap, 0o755)
    const childProcess = { ...nodeChildProcess }
    const bun = { spawn: Bun.spawn, spawnSync: Bun.spawnSync }
    const env: NodeJS.ProcessEnv = {}
    const environment = new ProjectEnvironment("/env", { PATH: "/opt/bin:/usr/bin" }, bwrap)
    environment.install({ childProcess, bun, env })
    const entered = (cwd: string, ...argv: string[]) => `--dev-bind /env / --chdir ${cwd} -- ${argv.join(" ")} `

    assert.equal(env.PATH, "/opt/bin:/usr/bin")
    assert.deepEqual(environment.command(bwrap, ["--", "git"], {}), [bwrap, ["--", "git"], {}])
    assert.equal(
        childProcess.execFileSync("git", ["status"], { cwd: "/tmp" }).toString(),
        entered("/tmp", "git", "status")
    )
    assert.equal(
        childProcess.execSync("ls | wc", { cwd: "/scratch" }).toString(),
        entered("/scratch", "/bin/sh", "-c", "ls | wc")
    )
    assert.equal(
        (await promisify(childProcess.exec)("echo hi", { cwd: "/tmp" })).stdout,
        entered("/tmp", "/bin/sh", "-c", "echo hi")
    )
    assert.equal(
        (await promisify(childProcess.execFile)("claude", ["-p"], { cwd: "/tmp" })).stdout,
        entered("/tmp", "claude", "-p")
    )
    assert.equal(
        childProcess.spawnSync("npm test", { shell: true, cwd: "/tmp" }).stdout.toString(),
        entered("/tmp", "/bin/sh", "-c", "npm test")
    )
    const child = childProcess.spawn("codex", ["exec"], { cwd: "/tmp" })
    let output = ""
    child.stdout.on("data", chunk => (output += chunk))
    await new Promise(resolve => child.on("close", resolve))
    assert.equal(output, entered("/tmp", "codex", "exec"))
    assert.equal(bun.spawnSync(["rg", "x"], { cwd: "/tmp" }).stdout.toString(), entered("/tmp", "rg", "x"))
})

test("the image's variables leave the VM's own alone", () => {
    assert.deepEqual(imageVariables("PATH=/opt/bin\0HOME=/root\0EMPTY=\0A=b=c\0"), {
        PATH: "/opt/bin",
        EMPTY: "",
        A: "b=c"
    })
})
