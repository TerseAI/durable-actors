import assert from "node:assert/strict"
import { execFile } from "node:child_process"
import { mkdir, mkdtemp, readFile, writeFile } from "node:fs/promises"
import { tmpdir } from "node:os"
import path from "node:path"
import { type TestContext, test } from "node:test"
import { promisify } from "node:util"

import { bundleKey, compileBytecode, packDeploymentDisk } from "../../src/compiler/deployment-disk.js"

const run = promisify(execFile)

test("the disk marker is the bundle key durable-actors computes", async t => {
    const files = await code(t, { "actors.mjs": "code", "lib/a.js": "a" })

    assert.equal(await bundleKey(files), "e77wCUqVgxPEpHWSTAcwI7sFgHg--YsRXzwnEM9EKkc")
})

test("code compiles to bytecode behind its entrypoint", async t => {
    const files = await code(t, { "actors.mjs": "export const version = 1;\n" })

    assert.equal(await compileBytecode(files), true)

    await readFile(path.join(files, "actors.js.jsc"))
    assert.equal(await readFile(path.join(files, "actors.mjs"), "utf8"), 'export * from "./actors.js";\n')
})

test("code that cannot be CommonJS stays ESM", async t => {
    const source = "export const version = await Promise.resolve(1);\n"
    const files = await code(t, { "actors.mjs": source })

    assert.equal(await compileBytecode(files), false)

    assert.equal(await readFile(path.join(files, "actors.mjs"), "utf8"), source)
})

test("an image packs below the code with the marker beside it", async t => {
    if (!(await has("mksquashfs"))) return t.skip("mksquashfs is not installed")
    const files = await code(t, { "actors.mjs": "export const version = await Promise.resolve(1);\n" })
    const image = path.join(path.dirname(files), "image")
    await mkdir(path.join(image, "usr/bin"), { recursive: true })
    await writeFile(path.join(image, "usr/bin/tool"), "tool")
    const output = path.join(path.dirname(files), "disk.squashfs")

    const packed = await packDeploymentDisk({ files, output, environment: image })

    assert.equal(packed.bytecode, false)
    const { stdout } = await run("unsquashfs", ["-l", output])
    for (const entry of ["actors.mjs", ".durable-actors-bundle", ".environment/usr/bin/tool"])
        assert.match(stdout, new RegExp(`squashfs-root/${entry.replaceAll(".", "\\.")}\\n`))
})

async function code(t: TestContext, contents: Record<string, string>): Promise<string> {
    const root = await mkdtemp(path.join(tmpdir(), "deployment-disk-"))
    t.after(() => run("rm", ["-rf", root]))
    const files = path.join(root, "files")
    for (const [name, text] of Object.entries(contents)) {
        await mkdir(path.dirname(path.join(files, name)), { recursive: true })
        await writeFile(path.join(files, name), text)
    }
    return files
}

async function has(command: string): Promise<boolean> {
    return run("sh", ["-c", `command -v ${command}`]).then(
        () => true,
        () => false
    )
}
