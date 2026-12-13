import { execFile } from "node:child_process"
import { createHash } from "node:crypto"
import { access, chmod, mkdtemp, readFile, readdir, rename, rm, stat, writeFile } from "node:fs/promises"
import path from "node:path"
import { promisify } from "node:util"

import { errorMessage } from "../errors.js"

const run = promisify(execFile)

const MARKER = ".durable-actors-bundle"
const ENVIRONMENT = ".environment"
const GIB = 1024 ** 3
/** sandboxd pads every disk to this size. */
const CAPACITY = 8 * GIB
const ENTRY = "actors.mjs"
const COMPILED = "actors.js"
const BYTECODE = "actors.js.jsc"
/**
 * Bun writes no bytecode for CommonJS that still reads `import.meta`, as SDK bundles do, and
 * inlines the build's `__dirname` and `__filename`.
 */
const COMMONJS_GLOBALS = { require: "require", dirname: "module.path", filename: "module.filename" }

export interface DeploymentDisk {
    /** The deployment's published files, which the disk takes over. */
    files: string
    output: string
    /** The project's image, which the VM's spawned processes run in. */
    environment?: string
}

/**
 * Packs the squashfs a Firecracker VM mounts as its code: the files with bytecode when the code
 * can be CommonJS, the marker that tells the host they are installed, and the project's image.
 * Bytecode only loads in the Bun that compiled it, so this must run in the guest's Bun.
 */
export async function packDeploymentDisk({ files, output, environment }: DeploymentDisk) {
    const key = await bundleKey(files)
    const bytecode = await compileBytecode(files)
    await writeFile(path.join(files, MARKER), key)
    await chmod(files, 0o755)
    await pack(files, output, environment)
    const { size } = await stat(output)
    if (size > CAPACITY)
        throw new Error(
            `The deployment's disk is ${(size / GIB).toFixed(1)} GiB, over the ${CAPACITY / GIB} GiB limit. Remove build tools and caches from the Dockerfile's final stage.`
        )
    return { bytecode, bytes: size }
}

/** The bundle key durable-actors computes from the published files' paths and digests. */
export async function bundleKey(files: string): Promise<string> {
    const entries = await readdir(files, { recursive: true, withFileTypes: true })
    const digests = await Promise.all(
        entries
            .filter(entry => entry.isFile())
            .map(async entry => {
                const file = path.join(entry.parentPath, entry.name)
                const digest = createHash("sha256")
                    .update(await readFile(file))
                    .digest("base64url")
                return [path.relative(files, file).split(path.sep).join("/"), digest] as const
            })
    )
    digests.sort(([left], [right]) => Buffer.compare(Buffer.from(left), Buffer.from(right)))
    const hash = createHash("sha256")
    for (const [file, digest] of digests) hash.update(`${file}\0${digest}\n`)
    return hash.digest("base64url")
}

/** Bytecode skips parsing on import. Bun only loads it for CommonJS, so other code stays ESM. */
export async function compileBytecode(files: string): Promise<boolean> {
    if (!(await exists(path.join(files, ENTRY))) || (await exists(path.join(files, COMPILED)))) return false
    const out = await mkdtemp(path.join(path.dirname(files), "bytecode-"))
    try {
        await run(bun(), bytecodeArguments(path.join(files, ENTRY), out), {
            timeout: 120_000,
            maxBuffer: 16 * 1024 * 1024
        })
        for (const name of [COMPILED, BYTECODE]) await access(path.join(out, name))
        for (const name of [COMPILED, BYTECODE]) await rename(path.join(out, name), path.join(files, name))
        await writeFile(path.join(files, ENTRY), `export * from "./${COMPILED}";\n`)
        return true
    } catch (error) {
        const reason = (error as { stderr?: string }).stderr?.trim() || errorMessage(error)
        process.stderr.write(`bytecode skipped: ${reason.slice(0, 300)}\n`)
        return false
    } finally {
        await rm(out, { recursive: true, force: true })
    }
}

function bytecodeArguments(entry: string, out: string): string[] {
    return [
        "build",
        entry,
        `--outdir=${out}`,
        "--target=bun",
        "--format=cjs",
        "--bytecode",
        "--minify-syntax",
        "--minify-whitespace",
        "--no-macros",
        "--external=*",
        ...Object.entries(COMMONJS_GLOBALS).map(([from, to]) => `--define=import.meta.${from}=${to}`)
    ]
}

/**
 * Code alone stays uncompressed, so imports pay for no decompression. With an image, the image
 * packs first and becomes `.environment` below the code. Files the packing user cannot read
 * are ones the VM's unprivileged processes could not read either.
 */
async function pack(files: string, output: string, environment?: string): Promise<void> {
    const quiet = ["-noappend", "-no-xattrs", "-quiet", "-no-progress"]
    if (!environment) return mksquashfs([files, output, ...quiet, "-noI", "-noD", "-noF"])
    await mksquashfs([environment, output, ...quiet, "-comp", "zstd"])
    await mksquashfs([
        files,
        output,
        "-root-becomes",
        ENVIRONMENT,
        "-no-xattrs",
        "-no-recovery",
        "-quiet",
        "-no-progress"
    ])
}

async function mksquashfs(args: string[]): Promise<void> {
    await run("mksquashfs", args, { maxBuffer: 16 * 1024 * 1024 })
}

function bun(): string {
    return process.versions.bun ? process.execPath : "bun"
}

async function exists(file: string): Promise<boolean> {
    return access(file).then(
        () => true,
        () => false
    )
}
