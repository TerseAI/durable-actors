import { build } from "esbuild"
import { readFile } from "node:fs/promises"
import { createRequire } from "node:module"
import path from "node:path"

const require = createRequire(import.meta.url)

// TypeScript's enum values differ between majors, and TypeScript 7 has no compiler API. Bundling these
// libraries makes them share the SDK's TypeScript instead of resolving a separate install.
await bundle("declarations", "dts-bundle-generator")
await bundle("json-schema", "typescript-json-schema")

async function bundle(module, library) {
    const directory = path.dirname(require.resolve(`${library}/package.json`))
    const license = await readFile(path.join(directory, "LICENSE"), "utf8")
    await build({
        entryPoints: [`src/compiler/${module}.ts`],
        outfile: `dist/compiler/${module}.js`,
        bundle: true,
        platform: "node",
        format: "esm",
        external: ["typescript", "ts-node", "../errors.js"],
        sourcemap: true,
        banner: {
            js: `/*! ${library}\n${license}*/\nimport { createRequire } from "node:module"; const require = createRequire(import.meta.url);`
        }
    })
}
