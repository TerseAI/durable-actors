import assert from "node:assert/strict"
import { mkdtempSync, writeFileSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { test } from "node:test"

import { imageEnvironment, imageVariables } from "../../src/host/project-environment.js"

test("the image's variables leave the VM's own alone", () => {
    assert.deepEqual(imageVariables("PATH=/opt/bin\0HOME=/root\0EMPTY=\0A=b=c\0"), {
        PATH: "/opt/bin",
        EMPTY: "",
        A: "b=c"
    })
})

test("a deployment without an image adds no variables", () => {
    const recorded = join(mkdtempSync(join(tmpdir(), "environment-")), "environment")
    assert.deepEqual(imageEnvironment(recorded), {})
    writeFileSync(recorded, "PATH=/opt/bin\0")
    assert.deepEqual(imageEnvironment(recorded), { PATH: "/opt/bin" })
})
