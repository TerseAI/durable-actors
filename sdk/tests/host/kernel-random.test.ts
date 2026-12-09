import assert from "node:assert/strict"
import nodeCrypto from "node:crypto"
import { after, test } from "node:test"

import { KernelRandom } from "../../src/host/kernel-random.js"

declare const Bun: { randomUUIDv7(encoding?: string, timestamp?: number): string | Buffer }

const webCrypto = Object.getPrototypeOf(crypto) as Crypto
const engine = {
    random: Math.random,
    getRandomValues: webCrypto.getRandomValues,
    randomUUID: webCrypto.randomUUID,
    randomUUIDv7: Bun.randomUUIDv7,
    node: { ...nodeCrypto }
}
let source = 0xab
const random = new KernelRandom(bytes => bytes.fill(source)).install()

after(() => {
    Math.random = engine.random
    Object.assign(webCrypto, { getRandomValues: engine.getRandomValues, randomUUID: engine.randomUUID })
    Bun.randomUUIDv7 = engine.randomUUIDv7
    Object.assign(nodeCrypto, engine.node)
})

test("web crypto draws from the given source", () => {
    assert.deepEqual([...crypto.getRandomValues(new Uint8Array(3))], [0xab, 0xab, 0xab])
    assert.deepEqual([...crypto.getRandomValues(new Uint16Array(1))], [0xabab])
    assert.equal(crypto.randomUUID(), "abababab-abab-4bab-abab-abababababab")
    assert.throws(() => crypto.getRandomValues(new Float32Array(1)), { name: "TypeMismatchError" })
})

test("node:crypto draws from the given source", async () => {
    assert.equal(nodeCrypto.randomBytes(2).toString("hex"), "abab")
    assert.equal(nodeCrypto.randomUUID(), "abababab-abab-4bab-abab-abababababab")
    assert.deepEqual([...nodeCrypto.randomFillSync(new Uint32Array(4), 1, 2)], [0, 0xabababab, 0xabababab, 0])
    assert.equal(nodeCrypto.randomFillSync(new DataView(new ArrayBuffer(4)), 2).getUint32(0), 0xabab)
    assert.equal(nodeCrypto.randomInt(7, 8), 7)
    assert.equal(nodeCrypto.randomInt(1000), 0xabababababab % 1000)
    const filled = await new Promise<Buffer>(resolve =>
        nodeCrypto.randomFill(Buffer.alloc(3), 1, (_, buffer) => resolve(buffer))
    )
    assert.equal(filled.toString("hex"), "00abab")
    const bytes = await new Promise<Buffer>(resolve => nodeCrypto.randomBytes(1, (_, buffer) => resolve(buffer)))
    assert.equal(bytes.toString("hex"), "ab")
    assert.throws(() => nodeCrypto.randomInt(5, 5), { code: "ERR_OUT_OF_RANGE" })
})

test("a version 7 UUID keeps its timestamp and draws the rest from the given source", () => {
    assert.match(String(Bun.randomUUIDv7("hex", 1)), /^00000000-0001-7[0-9a-f]{3}-abab-abababababab$/)
    assert.match(String(Bun.randomUUIDv7(undefined, 1)), /^00000000-0001-7[0-9a-f]{3}-abab-abababababab$/)
    assert.match(String(Bun.randomUUIDv7()), /^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-abab-abababababab$/)
    assert.equal(Bun.randomUUIDv7("buffer", 1).toString("hex").slice(16), "abababababababab")
    assert.equal(Bun.randomUUIDv7("base64").length, 24)
})

test("every draw is counted", () => {
    const before = random.draws
    Math.random()
    crypto.randomUUID()
    nodeCrypto.randomBytes(1)
    assert.equal(random.draws, before + 3)
})

test("Math.random draws ahead only from what the source gives after it is told to", () => {
    source = 0
    assert.equal(Math.random(), 0)
    source = 0xff
    random.drawAhead()
    assert.equal(Math.random(), 1 - 2 ** -53)
    source = 0
    for (let call = 1; call < 512; call++) assert.equal(Math.random(), 1 - 2 ** -53)
    assert.equal(Math.random(), 0)
})
