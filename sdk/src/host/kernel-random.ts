import { openSync, readSync } from "node:fs"

/** Fills its argument with randomness no other VM has drawn. */
type Entropy = (bytes: Uint8Array) => void

type Callback<T> = (error: null, value: T) => void
type Fillable = ArrayBuffer | ArrayBufferView
type UuidEncoding = "hex" | "base64" | "base64url" | "buffer"
type UuidV7 = (encoding?: UuidEncoding, timestamp?: number | Date) => string | Buffer
type Uuid = ReturnType<Crypto["randomUUID"]>

/**
 * Serves the randomness JavaScript asks for from the kernel. The engine draws ahead into the process's
 * memory, and every VM restored from one snapshot would hand out the same bytes.
 */
class KernelRandom {
    /** How many times JavaScript has asked for randomness. */
    draws = 0
    readonly #entropy: Entropy

    constructor(entropy: Entropy = kernelEntropy()) {
        this.#entropy = entropy
    }

    install(): this {
        Math.random = () => fraction(this.#fill(new Uint32Array(2)))
        this.#replaceWebCrypto()
        this.#replaceNodeCrypto()
        this.#replaceBun()
        return this
    }

    /** A module that imported node:crypto before `install` holds the engine's functions for good. */
    async verify(): Promise<void> {
        const { randomBytes } = await import("node:crypto")
        if (randomBytes !== process.getBuiltinModule("node:crypto").randomBytes)
            throw new Error("node:crypto was imported before its randomness was replaced")
    }

    /** Lets Math.random draw ahead, for a process no snapshot will be taken of. */
    drawAhead(): void {
        const pool = new Uint32Array(1024)
        let next = pool.length
        const word = (): number => {
            if (next === pool.length) {
                this.#entropy(bytesOf(pool))
                next = 0
            }
            return pool[next++] ?? 0
        }
        Math.random = () => fraction([word(), word()])
    }

    #replaceWebCrypto(): void {
        const prototype = Object.getPrototypeOf(crypto) as Crypto
        const validated = prototype.getRandomValues
        prototype.getRandomValues = <T extends ArrayBufferView>(array: T): T =>
            this.#fill(validated.call(crypto, array) as T)
        prototype.randomUUID = () => this.#uuid()
    }

    #replaceNodeCrypto(): void {
        const node = process.getBuiltinModule("node:crypto")
        const { randomBytes, randomFillSync, randomFill, randomInt } = node
        const fillSync = <T extends Fillable>(buffer: T, offset?: number, size?: number): T => {
            randomFillSync(buffer as never, offset, size)
            this.#fill(filled(buffer, offset, size))
            return buffer
        }
        Object.assign(node, {
            randomBytes: (size: number, callback?: Callback<Buffer>) =>
                deliver(this.#fill(randomBytes(size)), callback),
            randomFillSync: fillSync,
            randomFill: (buffer: Fillable, ...rest: unknown[]) => {
                const callback = rest.pop()
                if (typeof callback !== "function") return randomFill(buffer as never, callback as never)
                deliver(fillSync(buffer, ...(rest as number[])), callback as Callback<Fillable>)
            },
            randomInt: (...range: unknown[]) => this.#integer(randomInt, range),
            randomUUID: () => this.#uuid(),
            randomUUIDv7: () => Bun.randomUUIDv7()
        })
    }

    #replaceBun(): void {
        const native = Bun.randomUUIDv7
        Bun.randomUUIDv7 = (...options) => this.#uuidV7(native, ...options)
    }

    #uuid(): Uuid {
        const bytes = this.#fill(Buffer.alloc(16))
        bytes[6] = ((bytes[6] ?? 0) & 0x0f) | 0x40
        bytes[8] = ((bytes[8] ?? 0) & 0x3f) | 0x80
        return dashed(bytes)
    }

    /** Keeps the engine's timestamp and counter, and replaces the random half. */
    #uuidV7(native: UuidV7, ...options: unknown[]): string | Buffer {
        const encoding = typeof options[0] === "string" ? (options.shift() as UuidEncoding) : "hex"
        const bytes = native("buffer", options[0] as number | Date | undefined) as Buffer
        const random = this.#fill(bytes.subarray(8))
        random[0] = ((random[0] ?? 0) & 0x3f) | 0x80
        if (encoding === "buffer") return bytes
        return encoding === "hex" ? dashed(bytes) : bytes.toString(encoding)
    }

    /** An integer in the range `randomInt` was given, which the engine's is left to reject. */
    #integer(validate: (min: number, max: number) => unknown, range: unknown[]): number | undefined {
        const callback = typeof range.at(-1) === "function" ? (range.pop() as Callback<number>) : undefined
        validate(...(range as [number, number]))
        const [min, max] = (range.length === 1 ? [0, range[0]] : range) as [number, number]
        return deliver(min + this.#below(max - min), callback)
    }

    /** An integer below `range`, drawn from 48 bits as node:crypto does, without favouring any. */
    #below(range: number): number {
        const unbiased = 2 ** 48 - (2 ** 48 % range)
        for (;;) {
            const drawn = this.#fill(Buffer.alloc(6)).readUIntBE(0, 6)
            if (drawn < unbiased) return drawn % range
        }
    }

    #fill<T extends ArrayBufferView>(target: T): T {
        this.draws++
        this.#entropy(bytesOf(target))
        return target
    }
}

declare const Bun: { randomUUIDv7: UuidV7 }

function kernelEntropy(): Entropy {
    const urandom = openSync("/dev/urandom", "r")
    return bytes => {
        for (let read = 0; read < bytes.length;) read += readSync(urandom, bytes, read, bytes.length - read, null)
    }
}

function fraction([high = 0, low = 0]: ArrayLike<number> & Iterable<number>): number {
    return ((high >>> 5) * 67_108_864 + (low >>> 6)) / 9_007_199_254_740_992
}

/** The bytes node:crypto fills, which counts offset and size in the buffer's elements. */
function filled(buffer: Fillable, offset = 0, size?: number): Uint8Array {
    const bytes = ArrayBuffer.isView(buffer) ? bytesOf(buffer) : new Uint8Array(buffer)
    const element = (buffer as { BYTES_PER_ELEMENT?: number }).BYTES_PER_ELEMENT ?? 1
    return bytes.subarray(offset * element, size === undefined ? undefined : (offset + size) * element)
}

function bytesOf(view: ArrayBufferView): Uint8Array {
    return new Uint8Array(view.buffer, view.byteOffset, view.byteLength)
}

function dashed(uuid: Buffer): Uuid {
    const hex = uuid.toString("hex")
    return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`
}

function deliver<T>(value: T, callback?: Callback<T>): T | undefined {
    if (!callback) return value
    setImmediate(callback, null, value)
    return undefined
}

export { KernelRandom }
export type { Entropy }
