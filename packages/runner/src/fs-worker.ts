// File worker: NDJSON requests on stdin, one reply per line on stdout, node:fs on paths as given.
import fs from "node:fs/promises"
import path from "node:path"
import readline from "node:readline"

type Request = { id: unknown; op: string; path: string; to?: string; data?: string; range?: { offset: number; length: number } }

const kind = (s: { isFile(): boolean; isDirectory(): boolean; isSymbolicLink(): boolean }) =>
  s.isFile() ? "file" : s.isDirectory() ? "directory" : s.isSymbolicLink() ? "symlink" : "other"
const info = (s: Awaited<ReturnType<typeof fs.stat>>) => ({ type: kind(s), size: s.size, mtimeMs: s.mtimeMs })
const missing = (e: any) => e?.code === "ENOENT" || e?.code === "ENOTDIR"

class Refused extends Error {
  constructor(
    readonly kind: string,
    readonly actual?: string,
  ) {
    super(kind)
  }
}

const stat = async (p: string, follow: boolean) => {
  try {
    return info(await (follow ? fs.stat(p) : fs.lstat(p)))
  } catch (e) {
    if (missing(e)) throw new Refused("not_found")
    throw e
  }
}

const ops: Record<string, (req: Request) => Promise<unknown>> = {
  stat: ({ path: p }) => stat(p, false),
  read: async ({ path: p, range }) => {
    const i = await stat(p, true)
    if (i.type !== "file") throw new Refused("wrong_kind", i.type)
    if (!range) return { info: i, data: (await fs.readFile(p)).toString("base64") }
    const h = await fs.open(p, "r")
    try {
      const buf = Buffer.alloc(range.length)
      const { bytesRead } = await h.read(buf, 0, range.length, range.offset)
      return { info: i, data: buf.subarray(0, bytesRead).toString("base64") }
    } finally {
      await h.close()
    }
  },
  list: async ({ path: p }) => {
    const i = await stat(p, true)
    if (i.type !== "directory") throw new Refused("wrong_kind", i.type)
    return (await fs.readdir(p, { withFileTypes: true })).map((e) => ({ name: e.name, type: kind(e) }))
  },
  folders: async ({ path: p }) => {
    await stat(p, true)
    const out: Array<{ name: string }> = []
    for (const e of await fs.readdir(p, { withFileTypes: true })) {
      if (!e.isDirectory() && !e.isSymbolicLink()) continue
      try {
        await fs.readdir(path.join(p, e.name))
        out.push({ name: e.name })
      } catch {}
    }
    return out
  },
  write: async ({ path: p, data }) => {
    await fs.mkdir(path.dirname(p), { recursive: true })
    await fs.writeFile(p, Buffer.from(data!, "base64"))
  },
  append: async ({ path: p, data }) => {
    await fs.appendFile(p, Buffer.from(data!, "base64"))
  },
  remove: async ({ path: p }) => {
    await fs.rm(p, { recursive: true, force: true })
  },
  mkdir: async ({ path: p }) => {
    await fs.mkdir(p, { recursive: true })
  },
  move: async ({ path: from, to }) => {
    await stat(from, false)
    let dest = to!
    try {
      if ((await stat(to!, false)).type === "directory") dest = path.join(to!, path.basename(from))
    } catch (e) {
      if (!(e instanceof Refused)) throw e
    }
    await fs.rename(from, dest)
  },
}

const out = (message: unknown) => process.stdout.write(`${JSON.stringify(message)}\n`)

// Requests run one at a time in arrival order, so a write is on disk before the append that follows it.
let queue = Promise.resolve()
readline.createInterface({ input: process.stdin }).on("line", (line) => {
  queue = queue.then(async () => {
    let req: Request
    try {
      req = JSON.parse(line)
    } catch {
      return
    }
    try {
      out({ id: req.id, ok: true, result: (await ops[req.op]!(req)) ?? null })
    } catch (e: any) {
      out({
        id: req.id,
        ok: false,
        error: e instanceof Refused ? { kind: e.kind, actual: e.actual } : { kind: "failed", message: `${e.code ?? ""} ${e.message}`.trim() },
      })
    }
  })
})
