import { afterAll, expect, test } from "bun:test"
import { createHash } from "node:crypto"
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs"
import { tmpdir } from "node:os"
import path from "node:path"

type Frame = Record<string, any>

const MAIN = path.join(import.meta.dir, "..", "src", "main.ts")
const SCRATCH = mkdtempSync(path.join(tmpdir(), "runner-test-"))
const NO_LOCK = path.join(SCRATCH, "no-lock.exe")
const children: Array<{ kill: () => void }> = []
const closers: Array<() => void> = []
afterAll(() => {
  for (const child of children) child.kill()
  for (const close of closers) close()
  rmSync(SCRATCH, { recursive: true, force: true })
})

const b64 = (text: string) => Buffer.from(text).toString("base64")
const sha = (bytes: string | Uint8Array) => createHash("sha256").update(bytes).digest("hex")
const alive = (pid: number) => {
  try {
    process.kill(pid, 0)
    return true
  } catch {
    return false
  }
}
const dir = (name: string) => mkdtempSync(path.join(SCRATCH, `${name}-`))

async function until<T>(predicate: () => T, what: string, ms = 15_000): Promise<NonNullable<T>> {
  for (let waited = 0; waited < ms; waited += 50) {
    const hit = predicate()
    if (hit) return hit as NonNullable<T>
    await Bun.sleep(50)
  }
  throw new Error(`no ${what} within ${ms} ms`)
}

interface Connection {
  readonly ws: any
  readonly frames: Frame[]
}

/** A router's runner link: acks numbered frames, numbers its own per session; `drop` closes the first connection once it returns true. */
function router(drop: (frames: Frame[]) => boolean = () => false) {
  const connections: Connection[] = []
  const numbered = new Map<string, number>()
  const server = Bun.serve({
    port: 0,
    hostname: "127.0.0.1",
    fetch: (req, srv) => (srv.upgrade(req) ? undefined : new Response("no", { status: 400 })),
    websocket: {
      open: (ws) => void connections.push({ ws, frames: [] }),
      message: (ws, data) => {
        const c = connections.find((x) => x.ws === ws)!
        const frame = JSON.parse(String(data))
        c.frames.push(frame)
        if (frame.n !== undefined) ws.send(JSON.stringify({ type: "ack", session: frame.session, n: frame.n }))
        if (connections.indexOf(c) === 0 && drop(c.frames)) ws.close()
      },
    },
  })
  closers.push(() => server.stop(true))
  const all = () => connections.flatMap((c) => c.frames)
  return {
    url: `ws://127.0.0.1:${server.port}`,
    connections,
    all,
    /** Sends to the latest connection, numbering session frames other than `forget`. */
    send: (frame: Frame) => {
      const out = { ...frame }
      if (out.session !== undefined && out.type !== "forget") {
        const n = (numbered.get(out.session) ?? 0) + 1
        numbered.set(out.session, n)
        out.n = n
      }
      connections[connections.length - 1]!.ws.send(JSON.stringify(out))
    },
    register: (i = 0) => until(() => connections[i]?.frames.find((f) => f.type === "register"), `register ${i}`),
    reply: (session: string) =>
      until(() => all().find((f) => f.session === session && (f.type === "exited" || f.type === "exec-failed")), `${session} reply`),
    text: (session: string, stream = "stdout") =>
      [...new Map(all().filter((f) => f.type === "output" && f.session === session && f.stream === stream).map((f) => [f.n, f])).values()]
        .map((f) => Buffer.from(f.data, "base64").toString())
        .join(""),
  }
}

/** Starts the runner from source against `url`: `{ proc, self, root }`. */
function runner(url: string, opts: { args?: string[]; root?: string; self?: string; cwd?: string; env?: Record<string, string> } = {}) {
  const root = opts.root ?? dir("root")
  const self = opts.self ?? path.join(dir("self"), "runner.exe")
  if (!existsSync(self)) writeFileSync(self, "runner build one")
  const proc = Bun.spawn(
    [process.execPath, MAIN, "--link", url, "--provider", "test", "--workspace-root", root, "--self", self, "--lock", NO_LOCK, ...(opts.args ?? [])],
    { cwd: opts.cwd ?? SCRATCH, env: { ...process.env, ...opts.env }, stdout: "inherit", stderr: "inherit" },
  )
  children.push(proc)
  return { proc, self, root }
}

/** Serves `bytes` on an ephemeral port after `delay` ms: `{ url, requests }`. */
function serve(bytes: string | Uint8Array, delay = 0) {
  let requests = 0
  const server = Bun.serve({
    port: 0,
    hostname: "127.0.0.1",
    fetch: async () => {
      requests += 1
      if (delay) await Bun.sleep(delay)
      return new Response(bytes)
    },
  })
  closers.push(() => server.stop(true))
  return { url: `http://127.0.0.1:${server.port}/program.exe`, requests: () => requests }
}

const sh = (script: string) => ({ program: "/bin/sh", args: ["-c", script] })

/** Runs NDJSON requests through an `fs-worker` exec and returns the replies by id. */
async function worker(r: ReturnType<typeof router>, session: string, requests: Frame[]) {
  const ws = dir("fsw")
  r.send({ type: "exec", session, workspace: ws, cwd: ws, env: {}, program: "fs-worker", args: [] })
  await until(() => r.all().find((f) => f.session === session && f.type === "exec-started"), `${session} started`)
  r.send({ type: "stdin", session, data: b64(requests.map((q) => JSON.stringify(q) + "\n").join("")) })
  const replies = await until(() => {
    const lines = r.text(session).split("\n").filter(Boolean)
    return lines.length >= requests.length && lines.map((l) => JSON.parse(l))
  }, `${session} replies`)
  r.send({ type: "stdin", session, data: "", end: true })
  return new Map(replies.map((reply: Frame) => [reply.id, reply]))
}

test("each exec-channel frame is answered per the contract", async () => {
  const r = router()
  runner(r.url)
  await r.register()
  const ws = dir("ws")
  mkdirSync(path.join(ws, "sub"))

  r.send({ type: "exec", session: "e1", workspace: ws, cwd: path.join(ws, "sub"), env: { EXEC_PROBE: "x" },
    ...sh('printf "%s|%s" "$PWD" "$EXEC_PROBE"; printf err >&2; exit 4') })
  const exited = await r.reply("e1")
  const started = r.all().find((f) => f.type === "exec-started" && f.session === "e1")!
  expect(exited.type).toBe("exited")
  expect(exited.code).toBe(4)
  expect(Number.isInteger(started.pid)).toBe(true)
  expect(r.all().indexOf(started)).toBeLessThan(r.all().indexOf(exited))
  expect(r.text("e1")).toBe(`${path.join(ws, "sub")}|x`)
  expect(r.text("e1", "stderr")).toBe("err")

  r.send({ type: "exec", session: "e2", workspace: ws, cwd: ws, env: {}, ...sh("tr a-z A-Z") })
  await until(() => r.all().find((f) => f.type === "exec-started" && f.session === "e2"), "e2 started")
  r.send({ type: "stdin", session: "e2", data: b64("abc") })
  r.send({ type: "stdin", session: "e2", data: b64("def"), end: true })
  expect((await r.reply("e2")).code).toBe(0)
  expect(r.text("e2")).toBe("ABCDEF")

  r.send({ type: "exec", session: "e3", workspace: ws, cwd: ws, env: {}, ...sh("sleep 1000 & echo $!; wait") })
  const e3 = await until(() => r.all().find((f) => f.type === "exec-started" && f.session === "e3"), "e3 started")
  const grandchild = Number(await until(() => r.text("e3").includes("\n") && r.text("e3").trim(), "grandchild pid"))
  expect(alive(grandchild)).toBe(true)
  r.send({ type: "kill", session: "e3" })
  expect((await r.reply("e3")).type).toBe("exited")
  await until(() => !alive(grandchild) && !alive(e3.pid), "tree gone", 10_000)

  r.send({ type: "exec", session: "e4", workspace: ws, cwd: ws, env: {}, ...sh("sleep 1000") })
  await until(() => r.all().find((f) => f.type === "exec-started" && f.session === "e4"), "e4 started")
  for (const session of ["e1", "e2", "e3"]) r.send({ type: "forget", session })
  await Bun.sleep(300)
  r.connections[0]!.ws.close()
  const again = await r.register(1)
  expect(again.execs).toEqual(["e4"])
  r.send({ type: "kill", session: "e4" })
}, 60_000)

test("output is resent after a redial", async () => {
  const r = router((frames) => frames.some((f) => f.type === "output"))
  runner(r.url)
  await r.register()
  const ws = dir("ws")
  r.send({ type: "exec", session: "d1", workspace: ws, cwd: ws, env: {}, ...sh("printf before; sleep 0.6; printf after") })
  const second = await until(() => r.connections[1]?.frames.find((f) => f.type === "exited") && r.connections[1], "exited after the redial")
  expect(r.text("d1")).toBe("beforeafter")
  expect(second.frames.some((f) => f.type === "output" && Buffer.from(f.data, "base64").toString() === "after")).toBe(true)
  expect(second.frames[0]!.type).toBe("register")
  expect(second.frames[0]!.execs).toEqual(["d1"])
}, 30_000)

test("mkdir creates a folder or answers an error", async () => {
  const r = router()
  runner(r.url)
  await r.register()
  const target = path.join(dir("mkdir"), "made")
  r.send({ type: "mkdir", id: "m1", path: target })
  const made = await until(() => r.all().find((f) => f.type === "explored" && f.id === "m1"), "explored m1")
  expect(made.error).toBeUndefined()
  expect(existsSync(target)).toBe(true)

  const file = path.join(dir("mkdir"), "file.txt")
  writeFileSync(file, "x")
  r.send({ type: "mkdir", id: "m2", path: path.join(file, "made") })
  const refused = await until(() => r.all().find((f) => f.type === "explored" && f.id === "m2"), "explored m2")
  expect(typeof refused.error).toBe("string")
  expect("result" in refused).toBe(false)
}, 30_000)

test("the fs-worker answers stat, list, read, write, append, remove, mkdir, move and folders", async () => {
  const r = router()
  runner(r.url)
  await r.register()
  const base = dir("fs")
  const a = path.join(base, "a.txt")
  const d = path.join(base, "d")
  const replies = await worker(r, "w1", [
    { id: 1, op: "write", path: a, data: b64("hello") },
    { id: 2, op: "append", path: a, data: b64(" world") },
    { id: 3, op: "read", path: a },
    { id: 4, op: "read", path: a, range: { offset: 6, length: 5 } },
    { id: 5, op: "stat", path: a },
    { id: 6, op: "mkdir", path: path.join(d, "e") },
    { id: 7, op: "list", path: base },
    { id: 8, op: "folders", path: base },
    { id: 9, op: "move", path: a, to: d },
    { id: 10, op: "stat", path: path.join(d, "a.txt") },
    { id: 11, op: "remove", path: d },
    { id: 12, op: "stat", path: d },
  ])
  for (const id of [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11]) expect(replies.get(id)?.ok).toBe(true)
  expect(Buffer.from(replies.get(3)!.result.data, "base64").toString()).toBe("hello world")
  expect(Buffer.from(replies.get(4)!.result.data, "base64").toString()).toBe("world")
  expect(replies.get(5)!.result).toMatchObject({ type: "file", size: 11 })
  expect(replies.get(7)!.result.sort((x: Frame, y: Frame) => x.name.localeCompare(y.name))).toEqual([
    { name: "a.txt", type: "file" },
    { name: "d", type: "directory" },
  ])
  expect(replies.get(8)!.result).toEqual([{ name: "d" }])
  expect(replies.get(10)!.result.type).toBe("file")
  expect(replies.get(12)).toMatchObject({ ok: false, error: { kind: "not_found" } })
}, 30_000)

test("an unlistable folder is an error to folders", async () => {
  const r = router()
  runner(r.url)
  await r.register()
  const base = dir("folders")
  mkdirSync(path.join(base, "readable"))
  mkdirSync(path.join(base, "denied"))
  writeFileSync(path.join(base, "file.txt"), "x")
  chmodSync(path.join(base, "denied"), 0o000)
  const shut = dir("shut")
  mkdirSync(path.join(shut, "child"))
  chmodSync(shut, 0o000)
  try {
    const replies = await worker(r, "w2", [
      { id: 1, op: "folders", path: base },
      { id: 2, op: "folders", path: shut },
    ])
    expect(replies.get(1)).toMatchObject({ ok: true, result: [{ name: "readable" }] })
    expect(replies.get(2)!.ok).toBe(false)
    expect(replies.get(2)!.error.message).toMatch(/EACCES/)
  } finally {
    chmodSync(path.join(base, "denied"), 0o755)
    chmodSync(shut, 0o755)
  }
}, 30_000)

test("register carries root and roots, C:\\_repo by default", async () => {
  const writable = dir("root-w")
  const denied = dir("root-d")
  chmodSync(denied, 0o555)
  try {
    const r = router()
    const { root } = runner(r.url, { args: ["--roots", `${writable};${denied}`] })
    const registered = await r.register()
    expect(registered.root).toBe(root)
    expect(registered.roots).toEqual([writable])
    expect(registered.provider).toBe("test")
    expect(readdirSync(writable)).toEqual([])
  } finally {
    chmodSync(denied, 0o755)
  }

  // On Linux `C:\_repo` is a relative name; a folder of that name in the runner's cwd makes it writable.
  const cwd = dir("cwd")
  mkdirSync(path.join(cwd, "C:\\_repo"))
  const r = router()
  runner(r.url, { cwd })
  expect((await r.register()).roots).toEqual(["C:\\_repo"])
}, 30_000)

test("an exec runs in an existing folder outside the root; a missing workspace or cwd fails missing", async () => {
  const r = router()
  const { root } = runner(r.url)
  await r.register()
  const elsewhere = dir("elsewhere")
  mkdirSync(path.join(elsewhere, "sub"))
  r.send({ type: "exec", session: "x1", workspace: elsewhere, cwd: path.join(elsewhere, "sub"), env: {}, ...sh('printf "%s" "$PWD"') })
  expect(await r.reply("x1")).toMatchObject({ type: "exited", code: 0 })
  expect(r.text("x1")).toBe(path.join(elsewhere, "sub"))

  r.send({ type: "exec", session: "x2", workspace: elsewhere, cwd: path.join(elsewhere, "gone"), env: {}, ...sh("exit 0") })
  r.send({ type: "exec", session: "x3", workspace: path.join(root, "gone"), cwd: path.join(root, "gone"), env: {}, ...sh("exit 0") })
  for (const session of ["x2", "x3"]) expect(await r.reply(session)).toMatchObject({ type: "exec-failed", error: "missing" })
}, 30_000)

const UPPER = "#!/bin/sh\ntr a-z A-Z\n"
const LOWER = "#!/bin/sh\ntr A-Z a-z\n"

test("a program named with sha256 and url is fetched, checked and run; a mismatch fails and leaves no file", async () => {
  const r = router()
  const { root } = runner(r.url)
  await r.register()
  const ws = dir("ws")
  const served = serve(UPPER, 1000)
  for (const session of ["c1", "c2"]) {
    r.send({ type: "exec", session, workspace: ws, cwd: ws, env: {}, program: "claude", args: [], sha256: sha(UPPER), url: served.url })
    r.send({ type: "stdin", session, data: b64("ab"), end: true })
    expect(await r.reply(session)).toMatchObject({ type: "exited", code: 0 })
    expect(r.text(session)).toBe("AB")
  }
  expect(served.requests()).toBe(1)
  expect(existsSync(path.join(root, ".harness", sha(UPPER), "claude.exe"))).toBe(true)

  const wrong = serve(LOWER)
  r.send({ type: "exec", session: "c3", workspace: ws, cwd: ws, env: {}, program: "harness", args: [], sha256: sha(UPPER).replace(/^./, "0"), url: wrong.url })
  const failed = await r.reply("c3")
  expect(failed.type).toBe("exec-failed")
  expect(failed.error).toContain(sha(LOWER))
  const cache = path.join(root, ".harness", sha(UPPER).replace(/^./, "0"))
  expect((existsSync(cache) ? readdirSync(cache) : []).filter((name) => name.endsWith(".exe"))).toEqual([])

  const unnamed = serve(UPPER)
  r.send({ type: "exec", session: "c4", workspace: ws, cwd: ws, env: {}, ...sh("exit 0"), sha256: sha(UPPER), url: unnamed.url })
  expect(await r.reply("c4")).toMatchObject({ type: "exited", code: 0 })
  expect(unnamed.requests()).toBe(0)
}, 60_000)

test("a runner given a harness dir provisions into it and runs from there", async () => {
  const r = router()
  const root = dir("root")
  const harnessDir = path.join(root, "fixed-harness")
  runner(r.url, { root, args: ["--harness-dir", harnessDir] })
  await r.register()
  const ws = dir("ws")
  for (const [session, source] of [["h1", UPPER], ["h2", LOWER]] as const) {
    const served = serve(source)
    r.send({ type: "exec", session, workspace: ws, cwd: ws, env: {}, program: "claude", args: [], sha256: sha(source), url: served.url })
    r.send({ type: "stdin", session, data: b64("aB"), end: true })
    expect(await r.reply(session)).toMatchObject({ type: "exited", code: 0 })
    expect(sha(readFileSync(path.join(harnessDir, "claude.exe")))).toBe(sha(source))
    expect(readdirSync(harnessDir).filter((name) => name.endsWith(".exe"))).toEqual(["claude.exe"])
  }
  expect(r.text("h1")).toBe("AB")
  expect(r.text("h2")).toBe("ab")
  expect(existsSync(path.join(root, ".harness"))).toBe(false)
}, 60_000)

test("only the host-set ANTHROPIC_BASE_URL and ANTHROPIC_API_KEY reach the child", async () => {
  const r = router()
  runner(r.url, { env: { CLAUDE_CODE_OAUTH_TOKEN: "oauth", ANTHROPIC_AUTH_TOKEN: "auth", ANTHROPIC_BASE_URL: "http://runner", CLAUDECODE: "1" } })
  await r.register()
  const ws = dir("ws")
  r.send({ type: "exec", session: "v1", workspace: ws, cwd: ws, program: process.execPath, args: ["-e", "process.stdout.write(JSON.stringify(process.env))"],
    env: { ANTHROPIC_BASE_URL: "http://frame", ANTHROPIC_API_KEY: "k", CLAUDE_CODE_ENTRYPOINT: "sdk-ts", ANTHROPIC_MODEL: "m", LOCK_STATE: "x", SHELL: "bash" } })
  expect(await r.reply("v1")).toMatchObject({ type: "exited", code: 0 })
  const seen = JSON.parse(r.text("v1")) as Record<string, string>
  expect(Object.fromEntries(Object.entries(seen).filter(([key]) => /^(CLAUDE|ANTHROPIC)/i.test(key)))).toEqual({
    ANTHROPIC_BASE_URL: "http://frame",
    ANTHROPIC_API_KEY: "k",
  })
  expect(Object.keys(seen).filter((key) => /^(LOCK_STATE|SHELL)$/i.test(key))).toEqual([])
}, 30_000)

test("the workspace root holds an .auth workspace with .git", async () => {
  const r = router()
  const { root } = runner(r.url)
  await r.register()
  const auth = path.join(root, ".auth")
  expect(existsSync(path.join(auth, ".git"))).toBe(true)
  r.send({ type: "exec", session: "a1", workspace: auth, cwd: auth, env: {}, ...sh("exit 0") })
  expect(await r.reply("a1")).toMatchObject({ type: "exited", code: 0 })

  const kept = dir("root")
  mkdirSync(path.join(kept, ".auth", ".git"), { recursive: true })
  writeFileSync(path.join(kept, ".auth", "keep.txt"), "kept")
  const r2 = router()
  runner(r2.url, { root: kept })
  await r2.register()
  expect(readdirSync(path.join(kept, ".auth")).sort()).toEqual([".git", "keep.txt"])
  expect(readdirSync(path.join(kept, ".auth", ".git"))).toEqual([])
}, 30_000)

test("register carries build, the sha256 of the runner's executable", async () => {
  const r = router()
  const self = path.join(dir("self"), "runner.exe")
  writeFileSync(self, "a particular runner build")
  runner(r.url, { self })
  expect((await r.register()).build).toBe(sha("a particular runner build"))
}, 30_000)

test("on update the runner fetches the build, checks its sha256, puts it in place of its executable and exits 0", async () => {
  const r = router()
  const self = path.join(dir("self"), "runner.exe")
  writeFileSync(self, "old build")
  const { proc } = runner(r.url, { self })
  await r.register()
  const served = serve("new build")
  r.send({ type: "update", sha256: sha("new build"), url: served.url })
  expect(await Promise.race([proc.exited, Bun.sleep(15_000).then(() => "running")])).toBe(0)
  expect(readFileSync(self, "utf8")).toBe("new build")
}, 30_000)

test("an update whose bytes do not match leaves the executable in place and the runner connected", async () => {
  const r = router()
  const self = path.join(dir("self"), "runner.exe")
  writeFileSync(self, "old build")
  const { proc } = runner(r.url, { self })
  await r.register()
  const served = serve("tampered build")
  r.send({ type: "update", sha256: sha("new build"), url: served.url })
  await until(() => served.requests() > 0, "the update fetch")
  await Bun.sleep(1000)
  expect(proc.exitCode).toBeNull()
  expect(readFileSync(self, "utf8")).toBe("old build")
  expect(r.connections.length).toBe(1)
  r.send({ type: "mkdir", id: "u1", path: path.join(dir("mkdir"), "still") })
  const reply = await until(() => r.all().find((f) => f.type === "explored" && f.id === "u1"), "explored u1")
  expect(reply.error).toBeUndefined()
}, 30_000)

test("a runner started again on the replaced executable registers its new build", async () => {
  const r = router()
  const self = path.join(dir("self"), "runner.exe")
  writeFileSync(self, "old build")
  const first = runner(r.url, { self })
  await r.register()
  const served = serve("new build")
  r.send({ type: "update", sha256: sha("new build"), url: served.url })
  expect(await Promise.race([first.proc.exited, Bun.sleep(15_000).then(() => "running")])).toBe(0)

  const r2 = router()
  runner(r2.url, { self })
  expect((await r2.register()).build).toBe(sha("new build"))
  expect(readdirSync(path.dirname(self)).filter((name) => name.endsWith(".old"))).toEqual([])
}, 30_000)

test("a runner started with --no-update keeps its executable on update and stays connected", async () => {
  const r = router()
  const self = path.join(dir("self"), "runner.exe")
  writeFileSync(self, "old build")
  const { proc } = runner(r.url, { self, args: ["--no-update"] })
  await r.register()
  const served = serve("new build")
  r.send({ type: "update", sha256: sha("new build"), url: served.url })
  r.send({ type: "mkdir", id: "n1", path: path.join(dir("mkdir"), "after-update") })
  const reply = await until(() => r.all().find((f) => f.type === "explored" && f.id === "n1"), "explored n1")
  expect(reply.error).toBeUndefined()
  expect(served.requests()).toBe(0)
  expect(readFileSync(self, "utf8")).toBe("old build")
  expect(proc.exitCode).toBeNull()
  expect(r.connections.length).toBe(1)
}, 30_000)

test("a runner starts and registers beside a .old it cannot remove", async () => {
  const r = router()
  const self = path.join(dir("self"), "runner.exe")
  writeFileSync(self, "old build")
  const held = path.join(path.dirname(self), "runner.exe.1-1.old")
  mkdirSync(path.join(held, "held"), { recursive: true })
  runner(r.url, { self })
  await r.register()
  expect(existsSync(held)).toBe(true)
}, 30_000)

test("build-exe compiles runner.exe for bun-windows-x64", async () => {
  const outfile = path.join(dir("exe"), "runner.exe")
  const build = Bun.spawn([process.execPath, path.join(import.meta.dir, "..", "script", "build-exe.ts"), "--outfile", outfile], {
    stdout: "pipe",
    stderr: "inherit",
  })
  const printed = (await new Response(build.stdout).text()).trim()
  expect(await build.exited).toBe(0)
  expect(existsSync(outfile)).toBe(true)
  const bytes = readFileSync(outfile)
  expect(bytes.subarray(0, 2).toString()).toBe("MZ")
  expect(printed).toBe(sha(bytes))
}, 180_000)
