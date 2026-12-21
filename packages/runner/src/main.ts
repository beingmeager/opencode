// Runner: serves the router's runner link with exec and folder frames, and replaces its own executable when the host sends an update.
import { execFileSync, spawn } from "node:child_process"
import { createHash, randomBytes } from "node:crypto"
import { chmodSync, existsSync, mkdirSync, readdirSync, readFileSync, renameSync, rmSync, statSync, writeFileSync } from "node:fs"
import path from "node:path"
import { parseArgs } from "node:util"
import { createExec } from "./exec"

type Frame = Record<string, any>

const mode = process.argv[2]

if (mode === "fs-worker") {
  await import("./fs-worker")
} else if (mode === "exec-in") {
  const [cwd, program, ...args] = process.argv.slice(3)
  const child = spawn(program!, args, { cwd, stdio: "inherit", windowsHide: true })
  child.once("error", (e) => {
    process.stderr.write(`exec-in: ${e.message}\n`)
    process.exit(127)
  })
  child.once("exit", (code, signal) => process.exit(code ?? (signal ? 1 : 0)))
} else {
  const { values: parsed } = parseArgs({
    args: process.argv.slice(2),
    options: {
      ...Object.fromEntries(
        ["link", "provider", "workspace-root", "harness-dir", "lock", "lock-state", "roots", "self"].map((key) => [key, { type: "string" }]),
      ),
      "no-update": { type: "boolean" },
    } as Record<string, { type: "string" | "boolean" }>,
  })
  const values = parsed as Record<string, string | undefined> & { "no-update"?: boolean }
  const log = (line: string) => console.error(`${new Date().toISOString()} ${line}`)
  const linkUrl = values.link
  const provider = values.provider
  const workspaceRoot = values["workspace-root"]
  if (!linkUrl || !provider || !workspaceRoot) throw new Error("--link, --provider and --workspace-root are required")
  const self = values.self ?? process.execPath
  const lockExe = values.lock ?? "C:\\Program Files\\os-agent-permission-control\\lock.exe"
  const compiled = /^(\/\$bunfs\/|[A-Za-z]:[\\/]~BUN[\\/])/.test(import.meta.path)

  const roots = (values.roots ?? "C:\\_repo").split(";").filter(Boolean).filter((r) => {
    const probeDir = path.join(r, `.roots-probe-${randomBytes(4).toString("hex")}`)
    try {
      mkdirSync(probeDir)
      rmSync(probeDir, { recursive: true, force: true })
      return true
    } catch {
      return false
    }
  })
  const authDir = path.join(workspaceRoot, ".auth")
  if (!existsSync(path.join(authDir, ".git"))) {
    mkdirSync(authDir, { recursive: true })
    execFileSync("git", ["init", "-q"], { cwd: authDir })
  }
  const selfName = path.basename(self)
  for (const old of readdirSync(path.dirname(self)).filter((f) => f.startsWith(`${selfName}.`) && f.endsWith(".old"))) {
    try {
      rmSync(path.join(path.dirname(self), old), { force: true, maxRetries: 0 })
    } catch (error: any) {
      log(`left ${old}: ${error.message}`)
    }
  }
  const build = createHash("sha256").update(readFileSync(self)).digest("hex")

  // The wire delivery rule: frames with `session` other than `ack` and `forget` are numbered per session and held until acked.
  const held = new Map<string, Map<number, Frame>>()
  const sent = new Map<string, number>()
  const handled = new Map<string, number>()
  let socket: WebSocket
  let timer: ReturnType<typeof setTimeout> | undefined
  let closed = false
  const write = (frame: Frame) => {
    if (socket?.readyState === WebSocket.OPEN) socket.send(JSON.stringify(frame))
  }
  const link = {
    send: (frame: Frame) => {
      if (frame.session === undefined || frame.type === "ack") return write(frame)
      const n = (sent.get(frame.session) ?? 0) + 1
      sent.set(frame.session, n)
      const numbered = { ...frame, n }
      if (!held.has(frame.session)) held.set(frame.session, new Map())
      held.get(frame.session)!.set(n, numbered)
      write(numbered)
    },
  }

  const exec = createExec({
    link,
    lockExe,
    cacheDir: path.join(workspaceRoot, ".harness"),
    harnessDir: values["harness-dir"],
    selfArgv: [process.execPath, ...(compiled ? [] : [import.meta.path])],
    log,
  })

  const onFrame = async (frame: Frame) => {
    if (["exec", "stdin", "kill", "forget"].includes(frame.type)) return exec.handle(frame)
    if (frame.type === "mkdir") {
      try {
        mkdirSync(frame.path, { recursive: true })
        link.send({ type: "explored", id: frame.id, result: {} })
      } catch (error: any) {
        link.send({ type: "explored", id: frame.id, error: error.message })
      }
    }
    if (frame.type === "update") {
      if (values["no-update"]) return log("update ignored: --no-update")
      try {
        const response = await fetch(frame.url)
        if (!response.ok) throw new Error(`update fetch ${response.status}`)
        const bytes = Buffer.from(await response.arrayBuffer())
        const actual = createHash("sha256").update(bytes).digest("hex")
        if (actual !== String(frame.sha256).toLowerCase()) return log(`update sha256 ${actual} does not match ${frame.sha256}`)
        const next = `${self}.new`
        writeFileSync(next, bytes)
        if (process.platform !== "win32") chmodSync(next, statSync(self).mode & 0o777)
        // A running exe cannot be overwritten on Windows, but it can be renamed aside.
        renameSync(self, `${self}.${process.pid}-${Date.now()}.old`)
        renameSync(next, self)
        closed = true
        clearTimeout(timer)
        socket.close()
        process.exit(0)
      } catch (error: any) {
        log(`update failed: ${error.message}`)
      }
    }
  }

  const connect = () => {
    socket = new WebSocket(linkUrl)
    socket.addEventListener("open", () => {
      log(`link open ${linkUrl}`)
      write({ type: "register", provider, root: workspaceRoot, roots, build, sessions: [], adapters: {}, execs: exec.live() })
      for (const frames of held.values()) for (const frame of frames.values()) write(frame)
    })
    socket.addEventListener("message", (event) => {
      let frame: Frame
      try {
        frame = JSON.parse(String(event.data))
      } catch {
        return
      }
      if (frame === null || typeof frame !== "object") return
      if (frame.type === "ack") {
        const frames = held.get(frame.session)
        for (const n of frames?.keys() ?? []) if (n <= frame.n) frames!.delete(n)
        return
      }
      if (frame.n !== undefined) {
        write({ type: "ack", session: frame.session, n: frame.n })
        if (frame.n <= (handled.get(frame.session) ?? 0)) return
        handled.set(frame.session, frame.n)
      }
      onFrame(frame).catch((error) => log(`${frame.type} failed: ${error.message}`))
    })
    socket.addEventListener("close", () => {
      if (closed) return
      log(`link closed, redialling ${linkUrl} in 1000 ms`)
      timer = setTimeout(connect, 1000)
    })
  }
  connect()
}
