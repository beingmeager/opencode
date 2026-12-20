// Exec: runs the programs the router's exec frames name, through the lock, and relays their stdio over the runner link.
import { execFile, spawn, type ChildProcess } from "node:child_process"
import { createHash } from "node:crypto"
import { chmodSync, existsSync, mkdirSync, readdirSync, readFileSync, renameSync, rmSync, writeFileSync } from "node:fs"
import { tmpdir } from "node:os"
import path from "node:path"
// @ts-ignore bun types declare no *.ps1 module
import killTreeScript from "./kill-tree.ps1" with { type: "file" }

type Frame = Record<string, any>

let killTreeFile: string | undefined

/** Stops pid and its descendants; resolves once none survive, rejects naming the survivors. */
const killTree = async (pid: number, ms = 30_000) => {
  if (process.platform !== "win32") {
    try {
      process.kill(-pid, "SIGKILL")
    } catch {
      try {
        process.kill(pid, "SIGKILL")
      } catch {}
    }
    return
  }
  if (!killTreeFile) {
    killTreeFile = path.join(tmpdir(), `kill-tree-${process.pid}.ps1`)
    writeFileSync(killTreeFile, await Bun.file(killTreeScript).text())
  }
  await new Promise<void>((resolve, reject) => {
    execFile(
      "powershell.exe",
      ["-NoProfile", "-NonInteractive", "-ExecutionPolicy", "Bypass", "-File", killTreeFile!, String(pid)],
      { windowsHide: true, timeout: ms },
      (err, _out, stderr) => {
        if (err?.killed) reject(new Error(`kill-tree ${pid}: timed out after ${ms} ms`))
        else if (err) reject(new Error(`kill-tree ${pid}: ${String(stderr).trim() || err.message}`))
        else resolve()
      },
    )
  })
}

/** `{ handle, live }`: answers `exec`, `stdin`, `kill` and `forget` frames; `live` lists the exec keys not yet forgotten. */
export function createExec(input: {
  link: { send: (frame: Frame) => void }
  lockExe: string
  cacheDir: string
  harnessDir?: string
  selfArgv: string[]
  env?: Record<string, string | undefined>
  log?: (line: string) => void
}) {
  const { link, lockExe, cacheDir, harnessDir, selfArgv, env = process.env, log = () => {} } = input
  const execs = new Map<string, { child: ChildProcess | null; pending: Frame[] }>()
  const fold = (p: string) => (process.platform === "win32" ? p.toLowerCase() : p)

  async function applyInput(session: string, child: ChildProcess, frame: Frame) {
    if (frame.type === "stdin") {
      child.stdin!.write(Buffer.from(frame.data, "base64"))
      if (frame.end) child.stdin!.end()
    } else if (child.pid) {
      try {
        await killTree(child.pid)
      } catch (error: any) {
        log(`${session} kill: ${error.message}`)
      }
    }
  }

  async function start(frame: Frame) {
    const { session } = frame
    const workspace = path.resolve(frame.workspace)
    const cwd = path.resolve(frame.cwd)
    if (!existsSync(workspace) || !existsSync(cwd)) return link.send({ type: "exec-failed", session, error: "missing" })

    let program: string = frame.program
    let args: string[] = frame.args ?? []
    if (program === "harness" || program === "claude") {
      const name = program
      const want = String(frame.sha256).toLowerCase()
      const dir = harnessDir ?? path.join(cacheDir, frame.sha256)
      program = path.join(dir, `${name}.exe`)
      const stamp = `${program}.sha256`
      if (!existsSync(program) || (harnessDir && (existsSync(stamp) ? readFileSync(stamp, "utf8") : "") !== want)) {
        mkdirSync(dir, { recursive: true })
        const temp = path.join(dir, `${name}-${process.pid}-${Date.now()}.tmp`)
        try {
          const response = await fetch(frame.url)
          if (!response.ok) throw new Error(`${name} fetch ${response.status}`)
          const bytes = Buffer.from(await response.arrayBuffer())
          const actual = createHash("sha256").update(bytes).digest("hex")
          if (actual !== want) throw new Error(`${name} sha256 ${actual} does not match ${frame.sha256}`)
          writeFileSync(temp, bytes)
          // A running exe cannot be overwritten on Windows, but it can be renamed aside.
          if (existsSync(program)) renameSync(program, `${program}.${process.pid}-${Date.now()}.old`)
          renameSync(temp, program)
          if (process.platform !== "win32") chmodSync(program, 0o755)
          if (harnessDir) writeFileSync(stamp, want)
          for (const old of readdirSync(dir).filter((f) => f.startsWith(`${name}.exe.`) && f.endsWith(".old"))) {
            rmSync(path.join(dir, old), { force: true, maxRetries: 0 })
          }
        } catch (error: any) {
          rmSync(temp, { force: true })
          return link.send({ type: "exec-failed", session, error: error.message })
        }
      }
    } else if (program === "fs-worker") {
      args = [...selfArgv.slice(1), "fs-worker", ...args]
      program = selfArgv[0]!
    }

    const childEnv = Object.fromEntries(
      Object.entries({ ...env, ...frame.env }).filter(
        ([key]) => !/^(LOCK_STATE|SHELL)$/i.test(key) && !/^(CLAUDE|ANTHROPIC)/i.test(key),
      ),
    ) as Record<string, string>
    for (const key of ["ANTHROPIC_BASE_URL", "ANTHROPIC_API_KEY"]) if (frame.env?.[key] !== undefined) childEnv[key] = frame.env[key]
    // Own process group off Windows, so a kill reaches the whole tree.
    const options = { env: childEnv, windowsHide: true, stdio: "pipe" as const, detached: process.platform !== "win32" }
    const child = existsSync(lockExe)
      ? spawn(lockExe, [...(fold(cwd) === fold(workspace) ? [] : [...selfArgv, "exec-in", cwd]), program, ...args], { ...options, cwd: workspace })
      : spawn(program, args, { ...options, cwd })

    const entry = execs.get(session)
    if (entry) entry.child = child
    let terminal = false
    child.once("error", (error) => {
      if (terminal) return
      terminal = true
      link.send({ type: "exec-failed", session, error: error.message })
    })
    child.once("spawn", () => link.send({ type: "exec-started", session, pid: child.pid }))
    child.stdin!.on("error", (error: any) => log(`${session} stdin ${error.code ?? error.message}`))
    for (const stream of ["stdout", "stderr"] as const) {
      child[stream]!.on("data", (chunk: Buffer) => link.send({ type: "output", session, stream, data: chunk.toString("base64") }))
    }
    child.once("close", (code, signal) => {
      if (terminal) return
      terminal = true
      link.send({ type: "exited", session, code, signal })
    })
    for (const queued of entry?.pending.splice(0) ?? []) await applyInput(session, child, queued)
  }

  async function handle(frame: Frame) {
    const { session } = frame
    if (frame.type === "exec") {
      const entry = { child: null as ChildProcess | null, pending: [] as Frame[] }
      execs.set(session, entry)
      try {
        await start(frame)
      } catch (error: any) {
        log(`${session} exec failed: ${error.message}`)
        link.send({ type: "exec-failed", session, error: error.message })
      }
      if (!entry.child) entry.pending = []
      return
    }
    const entry = execs.get(session)
    if (entry && (frame.type === "stdin" || frame.type === "kill")) {
      if (entry.child) await applyInput(session, entry.child, frame)
      else entry.pending.push(frame)
    }
    if (frame.type === "forget") execs.delete(session)
  }

  return { handle, live: () => [...execs.keys()] }
}
