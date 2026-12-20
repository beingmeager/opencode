import path from "path"
import { afterEach, describe, expect, test } from "bun:test"
import { Effect, Layer, Stream } from "effect"
import { ChildProcess } from "effect/process"
import { HttpServerRequest, HttpServerResponse } from "effect/http"
import { createHash } from "node:crypto"
import { existsSync, mkdtempSync } from "node:fs"
import { tmpdir } from "node:os"
import { Environment } from "@opencode/core/environment/index"
import { FileAccess } from "@opencode/core/file-access"
import { Location } from "@opencode/core/location"
import { Identity } from "@opencode/core/machine/identity"
import { Permission } from "@opencode/core/permission"
import { AbsolutePath } from "@opencode/core/schema"
import { ShellSelect } from "@opencode/core/shell/select"
import { Workspace } from "@opencode/core/workspace"
import { LayerNode } from "@opencode/util/effect/layer-node"
import { it } from "../../core/test/lib/effect"
import { permissionLayer } from "../../core/test/lib/permission"
import { location } from "../../core/test/fixture/location"
import { Runner } from "../src/runner"
import type { Transform } from "../src/host/process"

const KEY = "router-key-1234"
const PROVIDER = "ws-ai-dev"
const ROOT = "C:\\services-ai\\dev-sessions"
const DIR = `${ROOT}\\bt-a`
const SHA = "274649af4e6d82cf22e323594a0740989e54639fae4e1c37da6c780d4fadfa85"
const workspaceID = Workspace.ID.make("wrk_runner_test")

type Frame = Record<string, any>
const b64 = (text: string) => Buffer.from(text).toString("base64")

/** A router client API: records exec and stdin frames, answers fs-worker over NDJSON and other programs with "ok". */
const fakeRouter = () => {
  const execs: Frame[] = []
  const stdin: Frame[] = []
  const requests: Frame[] = []
  const sockets = new Set<any>()
  const buffers = new Map<string, string>()
  const server = Bun.serve({
    port: 0,
    hostname: "127.0.0.1",
    fetch(req, srv) {
      if (req.headers.get("authorization") !== `Bearer ${KEY}`) return new Response("no", { status: 401 })
      return srv.upgrade(req) ? undefined : new Response("upgrade", { status: 426 })
    },
    websocket: {
      open: (ws) => void sockets.add(ws),
      close: (ws) => void sockets.delete(ws),
      message(ws, raw) {
        const frame = JSON.parse(String(raw)) as Frame
        const send = (out: Frame) => ws.send(JSON.stringify(out))
        if (frame.type === "exec") {
          execs.push(frame)
          send({ type: "exec-started", id: frame.id, pid: 4242 })
          if (frame.program === "fs-worker" || frame.program === "harness") return
          send({ type: "output", id: frame.id, stream: "stdout", data: b64("ok\r\n") })
          send({ type: "exited", id: frame.id, code: 0, signal: null })
          return
        }
        if (frame.type !== "stdin") return
        stdin.push(frame)
        const exec = execs.find((e) => e.id === frame.id)
        if (exec?.program !== "fs-worker") return
        let buffer = (buffers.get(frame.id) ?? "") + Buffer.from(frame.data, "base64").toString()
        let index = buffer.indexOf("\n")
        while (index >= 0) {
          const request = JSON.parse(buffer.slice(0, index)) as Frame
          buffer = buffer.slice(index + 1)
          requests.push(request)
          const info = { type: request.op === "list" || request.op === "mkdir" ? "directory" : "file", size: 9, mtimeMs: 0 }
          const result =
            request.op === "read"
              ? { info, data: b64("line one\n") }
              : request.op === "stat"
                ? info
                : request.op === "list"
                  ? [{ name: "a.txt", type: "file" }]
                  : null
          send({ type: "output", id: frame.id, stream: "stdout", data: b64(`${JSON.stringify({ id: request.id, ok: true, result })}\n`) })
          index = buffer.indexOf("\n")
        }
        buffers.set(frame.id, buffer)
        if (frame.end) send({ type: "exited", id: frame.id, code: 0, signal: null })
      },
    },
  })
  return {
    url: `ws://127.0.0.1:${server.port}`,
    execs,
    stdin,
    requests,
    output: (id: string, text: string) =>
      sockets.forEach((ws) => ws.send(JSON.stringify({ type: "output", id, stream: "stdout", data: b64(text) }))),
    stop: () => server.stop(true),
  }
}

let router: ReturnType<typeof fakeRouter> | undefined
afterEach(() => {
  router?.stop()
  router = undefined
  Location.runnerWorkspaces([])
})

const connectEnvironment = Effect.gen(function* () {
  router = fakeRouter()
  const client = yield* Runner.connect({ url: router.url, key: KEY })
  const driver = yield* Runner.driver(client)
    .connect({ workspaceID, binding: { provider: PROVIDER, root: ROOT }, saveBinding: () => Effect.void })
    .pipe(Effect.provideService(Identity.Service, {} as Identity.Interface))
  return Environment.workspace(workspaceID, driver)
})

const withLocation = (environment: Environment.Interface) =>
  Effect.provide(
    LayerNode.compile(FileAccess.node, {
      replacements: [
        Environment.node.replace(Layer.succeed(Environment.Service, environment)),
        Permission.node.replace(permissionLayer()),
        Location.node.replace(
          Layer.succeed(
            Location.Service,
            Location.Service.of(location({ directory: AbsolutePath.make(DIR), workspaceID }, { projectDirectory: AbsolutePath.make(DIR) })),
          ),
        ),
      ],
    }),
  )

describe("runner workspace driver", () => {
  it.live("a runner workspace file route resolves a Windows path through the driver", () =>
    Effect.gen(function* () {
      const environment = yield* connectEnvironment
      expect(environment.path).toBe(path.win32)
      const target = yield* Effect.gen(function* () {
        return yield* (yield* FileAccess.Service).resolve({ path: "a.txt" })
      }).pipe(withLocation(environment))
      expect(target.absolute).toBe(AbsolutePath.make(`${DIR}\\a.txt`))
      const read = yield* environment.files.read(target.absolute)
      expect(Buffer.from(read.bytes).toString()).toBe("line one\n")
      expect(router!.execs[0]).toMatchObject({ type: "exec", provider: PROVIDER, workspace: DIR, program: "fs-worker" })
      expect(router!.requests[0]).toMatchObject({ op: "read", path: `${DIR}\\a.txt` })
    }),
  )

  it.live("no fs-worker or exec the runner driver sends locks at a runner root", () =>
    Effect.gen(function* () {
      router = fakeRouter()
      const client = yield* Runner.connect({ url: router.url, key: KEY })
      const driver = yield* Runner.driver(client, (provider, root) => (provider === PROVIDER && root === ROOT ? [REPO] : []))
        .connect({ workspaceID, binding: { provider: PROVIDER, root: ROOT }, saveBinding: () => Effect.void })
        .pipe(Effect.provideService(Identity.Service, {} as Identity.Interface))
      const environment = Environment.workspace(workspaceID, driver)
      yield* environment.files.stat(`${REPO}\\proj\\a.txt`)
      yield* environment.files.list(ROOT)
      yield* environment.files.list(REPO)
      yield* Effect.scoped(
        Effect.gen(function* () {
          const handle = yield* environment.spawner.spawn(ChildProcess.make("powershell", ["-NoProfile", "-Command", "echo ok"]))
          yield* handle.exitCode
          yield* (yield* environment.spawner.spawn(ChildProcess.make("powershell", ["-NoProfile", "-Command", "echo ok"], { cwd: REPO }))).exitCode
        }),
      )
      const locks = router!.execs.map((e) => e.workspace)
      expect(locks).toContain(`${REPO}\\proj`)
      expect(locks).toContain(`${ROOT}\\.auth`)
      expect(locks.filter((lock) => lock === ROOT || lock === REPO)).toEqual([])
    }),
  )

  it.live("no exec the runner driver sends is sh -c or bash -c", () =>
    Effect.gen(function* () {
      const environment = yield* connectEnvironment
      expect(environment.shell).toBe("powershell")
      const files = environment.files
      yield* files.stat(`${DIR}\\a.txt`)
      yield* files.list(DIR)
      yield* files.write(`${DIR}\\b.txt`, new TextEncoder().encode("b"))
      yield* files.append(`${DIR}\\b.txt`, new TextEncoder().encode("c"))
      yield* files.mkdir(`${DIR}\\sub`)
      yield* files.move(`${DIR}\\b.txt`, `${DIR}\\sub\\b.txt`)
      yield* files.remove(`${DIR}\\sub`)
      const shell = environment.shell!
      const output = yield* Effect.scoped(
        Effect.gen(function* () {
          const handle = yield* environment.spawner.spawn(
            ChildProcess.make(shell, ShellSelect.args(shell, "echo ok"), { cwd: DIR }),
          )
          const text = yield* handle.stdout.pipe(Stream.decodeText(), Stream.mkString)
          yield* handle.exitCode
          return text
        }),
      )
      expect(output.trim()).toBe("ok")
      expect(router!.execs.some((e) => e.program === "powershell" && e.workspace === DIR && e.cwd === DIR)).toBe(true)
      for (const e of router!.execs) {
        const program = path.win32.basename(String(e.program)).toLowerCase().replace(/\.exe$/, "")
        expect(["sh", "bash"].includes(program) && (e.args ?? []).includes("-c")).toBe(false)
      }
    }),
  )
})

describe("runner harness spawn", () => {
  it.live("a runner workspace drain sends exec harness with the image sha256", () =>
    Effect.gen(function* () {
      router = fakeRouter()
      const client = yield* Runner.connect({ url: router.url, key: KEY })
      const spawn = Runner.spawn(client, { provider: PROVIDER, root: ROOT, url: "http://127.0.0.1:11443", sha256: SHA })
      const channel = yield* spawn.spawn({ env: { OPENCODE_HARNESS_CONFIG: "{}" }, directory: DIR })
      yield* Effect.promise(() => Bun.sleep(100))
      const exec = router.execs.find((e) => e.program === "harness")
      expect(exec).toMatchObject({
        provider: PROVIDER,
        workspace: DIR,
        cwd: DIR,
        sha256: SHA,
        url: `http://127.0.0.1:11443/harness/${SHA}.exe`,
      })
      expect(exec!.env.OPENCODE_HARNESS_CONFIG).toBe("{}")
      router.output(exec!.id, '{"type":"call","id":0,"service":"Mcp","method":"tools","args":[]}\n')
      const first = yield* channel.incoming.pipe(Stream.take(1), Stream.runCollect)
      expect([...first][0]).toMatchObject({ type: "call", service: "Mcp", method: "tools" })
      yield* channel.send({ type: "shutdown" })
      yield* Effect.promise(() => Bun.sleep(100))
      const sent = router.stdin.filter((f) => f.id === exec!.id).map((f) => Buffer.from(f.data, "base64").toString())
      expect(sent.join("")).toBe('{"type":"shutdown"}\n')
    }).pipe(Effect.scoped),
  )
})

describe("runner host configuration", () => {
  it.live("a host without OPENCODE_HOST_WORKSPACES gives every session no workspaceID", () =>
    Effect.gen(function* () {
      expect(Runner.overrides({})).toEqual([])
      expect(
        Runner.overrides({
          OPENCODE_HOST_RUNNER: "ws://router:11440",
          OPENCODE_HOST_RUNNER_KEY_FILE: "/run/switchboard/key",
          OPENCODE_HOST_WORKSPACES: JSON.stringify([{ prefix: `${ROOT}\\`, provider: PROVIDER, root: ROOT }]),
        }).length,
      ).toBeGreaterThan(0)
    }),
  )
})

test("the runner harness config layers the host's documents in load order", () => {
  const merged = Runner.harnessConfig([
    { providers: { anthropic: { settings: { baseURL: "http://127.0.0.1:8787/v1", apiKey: "test" } } }, permissions: [{ action: "a", resource: "*", effect: "allow" }] },
    { providers: {}, permissions: [{ action: "b", resource: "*", effect: "deny" }], mcp: {} },
  ])
  expect(JSON.parse(merged)).toEqual({
    providers: { anthropic: { settings: { baseURL: "http://127.0.0.1:8787/v1", apiKey: "test" } } },
    permissions: [
      { action: "a", resource: "*", effect: "allow" },
      { action: "b", resource: "*", effect: "deny" },
    ],
    mcp: {},
  })
})

const REPO = "C:\\_repo"
const PASSWORD = "pw"
const idOf = (provider: string, root: string) =>
  `wrk_runner_${createHash("sha256").update(`${provider}\0${root}`).digest("hex").slice(0, 24)}`

/** A router that also answers `runners`, `mkdir` and the fs-worker `folders` op; `folders` lists `tree[path]` or fails EPERM. */
const machineRouter = (tree: Record<string, string[]>) => {
  const execs: Frame[] = []
  const requests: Frame[] = []
  const mkdirs: Frame[] = []
  const updates: Frame[] = []
  const sockets = new Set<any>()
  let runners: Frame[] = []
  const server = Bun.serve({
    port: 0,
    hostname: "127.0.0.1",
    fetch(req, srv) {
      if (req.headers.get("authorization") !== `Bearer ${KEY}`) return new Response("no", { status: 401 })
      return srv.upgrade(req) ? undefined : new Response("upgrade", { status: 426 })
    },
    websocket: {
      open: (ws) => void sockets.add(ws),
      close: (ws) => void sockets.delete(ws),
      message(ws, raw) {
        const frame = JSON.parse(String(raw)) as Frame
        const send = (out: Frame) => ws.send(JSON.stringify(out))
        if (frame.type === "runners") return send({ type: "runners", runners })
        if (frame.type === "update") return void updates.push(frame)
        if (frame.type === "mkdir") {
          mkdirs.push(frame)
          return send({ type: "explored", id: frame.id, result: {} })
        }
        if (frame.type === "exec") {
          execs.push(frame)
          send({ type: "exec-started", id: frame.id, pid: 4242 })
          if (frame.program === "fs-worker") return
          send({ type: "exited", id: frame.id, code: 0, signal: null })
          return
        }
        if (frame.type !== "stdin" || !frame.data) return
        for (const line of Buffer.from(frame.data, "base64").toString().split("\n").filter(Boolean)) {
          const request = JSON.parse(line) as Frame
          requests.push(request)
          const children = tree[request.path]
          const reply = children
            ? { id: request.id, ok: true, result: children.map((name) => ({ name })) }
            : { id: request.id, ok: false, error: { kind: "failed", message: `EPERM: ${request.path}` } }
          send({ type: "output", id: frame.id, stream: "stdout", data: b64(`${JSON.stringify(reply)}\n`) })
        }
      },
    },
  })
  return {
    url: `ws://127.0.0.1:${server.port}`,
    execs,
    requests,
    mkdirs,
    updates,
    push: (next: Frame[]) => {
      runners = next
      sockets.forEach((ws) => ws.send(JSON.stringify({ type: "runners", runners })))
    },
    stop: () => server.stop(true),
  }
}

const call = (transform: Transform, method: string, url: string, body?: unknown, auth = true) =>
  transform(Effect.succeed(HttpServerResponse.text("app", { status: 404 }))).pipe(
    Effect.provideService(
      HttpServerRequest.HttpServerRequest,
      HttpServerRequest.fromWeb(
        new Request(`http://127.0.0.1:11443${url}`, {
          method,
          headers: {
            "content-type": "application/json",
            ...(auth ? { authorization: `Basic ${Buffer.from(`opencode:${PASSWORD}`).toString("base64")}` } : {}),
          },
          ...(body === undefined ? {} : { body: JSON.stringify(body) }),
        }),
      ),
    ),
    Effect.map((response) => HttpServerResponse.toWeb(response)),
    Effect.flatMap((response) =>
      Effect.promise(async () => ({ status: response.status, body: response.status < 300 ? await response.json() : undefined })),
    ),
    Effect.scoped,
  )

describe("runner machines", () => {
  let machines: ReturnType<typeof machineRouter> | undefined
  afterEach(() => {
    machines?.stop()
    machines = undefined
  })

  const open = (tree: Record<string, string[]> = {}) =>
    Effect.gen(function* () {
      machines = machineRouter(tree)
      machines.push([
        { provider: "ws-a", root: REPO, roots: [REPO] },
        { provider: "ws-b", root: REPO, roots: [REPO] },
      ])
      const client = yield* Runner.connect({ url: machines.url, key: KEY })
      yield* Effect.promise(() => Bun.sleep(100))
      return { client }
    })
  const served = (tree: Record<string, string[]> = {}) =>
    Effect.gen(function* () {
      const { client } = yield* open(tree)
      const { Runners } = yield* Effect.promise(() => import("../src/host/runners"))
      return { client, routes: Runners.transform({ client, password: PASSWORD }) as Transform }
    })

  it.live("GET /api/runner lists each connected runner and drops one that disconnects", () =>
    Effect.gen(function* () {
      const { routes } = yield* served()
      expect((yield* call(routes, "GET", "/api/runner", undefined, false)).status).toBe(401)
      const listed = yield* call(routes, "GET", "/api/runner")
      expect(listed.status).toBe(200)
      expect(listed.body).toEqual([
        { name: "ws-a", workspaceID: idOf("ws-a", REPO), roots: [REPO] },
        { name: "ws-b", workspaceID: idOf("ws-b", REPO), roots: [REPO] },
      ])
      machines!.push([{ provider: "ws-a", root: REPO, roots: [REPO] }])
      yield* Effect.promise(() => Bun.sleep(100))
      expect((yield* call(routes, "GET", "/api/runner")).body).toEqual([
        { name: "ws-a", workspaceID: idOf("ws-a", REPO), roots: [REPO] },
      ])
    }).pipe(Effect.scoped),
  )

  it.live("GET /api/runner/folders lists the readable children through a worker locked at the runner's .auth folder", () =>
    Effect.gen(function* () {
      const { routes } = yield* served({ "C:\\Users": ["agent-user"] })
      machines!.push([{ provider: "ws-a", root: ROOT, roots: [REPO] }])
      yield* Effect.promise(() => Bun.sleep(100))
      const folders = yield* call(
        routes,
        "GET",
        `/api/runner/folders?workspaceID=${idOf("ws-a", ROOT)}&path=${encodeURIComponent("C:\\Users")}`,
      )
      expect(folders.status).toBe(200)
      expect(folders.body).toEqual([{ name: "agent-user" }])
      expect(machines!.execs.find((e) => e.program === "fs-worker")).toMatchObject({
        provider: "ws-a",
        workspace: `${ROOT}\\.auth`,
        cwd: `${ROOT}\\.auth`,
      })
      expect(machines!.requests[0]).toMatchObject({ op: "folders", path: "C:\\Users" })
    }).pipe(Effect.scoped),
  )

  it.live("GET /api/runner/folders at an unlistable drive root answers the runner's roots", () =>
    Effect.gen(function* () {
      const { routes } = yield* served()
      const folders = yield* call(
        routes,
        "GET",
        `/api/runner/folders?workspaceID=${idOf("ws-b", REPO)}&path=${encodeURIComponent("C:\\")}`,
      )
      expect(folders.status).toBe(200)
      expect(folders.body).toEqual([{ name: REPO }])
    }).pipe(Effect.scoped),
  )

  it.live("POST /api/runner/folder makes the folder on the runner through the router, or on the host without a workspace", () =>
    Effect.gen(function* () {
      const { routes } = yield* served()
      const made = yield* call(routes, "POST", "/api/runner/folder", { workspaceID: idOf("ws-b", REPO), path: `${REPO}\\rm-new` })
      expect(made.status).toBeLessThan(300)
      expect(machines!.mkdirs).toEqual([expect.objectContaining({ type: "mkdir", provider: "ws-b", path: `${REPO}\\rm-new` })])
      const host = path.join(mkdtempSync(path.join(tmpdir(), "rm-host-")), "new")
      expect((yield* call(routes, "POST", "/api/runner/folder", { path: host })).status).toBeLessThan(300)
      expect(existsSync(host)).toBe(true)
    }).pipe(Effect.scoped),
  )

  it.live("two runners holding one path exec in that project folder each on its own runner", () =>
    Effect.gen(function* () {
      const { client } = yield* open()
      const project = `${REPO}\\group\\proj`
      for (const provider of ["ws-a", "ws-b"]) {
        const environment = yield* Runner.driver(client)
          .connect({ workspaceID: Workspace.ID.make(idOf(provider, REPO)), binding: { provider, root: REPO }, saveBinding: () => Effect.void })
          .pipe(Effect.provideService(Identity.Service, {} as Identity.Interface))
        yield* Effect.scoped(
          Effect.gen(function* () {
            const handle = yield* environment.spawner.spawn(ChildProcess.make("powershell", ["-Command", "Get-Location"], { cwd: project }))
            yield* handle.exitCode
          }),
        )
      }
      const shells = machines!.execs.filter((e) => e.program === "powershell")
      expect(shells.map((e) => [e.provider, e.workspace, e.cwd])).toEqual([
        ["ws-a", project, project],
        ["ws-b", project, project],
      ])
    }).pipe(Effect.scoped),
  )

  test("a host with a runner link attaches runner workspaces; one without stays bare", () => {
    expect(Runner.overrides({})).toEqual([])
    expect(
      Runner.overrides({ OPENCODE_HOST_RUNNER: "ws://router:11440", OPENCODE_HOST_RUNNER_KEY_FILE: "/run/switchboard/key" }).length,
    ).toBeGreaterThan(0)
  })
})

describe("runner updates", () => {
  const SERVED = createHash("sha256").update("runner image bytes").digest("hex")
  const HOST = "http://192.168.8.50:11443"
  const update = (provider: string) => ({ type: "update", provider, sha256: SERVED, url: `${HOST}/harness/${SERVED}.exe` })
  const on = (provider: string, build?: string) => ({ provider, root: REPO, roots: [REPO], ...(build ? { build } : {}) })
  let machines: ReturnType<typeof machineRouter> | undefined
  afterEach(() => {
    machines?.stop()
    machines = undefined
  })
  const settle = Effect.promise(() => Bun.sleep(150))

  it.live("the host sends update to each connected runner whose build differs, at start and when a runner connects", () =>
    Effect.gen(function* () {
      machines = machineRouter({})
      const first = [on("ws-a", SERVED), on("ws-b", "0".repeat(64)), on("ws-c")]
      machines.push(first)
      const client = yield* Runner.connect({ url: machines.url, key: KEY })
      yield* settle
      const stop = Runner.keepCurrent(client, HOST)
      yield* settle
      expect(machines.updates.toSorted((a, b) => a.provider.localeCompare(b.provider))).toEqual([update("ws-b"), update("ws-c")])
      machines.push([...first, on("ws-d", "1".repeat(64))])
      yield* settle
      expect(machines.updates.toSorted((a, b) => a.provider.localeCompare(b.provider))).toEqual([
        update("ws-b"),
        update("ws-c"),
        update("ws-d"),
      ])
      stop()
    }).pipe(Effect.scoped),
  )

  it.live("a runner that reconnects on an old build is sent update again", () =>
    Effect.gen(function* () {
      machines = machineRouter({})
      const client = yield* Runner.connect({ url: machines.url, key: KEY })
      const stop = Runner.keepCurrent(client, HOST)
      machines.push([on("ws-b", "0".repeat(64))])
      yield* settle
      expect(machines.updates).toEqual([update("ws-b")])
      machines.push([on("ws-b", "0".repeat(64)), on("ws-a", SERVED)])
      yield* settle
      expect(machines.updates).toEqual([update("ws-b")])
      machines.push([on("ws-a", SERVED)])
      yield* settle
      machines.push([on("ws-a", SERVED), on("ws-b", "0".repeat(64))])
      yield* settle
      expect(machines.updates).toEqual([update("ws-b"), update("ws-b")])
      machines.push([on("ws-a", SERVED), on("ws-b", SERVED)])
      yield* settle
      expect(machines.updates).toEqual([update("ws-b"), update("ws-b")])
      stop()
    }).pipe(Effect.scoped),
  )
})
