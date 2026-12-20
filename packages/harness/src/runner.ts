export * as Runner from "./runner"

import { Failed, NotFound, WrongKind, type FilesImpl } from "@opencode/core/environment/files"
import { Workspace } from "@opencode/core/workspace"
import { WorkspaceDriver } from "@opencode/core/workspace/driver"
import type { LayerNode } from "@opencode/util/effect/layer-node"
import type { SpawnedProcess } from "@anthropic-ai/claude-agent-sdk"
import { Cause, Context, Deferred, Effect, Exit, Layer, PlatformError, Queue, Redacted, Scope, Sink, Stream } from "effect"
import { ChildProcessSpawner } from "effect/process"
import { createHash } from "node:crypto"
import { EventEmitter } from "node:events"
import { readFileSync } from "node:fs"
import path from "node:path"
import { Readable, Writable } from "node:stream"
import { HarnessApi } from "./api"
import { HarnessExe } from "./host/harness-exe"

type Frame = Record<string, any>

export interface Output {
  readonly stream: "stdout" | "stderr"
  readonly bytes: Uint8Array
}

export interface Handle {
  readonly started: Effect.Effect<number, string>
  readonly exited: Effect.Effect<{ readonly code: number | null; readonly signal: string | null }>
  readonly running: Effect.Effect<boolean>
  readonly output: Stream.Stream<Output>
  readonly stdin: (data: Uint8Array, end?: boolean) => Effect.Effect<void>
  readonly kill: Effect.Effect<void>
}

export interface Client {
  readonly exec: (frame: {
    readonly provider: string
    readonly workspace: string
    readonly program: string
    readonly args: readonly string[]
    readonly cwd: string
    readonly env: Record<string, string>
    readonly sha256?: string
    readonly url?: string
  }) => Effect.Effect<Handle, never, Scope.Scope>
}

export interface RunnerInfo {
  readonly provider: string
  readonly root: string
  readonly roots: readonly string[]
  readonly build?: string
}

export interface Link extends Client {
  readonly runners: () => readonly RunnerInfo[]
  readonly subscribe: (listener: () => void) => () => void
  readonly mkdir: (provider: string, path: string) => Effect.Effect<void, string>
  readonly update: (provider: string, sha256: string, url: string) => void
}

/** Connects to the router client API; reconnects after a close, failing the execs the close orphaned. */
export const connect = (input: { readonly url: string; readonly key: string }) =>
  Effect.acquireRelease(
    Effect.sync((): Link & { readonly close: () => void } => {
      const handlers = new Map<string, (frame: Frame) => void>()
      const pending: string[] = []
      const listeners = new Set<() => void>()
      let latest: readonly RunnerInfo[] = []
      let socket: WebSocket
      let closed = false
      const open = () => {
        socket = new WebSocket(input.url, { headers: { Authorization: `Bearer ${input.key}` } })
        socket.onopen = () => {
          pending.splice(0).forEach((text) => socket.send(text))
          socket.send(JSON.stringify({ type: "runners" }))
        }
        socket.onmessage = (event) => {
          const frame = JSON.parse(String(event.data)) as Frame
          if (frame.type === "runners") {
            latest = frame.runners
            listeners.forEach((listener) => listener())
            return
          }
          handlers.get(frame.id)?.(frame)
        }
        socket.onclose = () => {
          handlers.forEach((handler) => handler({ type: "exited", code: null, signal: "disconnected" }))
          latest = []
          listeners.forEach((listener) => listener())
          if (!closed) setTimeout(open, 1000)
        }
      }
      open()
      const send = (frame: Frame) => {
        const text = JSON.stringify(frame)
        if (socket.readyState === WebSocket.OPEN) socket.send(text)
        else pending.push(text)
      }
      return {
        close: () => {
          closed = true
          socket.close()
        },
        runners: () => latest,
        subscribe: (listener) => {
          listeners.add(listener)
          return () => void listeners.delete(listener)
        },
        update: (provider, sha256, url) => send({ type: "update", provider, sha256, url }),
        mkdir: (provider, target) =>
          Effect.suspend(() => {
            const id = crypto.randomUUID()
            const done = Deferred.makeUnsafe<void, string>()
            handlers.set(id, (f) =>
              Deferred.doneUnsafe(
                done,
                f.type === "explored" && f.error === undefined ? Effect.void : Effect.fail(String(f.error ?? "unreachable")),
              ),
            )
            send({ type: "mkdir", id, provider, path: target })
            return Deferred.await(done).pipe(Effect.ensuring(Effect.sync(() => void handlers.delete(id))))
          }),
        exec: (frame) =>
          Effect.acquireRelease(
            Effect.sync((): Handle => {
              const id = crypto.randomUUID()
              const output = Effect.runSync(Queue.unbounded<Output, Cause.Done>())
              const started = Deferred.makeUnsafe<number, string>()
              const exited = Deferred.makeUnsafe<{ code: number | null; signal: string | null }>()
              const finish = (code: number | null, signal: string | null) => {
                handlers.delete(id)
                Queue.endUnsafe(output)
                Deferred.doneUnsafe(started, Effect.fail(`exited before start (${signal})`))
                Deferred.doneUnsafe(exited, Effect.succeed({ code, signal }))
              }
              handlers.set(id, (f) => {
                if (f.type === "exec-started") Deferred.doneUnsafe(started, Effect.succeed(f.pid as number))
                else if (f.type === "exec-failed") {
                  Deferred.doneUnsafe(started, Effect.fail(String(f.error)))
                  finish(null, String(f.error))
                } else if (f.type === "output")
                  Queue.offerUnsafe(output, { stream: f.stream, bytes: new Uint8Array(Buffer.from(f.data, "base64")) })
                else if (f.type === "exited") finish(f.code, f.signal)
              })
              send({ type: "exec", id, ...frame })
              return {
                started: Deferred.await(started),
                exited: Deferred.await(exited),
                running: Effect.map(Deferred.isDone(exited), (done) => !done),
                output: Stream.fromQueue(output),
                stdin: (data, end) =>
                  Effect.sync(() =>
                    send({ type: "stdin", id, data: Buffer.from(data).toString("base64"), ...(end ? { end: true } : {}) }),
                  ),
                kill: Effect.sync(() => send({ type: "kill", id })),
              }
            }),
            (handle) =>
              handle.running.pipe(Effect.flatMap((running) => (running ? handle.kill : Effect.void))),
          ),
      }
    }),
    (client) => Effect.sync(client.close),
  )

/** The folder a worker serving `target` locks at: the top folder under the deepest root holding it, else `<root>\\.auth`. */
const workspaceOf = (root: string, roots: readonly string[], target: string) => {
  for (const base of [root, ...roots].toSorted((a, b) => b.length - a.length)) {
    const first = path.win32.relative(base, target).split("\\")[0]
    if (first && first !== ".." && !first.includes(":")) return path.win32.join(base, first)
  }
  return path.win32.join(root, ".auth")
}

const reveal = (value: string | Redacted.Redacted<string>) => (Redacted.isRedacted(value) ? Redacted.value(value) : value)

/** The `runner` workspace driver: processes and files of a workspace root on a runner, over its router. */
export const driver = (client: Client, rootsOf: (provider: string, root: string) => readonly string[] = () => []) =>
  WorkspaceDriver.make({
    create: () => Effect.fail(new WorkspaceDriver.Error({ message: "runner workspaces are attached, not created" })),
    connect: ({ binding }) =>
      Effect.gen(function* () {
        const provider = String(binding.provider)
        const root = String(binding.root)
        const scope = yield* Effect.scope
        const platform = (method: string, description: string) =>
          PlatformError.systemError({ _tag: "Unknown", module: "Runner", method, description })

        const spawner = ChildProcessSpawner.make((command) =>
          Effect.gen(function* () {
            if (command._tag === "PipedCommand") return yield* platform("spawn", "piped commands not supported")
            const o = command.options
            const cwd = o.cwd ?? root
            const workspace = [root, ...rootsOf(provider, root)].some((base) => path.win32.relative(base, cwd) === "") ? path.win32.join(root, ".auth") : cwd
            const input =
              o.stdin === undefined || typeof o.stdin === "string" || Stream.isStream(o.stdin)
                ? { stream: o.stdin ?? "ignore", endOnDone: true }
                : o.stdin
            const handle = yield* client.exec({
              provider,
              workspace,
              program: command.command,
              args: command.args.map(reveal),
              cwd,
              env: Object.fromEntries(
                Object.entries(o.env ?? {}).flatMap(([key, value]) => (value === undefined ? [] : [[key, reveal(value)]])),
              ),
            })
            const pid = yield* handle.started.pipe(Effect.mapError((error) => platform("spawn", error)))
            const queues = {
              stdout: yield* Queue.unbounded<Uint8Array, Cause.Done>(),
              stderr: yield* Queue.unbounded<Uint8Array, Cause.Done>(),
              all: yield* Queue.unbounded<Uint8Array, Cause.Done>(),
            }
            yield* Stream.runForEach(handle.output, (chunk) =>
              Effect.sync(() => {
                Queue.offerUnsafe(queues[chunk.stream], chunk.bytes)
                Queue.offerUnsafe(queues.all, chunk.bytes)
              }),
            ).pipe(
              Effect.ensuring(Effect.sync(() => Object.values(queues).forEach(Queue.endUnsafe))),
              Effect.forkScoped,
            )
            const stdin = Sink.forEach((data: Uint8Array) => handle.stdin(data)).pipe(
              Sink.mapEffect(() => (input.endOnDone === false ? Effect.void : handle.stdin(new Uint8Array(), true))),
            )
            if (Stream.isStream(input.stream)) yield* Effect.forkScoped(Stream.run(input.stream, stdin))
            else if (input.stream !== "pipe") yield* handle.stdin(new Uint8Array(), true)
            return ChildProcessSpawner.makeHandle({
              pid: ChildProcessSpawner.ProcessId(pid),
              exitCode: handle.exited.pipe(Effect.map((exit) => ChildProcessSpawner.ExitCode(exit.code ?? 1))),
              isRunning: handle.running,
              kill: () => handle.kill.pipe(Effect.andThen(handle.exited), Effect.asVoid),
              stdin,
              stdout: Stream.fromQueue(queues.stdout),
              stderr: Stream.fromQueue(queues.stderr),
              all: Stream.fromQueue(queues.all),
              getInputFd: () => Sink.drain,
              getOutputFd: () => Stream.empty,
              unref: Effect.succeed(Effect.void),
            })
          }),
        )

        interface Worker {
          readonly handle: Handle
          readonly pending: Map<number, Deferred.Deferred<Frame>>
          next: number
        }
        const workers = new Map<string, Worker>()
        const worker = (workspace: string): Effect.Effect<Worker> =>
          Effect.suspend(() => {
            const live = workers.get(workspace)
            if (live) return Effect.succeed(live)
            return Effect.gen(function* () {
              const handle = yield* client
                .exec({ provider, workspace, program: "fs-worker", args: [], cwd: workspace, env: {} })
                .pipe(Scope.provide(scope))
              const created: Worker = { handle, pending: new Map(), next: 0 }
              workers.set(workspace, created)
              yield* handle.output.pipe(
                Stream.filter((chunk) => chunk.stream === "stdout"),
                Stream.map((chunk) => chunk.bytes),
                Stream.decodeText(),
                Stream.splitLines,
                Stream.runForEach((line) => {
                  const reply = JSON.parse(line) as Frame
                  const waiting = created.pending.get(reply.id)
                  created.pending.delete(reply.id)
                  return waiting ? Deferred.succeed(waiting, reply) : Effect.void
                }),
                Effect.ensuring(
                  Effect.sync(() => {
                    workers.delete(workspace)
                    created.pending.forEach((waiting) =>
                      Deferred.doneUnsafe(
                        waiting,
                        Effect.succeed({ ok: false, error: { kind: "failed", message: "fs-worker exited" } }),
                      ),
                    )
                  }),
                ),
                Effect.forkIn(scope),
              )
              return created
            })
          })
        const call = <A>(target: string, request: Frame): Effect.Effect<A, NotFound | WrongKind | Failed> =>
          Effect.gen(function* () {
            const live = yield* worker(workspaceOf(root, rootsOf(provider, root), target))
            const id = ++live.next
            const reply = yield* Deferred.make<Frame>()
            live.pending.set(id, reply)
            yield* live.handle.stdin(Buffer.from(`${JSON.stringify({ id, path: target, ...request })}\n`))
            const answer = yield* Deferred.await(reply)
            if (answer.ok) return answer.result as A
            if (answer.error.kind === "not_found") return yield* new NotFound({ path: target })
            if (answer.error.kind === "wrong_kind") return yield* new WrongKind({ path: target, actual: answer.error.actual })
            return yield* new Failed({ path: target, cause: new Error(answer.error.message) })
          })
        const b64 = (bytes: Uint8Array) => Buffer.from(bytes).toString("base64")
        // The worker may answer not_found or wrong_kind to any op, beyond what the narrower signatures declare.
        const overrides = {
          stat: (target) => call(target, { op: "stat" }),
          list: (target) => call(target, { op: "list" }),
          read: (target, range) =>
            call<{ info: any; data: string }>(target, { op: "read", range }).pipe(
              Effect.map((result) => ({ info: result.info, bytes: new Uint8Array(Buffer.from(result.data, "base64")) })),
            ),
          write: (target, bytes) => call(target, { op: "write", data: b64(bytes) }),
          append: (target, bytes) => call(target, { op: "append", data: b64(bytes) }),
          remove: (target) => call(target, { op: "remove" }),
          mkdir: (target) => call(target, { op: "mkdir" }),
          move: (from, to) => call(from, { op: "move", to }),
        } as FilesImpl

        return {
          spawner,
          overrides,
          options: { path: path.win32, shell: "powershell", rg: Effect.succeed("rg"), home: Effect.succeed(root) },
        }
      }),
    suspendForIdle: () => Effect.void,
    destroy: () => Effect.void,
  })

/** Spawns the harness image on a runner workspace as a channel over the exec's stdio. */
export const spawn = (
  client: Client,
  input: { readonly provider: string; readonly root: string; readonly url: string; readonly sha256: string },
) => ({
  spawn: (options: { readonly env: Record<string, string>; readonly directory: string }) =>
    Effect.gen(function* () {
      const handle = yield* client.exec({
        provider: input.provider,
        workspace: options.directory,
        program: "harness",
        args: [],
        cwd: options.directory,
        env: options.env,
        sha256: input.sha256,
        url: `${input.url}/harness/${input.sha256}.exe`,
      })
      yield* handle.started.pipe(
        Effect.catch((error) => Effect.sync(() => console.error(`harness exec failed: ${error}`))),
        Effect.forkScoped,
      )
      return {
        send: (message) => handle.stdin(Buffer.from(`${HarnessApi.encode(message)}\n`)),
        incoming: handle.output.pipe(
          Stream.tap((chunk) => (chunk.stream === "stderr" ? Effect.sync(() => void process.stderr.write(chunk.bytes)) : Effect.void)),
          Stream.filter((chunk) => chunk.stream === "stdout"),
          Stream.map((chunk) => chunk.bytes),
          Stream.decodeText(),
          Stream.splitLines,
          Stream.filter((line) => line.trim().startsWith("{")),
          Stream.flatMap((line) => {
            try {
              return Stream.make(HarnessApi.decode(line.trim()))
            } catch {
              console.error(line)
              return Stream.empty
            }
          }),
        ),
        close: handle.stdin(new Uint8Array(), true),
      } satisfies HarnessApi.Channel
    }),
})

/** Runs `claude` on a runner workspace as the Agent SDK's spawned process; the exec starts at once and its scope closes on exit. */
export const claudeProcess = (
  client: Client,
  input: { readonly provider: string; readonly root: string; readonly url: string; readonly sha256: string },
  options: { readonly args: readonly string[]; readonly cwd: string; readonly env: Record<string, string> },
): SpawnedProcess => {
  const events = new EventEmitter()
  const scope = Effect.runSync(Scope.make())
  const stdout = new Readable({ read() {} })
  let killed = false
  let exitCode: number | null = null
  const ready = Effect.runPromise(
    client
      .exec({
        provider: input.provider,
        workspace: options.cwd,
        program: "claude",
        args: options.args,
        cwd: options.cwd,
        env: options.env,
        sha256: input.sha256,
        url: `${input.url}/harness/${input.sha256}.exe`,
      })
      .pipe(Scope.provide(scope)),
  )
  const send = (data: Uint8Array, end?: boolean) => ready.then((handle) => Effect.runPromise(handle.stdin(data, end)))
  void ready.then((handle) => {
    Effect.runFork(
      handle.started.pipe(Effect.catch((error) => Effect.sync(() => void events.emit("error", new Error(error))))),
    )
    Effect.runFork(
      handle.output.pipe(
        Stream.runForEach((chunk) =>
          Effect.sync(() => void (chunk.stream === "stdout" ? stdout.push(chunk.bytes) : process.stderr.write(chunk.bytes))),
        ),
        Effect.ensuring(Effect.sync(() => void stdout.push(null))),
        Effect.andThen(handle.exited),
        Effect.flatMap((exit) =>
          Effect.sync(() => {
            exitCode = exit.code
            events.emit("exit", exit.code, exit.signal)
          }),
        ),
        Effect.ensuring(Scope.close(scope, Exit.void)),
      ),
    )
  })
  return {
    stdin: new Writable({
      write: (chunk, _encoding, done) => send(chunk).then(() => done(), done),
      final: (done) => send(new Uint8Array(), true).then(() => done(), done),
    }),
    stdout,
    get killed() {
      return killed
    },
    get exitCode() {
      return exitCode
    },
    kill: () => {
      killed = true
      void ready.then((handle) => Effect.runPromise(handle.kill))
      return true
    },
    on: (event: string, listener: (...args: any[]) => void) => void events.on(event, listener),
    once: (event: string, listener: (...args: any[]) => void) => void events.once(event, listener),
    off: (event: string, listener: (...args: any[]) => void) => void events.off(event, listener),
  }
}

export interface Entry {
  readonly prefix: string
  readonly provider: string
  readonly root: string
  readonly workspaceID: Workspace.ID
}

/** The harness config JSON: documents layered in load order, objects merged, arrays concatenated, else the later value. */
export const harnessConfig = (documents: readonly object[]): string => {
  const isObject = (value: unknown): value is Record<string, unknown> =>
    typeof value === "object" && value !== null && !Array.isArray(value)
  const layer = (base: unknown, next: unknown): unknown => {
    if (Array.isArray(base) && Array.isArray(next)) return [...base, ...next]
    if (isObject(base) && isObject(next)) {
      const merged: Record<string, unknown> = { ...base }
      for (const [key, value] of Object.entries(next)) merged[key] = key in base ? layer(base[key], value) : value
      return merged
    }
    return next
  }
  return JSON.stringify(documents.reduce<unknown>(layer, {}))
}

/** The workspace ID derived from a runner's provider and root. */
export const workspaceIDOf = (provider: string, root: string) =>
  Workspace.ID.make(`wrk_runner_${createHash("sha256").update(`${provider}\0${root}`).digest("hex").slice(0, 24)}`)

/** The runner workspaces `OPENCODE_HOST_WORKSPACES` configures, each under an ID derived from provider and root. */
export const entries = (env: Record<string, string | undefined>): Entry[] =>
  (JSON.parse(env.OPENCODE_HOST_WORKSPACES ?? "[]") as { prefix: string; provider: string; root: string }[]).map((entry) => ({
    ...entry,
    workspaceID: workspaceIDOf(entry.provider, entry.root),
  }))

let shared: (Link & { readonly close: () => void }) | undefined
export const hostClient = (env: Record<string, string | undefined>) =>
  (shared ??= Effect.runSync(
    Scope.make().pipe(
      Effect.flatMap((scope) =>
        connect({
          url: env.OPENCODE_HOST_RUNNER!,
          key: readFileSync(env.OPENCODE_HOST_RUNNER_KEY_FILE!, "utf8").trim(),
        }).pipe(Scope.provide(scope)),
      ),
    ),
  ))

interface Target {
  readonly provider: string
  readonly root: string
}

const targetOf = (env: Record<string, string | undefined>, workspaceID: string | undefined): Target | undefined => {
  if (!workspaceID) return undefined
  const listed = entries(env).find((entry) => entry.workspaceID === workspaceID)
  if (listed) return listed
  if (!env.OPENCODE_HOST_RUNNER) return undefined
  return hostClient(env)
    .runners()
    .find((runner) => workspaceIDOf(runner.provider, runner.root) === workspaceID)
}

const entryOf = (env: Record<string, string | undefined>, directory: string, workspaceID: string | undefined) =>
  targetOf(env, workspaceID) ?? entries(env).find((candidate) => directory.toLowerCase().startsWith(candidate.prefix.toLowerCase()))

const authTarget = (env: Record<string, string | undefined>): Target | undefined =>
  entries(env)[0] ?? (env.OPENCODE_HOST_RUNNER ? hostClient(env).runners()[0] : undefined)

/** The workspace ID of the runner `claude` signs in on: the first configured entry, else the first connected runner. */
export const authWorkspaceID = (env: Record<string, string | undefined>) => {
  const target = authTarget(env)
  return target && workspaceIDOf(target.provider, target.root)
}

/** The harness spawn for the runner of `workspaceID`, or whose prefix holds `directory`; undefined when neither does. */
export const forDirectory = (
  env: Record<string, string | undefined>,
  directory: string,
  workspaceID: string | undefined,
  sha256: string | undefined,
) => {
  const entry = entryOf(env, directory, workspaceID)
  if (!entry) return undefined
  if (!sha256) throw new Error("no harness image to run on the runner")
  return spawn(hostClient(env), { provider: entry.provider, root: entry.root, url: env.OPENCODE_HOST_URL!, sha256 })
}

/** The `claude` process binder for the runner of `workspaceID`, or whose prefix holds `directory`; undefined when neither does. */
export const claudeFor = (env: Record<string, string | undefined>, directory: string, workspaceID?: string) => {
  const entry = entryOf(env, directory, workspaceID)
  if (!entry) return undefined
  const sha256 = HarnessExe.claudeSha256
  if (!sha256) throw new Error("no claude image to run on the runner")
  return (options: { readonly args: readonly string[]; readonly cwd: string; readonly env: Record<string, string> }) =>
    claudeProcess(hostClient(env), { provider: entry.provider, root: entry.root, url: env.OPENCODE_HOST_URL!, sha256 }, options)
}

/** The `.auth` folder of the auth runner, where `claude` signs in and reports its models; undefined with no runner. */
export const authDirectory = (env: Record<string, string | undefined>) => {
  const target = authTarget(env)
  return target && path.win32.join(target.root, ".auth")
}

/** Runs `claude` with `args` in the `.auth` workspace through the runner client; the handle lives in the caller's scope. */
export const claudeAuth = (env: Record<string, string | undefined>, args: readonly string[], execEnv: Record<string, string>) => {
  const target = authTarget(env)
  if (!target) throw new Error("no runner to sign in on")
  const cwd = path.win32.join(target.root, ".auth")
  const sha256 = HarnessExe.claudeSha256
  if (!sha256) throw new Error("no claude image to run on the runner")
  return hostClient(env).exec({
    provider: target.provider,
    workspace: cwd,
    program: "claude",
    args,
    cwd,
    env: execEnv,
    sha256,
    url: `${env.OPENCODE_HOST_URL}/harness/${sha256}.exe`,
  })
}

/** Sends `update` to each connected runner whose build differs from the served runner image, now and on every runners change; returns the unsubscribe. */
export const keepCurrent = (client: Link, hostUrl: string | undefined): (() => void) => {
  const served = HarnessExe.runnerSha256
  if (!served || !hostUrl) return () => {}
  const updating = new Set<string>()
  const pass = () => {
    const connected = client.runners()
    for (const runner of connected) {
      if (runner.build === served || updating.has(runner.provider)) continue
      client.update(runner.provider, served, `${hostUrl}/harness/${served}.exe`)
      updating.add(runner.provider)
    }
    for (const provider of updating) if (!connected.some((runner) => runner.provider === provider)) updating.delete(provider)
  }
  pass()
  return client.subscribe(pass)
}

/** The replacements that register the `runner` drivers, attach the configured entries and one workspace per connected runner. */
export const overrides = (env: Record<string, string | undefined>): LayerNode.Replacements => {
  if (!env.OPENCODE_HOST_WORKSPACES && !env.OPENCODE_HOST_RUNNER) return []
  const list = entries(env)
  const client: Client = { exec: (frame) => Effect.suspend(() => hostClient(env).exec(frame)) }
  const rootsOf = (provider: string, root: string) =>
    hostClient(env)
      .runners()
      .find((runner) => runner.provider === provider && runner.root === root)?.roots ?? []
  const attached = Workspace.node.mapLayer((layer) =>
    layer.pipe(
      Layer.tap((context) =>
        Effect.gen(function* () {
          const workspace = Context.get(context, Workspace.Service)
          yield* Effect.forEach(list, (entry) =>
            workspace.attach({
              id: entry.workspaceID,
              provider: entry.provider,
              binding: { provider: entry.provider, root: entry.root },
            }),
          )
          if (!env.OPENCODE_HOST_RUNNER) return
          keepCurrent(hostClient(env), env.OPENCODE_HOST_URL)
          const prefixed = new Set<string>(list.map((entry) => entry.workspaceID))
          const live = new Set<Workspace.ID>()
          const reconcile = Effect.gen(function* () {
            const connected = new Map(
              hostClient(env)
                .runners()
                .map((runner) => [workspaceIDOf(runner.provider, runner.root), runner] as const)
                .filter(([id]) => !prefixed.has(id)),
            )
            for (const [id, runner] of connected) {
              if (live.has(id)) continue
              yield* workspace.attach({ id, provider: "runner", binding: { provider: runner.provider, root: runner.root } })
              live.add(id)
            }
            for (const id of live) {
              if (connected.has(id)) continue
              yield* workspace.destroy(id)
              live.delete(id)
            }
          }).pipe(Effect.catchCause((cause) => Effect.sync(() => console.error(`runner workspaces: ${Cause.pretty(cause)}`))))
          let chain = Effect.runPromise(reconcile)
          hostClient(env).subscribe(() => void (chain = chain.then(() => Effect.runPromise(reconcile))))
        }).pipe(Effect.orDie),
      ),
    ),
  )
  return [
    WorkspaceDriver.node.replace(
      WorkspaceDriver.registryNode({
        runner: driver(client, rootsOf),
        ...Object.fromEntries(list.map((entry) => [entry.provider, driver(client, rootsOf)])),
      }),
    ),
    Workspace.node.replace(attached),
  ]
}
