import { afterAll, afterEach, beforeEach, describe, expect } from "bun:test"
import { createHash } from "node:crypto"
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs"
import { tmpdir } from "node:os"
import path from "node:path"
import { Database } from "@opencode/core/database/database"
import { Bus } from "@opencode/core/bus"
import { AppNodeBuilder } from "@opencode/core/effect/app-node-builder"
import { Config } from "@opencode/core/config"
import { Location } from "@opencode/core/location"
import { Permission } from "@opencode/core/permission"
import { Project } from "@opencode/core/project"
import { ProjectTable } from "@opencode/core/project/sql"
import { Session } from "@opencode/core/session"
import { SessionInbox } from "@opencode/core/session/inbox"
import { SessionMessage } from "@opencode/core/session/message"
import { SessionProjector } from "@opencode/core/session/projector"
import { SessionRunner } from "@opencode/core/session/runner/index"
import { SessionRunnerLLM } from "@opencode/core/session/runner/llm"
import { SessionStore } from "@opencode/core/session/store"
import { SessionTable } from "@opencode/core/session/sql"
import { AbsolutePath } from "@opencode/core/schema"
import { LayerNode } from "@opencode/util/effect/layer-node"
import { Context, Effect, Layer, Queue, Stream } from "effect"
import { testEffect } from "../../core/test/lib/effect"
import { permissionLayer } from "../../core/test/lib/permission"
import { FakeClaude } from "../../core/test/plugin/provider/claude-agent/lib/fake-claude"
import type { HarnessApi } from "../src/api"

const KEY = "router-key-1234"
const HOST_URL = "http://127.0.0.1:11443"
const PROVIDER = "ws-ai-dev"
const ROOT = "C:\\services-ai\\dev-sessions"
const DIR = `${ROOT}\\bt-claude`
const ENDPOINT = "http://127.0.0.1:8787"

type Frame = Record<string, any>
const b64 = (text: string) => Buffer.from(text).toString("base64")

const scratch = mkdtempSync(path.join(tmpdir(), "claude-test-"))
const claudeFile = path.join(scratch, "claude.exe")
const harnessFile = path.join(scratch, "harness.exe")
const keyFile = path.join(scratch, "key")
writeFileSync(claudeFile, "claude image bytes")
writeFileSync(harnessFile, "harness image bytes")
writeFileSync(keyFile, KEY)
const CLAUDE_SHA = createHash("sha256").update(readFileSync(claudeFile)).digest("hex")

const state: { fake?: FakeClaude.Fake; execs: Frame[]; stdin: Frame[] } = { execs: [], stdin: [] }
const procs = new Map<string, any>()

/** A router client API: a `claude` exec runs the fake Claude Code process, a `harness` exec answers each drain with Complete. */
const server = Bun.serve({
  port: 0,
  hostname: "127.0.0.1",
  fetch: (req, srv) =>
    req.headers.get("authorization") !== `Bearer ${KEY}`
      ? new Response("no", { status: 401 })
      : srv.upgrade(req)
        ? undefined
        : new Response("upgrade", { status: 426 }),
  websocket: {
    message(ws, raw) {
      const frame = JSON.parse(String(raw)) as Frame
      const send = (out: Frame) => ws.send(JSON.stringify(out))
      if (frame.type === "exec") {
        state.execs.push(frame)
        send({ type: "exec-started", id: frame.id, pid: 4242 })
        if (frame.program !== "claude") return
        if (!state.fake) return send({ type: "exited", id: frame.id, code: 1, signal: null })
        const proc = state.fake.spawn({ args: frame.args, env: frame.env, cwd: frame.cwd } as any) as any
        procs.set(frame.id, proc)
        const ended = new Promise<void>((resolve) => proc.stdout.once("end", () => resolve()))
        proc.stdout.on("data", (chunk: Buffer) => send({ type: "output", id: frame.id, stream: "stdout", data: chunk.toString("base64") }))
        proc.once("exit", (code: number | null, signal: string | null) =>
          void ended.then(() => send({ type: "exited", id: frame.id, code, signal })),
        )
        return
      }
      if (frame.type === "kill") return void procs.get(frame.id)?.kill("SIGTERM")
      if (frame.type !== "stdin") return
      state.stdin.push(frame)
      const data = Buffer.from(frame.data, "base64")
      const proc = procs.get(frame.id)
      if (proc) {
        proc.stdin.write(data)
        if (frame.end) proc.stdin.end()
        return
      }
      if (state.execs.find((e) => e.id === frame.id)?.program === "harness" && data.toString().includes('"type":"drain"'))
        send({ type: "output", id: frame.id, stream: "stdout", data: b64('{"type":"drained","result":{"_tag":"Complete"}}\n') })
    },
  },
})

const hostEnv = {
  OPENCODE_CLAUDE_EXE: claudeFile,
  OPENCODE_HARNESS_EXE: harnessFile,
  OPENCODE_HOST_URL: HOST_URL,
  OPENCODE_HOST_RUNNER: `ws://127.0.0.1:${server.port}`,
  OPENCODE_HOST_RUNNER_KEY_FILE: keyFile,
  OPENCODE_HOST_WORKSPACES: JSON.stringify([{ prefix: `${ROOT}\\`, provider: PROVIDER, root: ROOT }]),
}
const varied = ["OPENCODE_HOST_CLAUDE_BASE_URL", "OPENCODE_HOST_CLAUDE_API_KEY", "ANTHROPIC_AUTH_TOKEN", "CLAUDE_CODE_OAUTH_TOKEN"]
const saved = Object.fromEntries([...Object.keys(hostEnv), ...varied].map((key) => [key, process.env[key]]))
const restore = () =>
  Object.entries(saved).forEach(([key, value]) => (value === undefined ? delete process.env[key] : (process.env[key] = value)))

// HarnessExe reads its image paths at import time.
Object.assign(process.env, hostEnv)
const { Adapter, Calls, Keys, Spawn } = await import("../src/adapter")

beforeEach(() => {
  Object.assign(process.env, hostEnv)
  varied.forEach((key) => delete process.env[key])
  state.fake = undefined
  state.execs = []
  state.stdin = []
  procs.clear()
})
afterEach(restore)
afterAll(() => {
  void server.stop(true)
  rmSync(scratch, { recursive: true, force: true })
})

const turn = () => [FakeClaude.expectStartup(), FakeClaude.expectTurn()]

/** A turn whose reply opens with one `can_use_tool` request per given tool, held until the SDK has answered them all. */
const askingTurn = (tools: readonly { name: string; input: Record<string, unknown> }[]) => {
  const plain = FakeClaude.expectTurn()
  const ids = tools.map((_, index) => `perm-${index + 1}`)
  const answered = (async () => {
    const end = Date.now() + 20_000
    const received = () => state.fake?.runs[0]?.received ?? []
    while (Date.now() < end && !ids.every((id) => received().some((m) => m.type === "control_response" && m.response?.request_id === id)))
      await Bun.sleep(10)
  })()
  return [
    FakeClaude.expectStartup(),
    {
      ...plain,
      replies: [
        ...tools.map((tool, index) => ({
          type: "control_request",
          request_id: ids[index],
          request: { subtype: "can_use_tool", tool_name: tool.name, input: tool.input, tool_use_id: `toolu_${index + 1}` },
        })),
        ...plain.replies,
      ],
      beforeResult: answered,
    } as FakeClaude.Step,
  ]
}

const answerOf = (id: string) =>
  state.fake?.runs[0]?.received.find((m) => m.type === "control_response" && m.response?.request_id === id)?.response?.response

type Recorded = {
  readonly spawns: unknown[]
  readonly asserts: Record<string, any>[]
  deny: boolean
}

class Recorders extends Context.Service<Recorders, Recorded>()("test/claude/Recorders") {}

const fixture = Layer.unwrap(
  Effect.sync(() => {
    const rec: Recorded = { spawns: [], asserts: [], deny: false }
    const spawn = Layer.succeed(
      Spawn.Service,
      Spawn.Service.of({
        spawn: (input) =>
          Effect.gen(function* () {
            rec.spawns.push(input)
            const answers = yield* Queue.unbounded<HarnessApi.Message>()
            return {
              send: (message) =>
                message.type === "drain"
                  ? Queue.offer(answers, { type: "drained", result: { _tag: "Complete" } } as HarnessApi.Message).pipe(Effect.asVoid)
                  : Effect.void,
              incoming: Stream.fromQueue(answers),
              close: Effect.void,
            } satisfies HarnessApi.Channel
          }),
      }),
    )
    const graph = AppNodeBuilder.build(
      LayerNode.group([
        Database.node,
        Bus.node,
        SessionProjector.node,
        SessionStore.node,
        SessionInbox.node,
        Permission.node,
        Config.node,
        SessionRunnerLLM.node,
      ]),
      [
        Bus.node.replace(Bus.configured({ persist: true })),
        Location.node.replace(Location.boundNode({ directory: AbsolutePath.make("/project") })),
        Config.node.replace(Config.testLayer([])),
        Spawn.node.replace(spawn),
        Keys.node.replace(Layer.succeed(Keys.Service, Keys.Service.of({ resolve: Effect.succeed({}) }))),
        Calls.node.replace(
          Layer.succeed(Calls.Service, Calls.Service.of({ call: () => Effect.die(new Error("no harness call expected")) })),
        ),
        Permission.node.replace(
          permissionLayer({
            assert: (input) =>
              Effect.sync(() => void rec.asserts.push(input as Record<string, any>)).pipe(
                Effect.andThen(rec.deny ? Effect.fail(new Error("rejected")) : Effect.void),
              ),
          }),
        ),
        SessionRunnerLLM.node.replace(Adapter.node),
      ],
    )
    return graph.pipe(Layer.provideMerge(Layer.succeed(Recorders, rec)))
  }),
)

const it = testEffect(fixture)

/** Inserts a session on the given model and directory with one admitted user message. */
const session = (id: string, providerID: string, modelID: string, directory: string) =>
  Effect.gen(function* () {
    const { db } = yield* Database.Service
    const sessionID = Session.ID.make(id)
    yield* db
      .insert(ProjectTable)
      .values({ id: Project.ID.global, worktree: AbsolutePath.make("/project"), sandboxes: [] })
      .onConflictDoNothing()
      .run()
      .pipe(Effect.orDie)
    yield* db
      .insert(SessionTable)
      .values({
        id: sessionID,
        project_id: Project.ID.global,
        slug: sessionID,
        directory,
        title: "test",
        version: "test",
        model: { id: modelID, providerID },
      })
      .onConflictDoNothing()
      .run()
      .pipe(Effect.orDie)
    yield* (yield* SessionInbox.Service).admit({
      id: SessionMessage.ID.create(),
      sessionID,
      item: { type: "user", payload: { text: "hello" }, delivery: "steer" },
    })
    return sessionID
  })

/** Drains the session, waiting at most 15 seconds for the drain to settle. */
const drain = (sessionID: Session.ID) =>
  Effect.gen(function* () {
    const runner = yield* SessionRunner.Service
    const fiber = yield* runner.drain({ sessionID, force: false }).pipe(Effect.exit, Effect.forkDetach)
    const end = Date.now() + 15_000
    while (fiber.pollUnsafe() === undefined && Date.now() < end) yield* Effect.promise(() => Bun.sleep(20))
    return fiber
  })

const programs = () => state.execs.map((frame) => frame.program)

describe("claude harness adapter routing", () => {
  it.live(
    "a claude session drains through the Claude drain",
    () =>
      Effect.gen(function* () {
        state.fake = FakeClaude.make(turn())
        yield* drain(yield* session("ses_claude_route", "claude", "haiku", DIR))
        expect(programs()).toContain("claude")
        expect(programs()).not.toContain("harness")
      }),
    30_000,
  )

  it.live(
    "anthropic and claude-agent sessions drain through the opencode drain",
    () =>
      Effect.gen(function* () {
        const rec = yield* Recorders
        state.fake = FakeClaude.make(turn())
        yield* drain(yield* session("ses_route_anthropic", "anthropic", "claude-haiku-4-5", "/project"))
        yield* drain(yield* session("ses_route_agent", "claude-agent", "claude-haiku-4-5", "/project"))
        expect(rec.spawns).toHaveLength(2)
        expect(programs()).not.toContain("claude")
      }),
    30_000,
  )
})

describe("claude permission asks", () => {
  it.live(
    "canUseTool asks Permission with the tool name and its path or command",
    () =>
      Effect.gen(function* () {
        const rec = yield* Recorders
        const input = { command: "echo hi" }
        const read = { file_path: "C:\\services-ai\\dev-sessions\\bt-claude\\a.txt" }
        state.fake = FakeClaude.make(
          askingTurn([
            { name: "Bash", input },
            { name: "Read", input: read },
          ]),
        )
        const sessionID = yield* session("ses_claude_ask", "claude", "haiku", DIR)
        yield* drain(sessionID)
        expect(programs()).toContain("claude")
        expect(rec.asserts).toContainEqual(expect.objectContaining({ sessionID, action: "Bash", resources: ["echo hi"] }))
        expect(rec.asserts).toContainEqual(expect.objectContaining({ sessionID, action: "Read", resources: [read.file_path] }))
        expect(answerOf("perm-1")).toMatchObject({ behavior: "allow" })
        expect(answerOf("perm-1").updatedInput).toEqual(input)
        expect(answerOf("perm-2")).toMatchObject({ behavior: "allow" })
        expect(answerOf("perm-2").updatedInput).toEqual(read)
      }),
    30_000,
  )

  it.live(
    "a rejected ask denies the tool",
    () =>
      Effect.gen(function* () {
        const rec = yield* Recorders
        rec.deny = true
        state.fake = FakeClaude.make(askingTurn([{ name: "Bash", input: { command: "echo hi" } }]))
        yield* drain(yield* session("ses_claude_deny", "claude", "haiku", DIR))
        expect(programs()).toContain("claude")
        expect(rec.asserts).toHaveLength(1)
        expect(answerOf("perm-1")).toMatchObject({ behavior: "deny" })
      }),
    30_000,
  )
})

describe("claude exec frame", () => {
  it.live(
    "the claude exec env is exactly the configured endpoint and key",
    () =>
      Effect.gen(function* () {
        state.fake = FakeClaude.make([...turn(), ...turn()])
        Object.assign(process.env, {
          OPENCODE_HOST_CLAUDE_BASE_URL: ENDPOINT,
          OPENCODE_HOST_CLAUDE_API_KEY: "test",
          ANTHROPIC_AUTH_TOKEN: "leak-auth-token",
          CLAUDE_CODE_OAUTH_TOKEN: "leak-oauth-token",
        })
        yield* drain(yield* session("ses_claude_env_set", "claude", "haiku", DIR))
        const configured = state.execs.find((frame) => frame.program === "claude")
        expect(configured).toBeDefined()
        expect(configured!.env).toEqual({ ANTHROPIC_BASE_URL: ENDPOINT, ANTHROPIC_API_KEY: "test" })

        varied.forEach((key) => delete process.env[key])
        state.execs = []
        yield* drain(yield* session("ses_claude_env_unset", "claude", "haiku", DIR))
        const bare = state.execs.find((frame) => frame.program === "claude")
        expect(bare).toBeDefined()
        expect(bare!.env).toEqual({})
      }),
    30_000,
  )

  it.live(
    "a claude exec names program claude, the image sha256 and the host's /harness url",
    () =>
      Effect.gen(function* () {
        state.fake = FakeClaude.make(turn())
        yield* drain(yield* session("ses_claude_frame", "claude", "haiku", DIR))
        const frame = state.execs.find((candidate) => candidate.program === "claude")
        expect(frame).toBeDefined()
        expect(frame).toMatchObject({
          type: "exec",
          provider: PROVIDER,
          workspace: DIR,
          program: "claude",
          cwd: DIR,
          sha256: CLAUDE_SHA,
          url: `${HOST_URL}/harness/${CLAUDE_SHA}.exe`,
        })
      }),
    30_000,
  )
})
