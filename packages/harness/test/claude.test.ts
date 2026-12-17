import { afterAll, afterEach, beforeEach, describe, expect } from "bun:test"
import { createHash } from "node:crypto"
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs"
import { tmpdir } from "node:os"
import path from "node:path"
import { Database } from "@opencode/core/database/database"
import { Bus } from "@opencode/core/bus"
import { AppNodeBuilder } from "@opencode/core/effect/app-node-builder"
import { Config } from "@opencode/core/config"
import { Credential } from "@opencode/core/credential"
import { Integration } from "@opencode/core/integration"
import { Location } from "@opencode/core/location"
import { Mcp } from "@opencode/core/mcp/index"
import { Model } from "@opencode/core/model"
import { Plugin } from "@opencode/core/plugin"
import { PluginHost } from "@opencode/core/plugin/host"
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
import { Cause, Context, Effect, Exit, Layer, Queue, Stream } from "effect"
import { emptyMcpLayer } from "../../core/test/fixture/mcp"
import { offlineModels } from "../../core/test/fixture/models"
import { testEffect } from "../../core/test/lib/effect"
import { permissionLayer } from "../../core/test/lib/permission"
import { FakeClaude } from "../../core/test/plugin/provider/claude-agent/lib/fake-claude"
import { Adapter, Calls, Keys, Spawn } from "../src/adapter"
import type { HarnessApi } from "../src/api"
import { Claude } from "../src/claude"

const KEY = "router-key-1234"
const HOST_URL = "http://127.0.0.1:11443"
const PROVIDER = "ws-ai-dev"
const ROOT = "C:\\services-ai\\dev-sessions"
const DIR = `${ROOT}\\bt-claude`
const ENDPOINT = "http://127.0.0.1:8787"

type Frame = Record<string, any>
const b64 = (text: string) => Buffer.from(text).toString("base64")

const scratch = mkdtempSync(path.join(tmpdir(), "claude-test-"))
const keyFile = path.join(scratch, "key")
writeFileSync(keyFile, KEY)
const CLAUDE_SHA = createHash("sha256").update(readFileSync(process.env.OPENCODE_CLAUDE_EXE!)).digest("hex")

const AUTH = `${ROOT}\\.auth`
const LOGGED_IN = JSON.stringify(
  { loggedIn: true, authMethod: "claude.ai", apiProvider: "firstParty", subscriptionType: "max" },
  null,
  2,
)
const LOGGED_OUT = JSON.stringify({ loggedIn: false }, null, 2)
const AUTH_URL =
  "https://claude.com/cai/oauth/authorize?code=true&client_id=9d1c250a-e61b-44d9-88ed-5944d1962f5e&response_type=code&redirect_uri=https%3A%2F%2Fplatform.claude.com%2Foauth%2Fcode%2Fcallback&scope=org%3Acreate_api_key+user%3Aprofile+user%3Ainference+user%3Asessions%3Aclaude_code+user%3Amcp_servers+user%3Afile_upload+user%3Aplugins&code_challenge=Zm9vYmFy&code_challenge_method=S256&state=YmF6cXV4"
const LOGIN_PREFIX = "If the browser didn't open, visit: "

const freshAuth = () => ({ status: LOGGED_IN, loginExit: 0, loginInput: [] as string[] })
const state: { fake?: FakeClaude.Fake; execs: Frame[]; stdin: Frame[]; auth: ReturnType<typeof freshAuth> } = {
  execs: [],
  stdin: [],
  auth: freshAuth(),
}
const procs = new Map<string, any>()
const logins = new Set<string>()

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
        if (frame.program === "claude" && frame.args?.[0] === "auth") {
          const print = (stream: string, text: string) => send({ type: "output", id: frame.id, stream, data: b64(text) })
          if (frame.args[1] === "status") {
            print("stdout", state.auth.status)
            return send({ type: "exited", id: frame.id, code: 0, signal: null })
          }
          logins.add(frame.id)
          print("stdout", "Opening browser to sign in…\n")
          const visit = `${LOGIN_PREFIX}${AUTH_URL}\n`
          print("stdout", visit.slice(0, 60))
          print("stdout", visit.slice(60))
          return print("stdout", "Paste code here if prompted > ")
        }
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
      if (logins.has(frame.id)) {
        if (data.length === 0) return
        logins.delete(frame.id)
        state.auth.loginInput.push(data.toString())
        const ok = state.auth.loginExit === 0
        send({ type: "output", id: frame.id, stream: ok ? "stdout" : "stderr", data: b64(ok ? "Login successful.\n" : "Error: invalid code\n") })
        return send({ type: "exited", id: frame.id, code: state.auth.loginExit, signal: null })
      }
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
  OPENCODE_HOST_URL: HOST_URL,
  OPENCODE_HOST_RUNNER: `ws://127.0.0.1:${server.port}`,
  OPENCODE_HOST_RUNNER_KEY_FILE: keyFile,
  OPENCODE_HOST_WORKSPACES: JSON.stringify([{ prefix: `${ROOT}\\`, provider: PROVIDER, root: ROOT }]),
}
const varied = ["OPENCODE_HOST_CLAUDE_BASE_URL", "OPENCODE_HOST_CLAUDE_API_KEY", "ANTHROPIC_AUTH_TOKEN", "CLAUDE_CODE_OAUTH_TOKEN"]
const saved = Object.fromEntries([...Object.keys(hostEnv), ...varied].map((key) => [key, process.env[key]]))
const restore = () =>
  Object.entries(saved).forEach(([key, value]) => (value === undefined ? delete process.env[key] : (process.env[key] = value)))

Object.assign(process.env, hostEnv)

beforeEach(() => {
  Object.assign(process.env, hostEnv)
  varied.forEach((key) => delete process.env[key])
  state.fake = undefined
  state.execs = []
  state.stdin = []
  state.auth = freshAuth()
  procs.clear()
  logins.clear()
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

const integrationID = Integration.ID.make("claude")
const methodID = Integration.MethodID.make("claude-login")

const plugged = testEffect(
  Layer.unwrap(
    Effect.sync(() =>
      AppNodeBuilder.build(
        LayerNode.group([
          PluginHost.requirements,
          Plugin.node,
          Credential.node,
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
          Config.node.replace(Config.testLayer()),
          Mcp.node.replace(emptyMcpLayer),
          offlineModels,
          Spawn.node.replace(
            Layer.succeed(Spawn.Service, Spawn.Service.of({ spawn: () => Effect.die(new Error("no harness spawn expected")) })),
          ),
          Keys.node.replace(Layer.succeed(Keys.Service, Keys.Service.of({ resolve: Effect.succeed({}) }))),
          Calls.node.replace(
            Layer.succeed(Calls.Service, Calls.Service.of({ call: () => Effect.die(new Error("no harness call expected")) })),
          ),
          Permission.node.replace(permissionLayer({ assert: () => Effect.void })),
          SessionRunnerLLM.node.replace(Adapter.node),
        ],
      ),
    ),
  ),
)

const authExecs = (subcommand: string) =>
  state.execs.filter((frame) => frame.program === "claude" && frame.args?.[0] === "auth" && frame.args?.[1] === subcommand)
const statusReads = Effect.sync(() => authExecs("status").length)

/** Polls `read` for up to 8 seconds and returns the last value, so a miss fails on the caller's assertion. */
const until = <A>(read: Effect.Effect<A>, ok: (value: A) => boolean) =>
  Effect.gen(function* () {
    const end = Date.now() + 8_000
    let value = yield* read
    while (!ok(value) && Date.now() < end) {
      yield* Effect.promise(() => Bun.sleep(20))
      value = yield* read
    }
    return value
  })

const install = Effect.gen(function* () {
  expect(Claude.plugin).toBeDefined()
  yield* Claude.plugin.effect(yield* PluginHost.make(yield* Plugin.Service, Claude.plugin.id))
})

const connect = Effect.gen(function* () {
  const credentials = yield* Credential.Service
  return yield* credentials.create({
    integrationID,
    value: Credential.OAuth.make({ type: "oauth", methodID, access: "", refresh: "", expires: 0 }),
  })
})

/** Signs in through the integration's public oauth flow with a padded code. */
const signIn = Effect.gen(function* () {
  const integrations = yield* Integration.Service
  const attempt = yield* integrations.oauth.connect({ integrationID, methodID })
  yield* integrations.oauth.complete({ integrationID, attemptID: attempt.attemptID, code: " code-1#state-1 \n" })
  return attempt
})

const claudeModels = Effect.gen(function* () {
  const models = yield* Model.Service
  return (yield* models.all()).filter((model) => String(model.providerID) === "claude").map((model) => String(model.id)).sort()
})

const connectionStatus = (credentialID: string) =>
  Effect.gen(function* () {
    const info = yield* (yield* Integration.Service).get(integrationID)
    return info?.connections.find((connection) => connection.type === "credential" && connection.id === credentialID)?.status
  })

/** A start-up step whose init reply lists exactly the given models. */
const probeStartup = (values: readonly string[]) => {
  const step = FakeClaude.expectStartup()
  const models = values.map((value) => ({ value, displayName: value, description: value }))
  return { ...step, reply: { ...step.reply, models } } as FakeClaude.Step
}

describe("claude provider models", () => {
  plugged.live(
    "provider claude lists the probe's models once connected",
    () =>
      Effect.gen(function* () {
        state.fake = FakeClaude.make([probeStartup(["default", "sonnet", "haiku"])])
        yield* install
        expect(yield* claudeModels).toEqual([])
        yield* connect
        const models = yield* until(claudeModels, (listed) => listed.length > 0)
        expect(models).toEqual(["default", "haiku", "sonnet"])
      }),
    30_000,
  )

  plugged.live(
    "each claude model carries the context window claude reports for it",
    () =>
      Effect.gen(function* () {
        state.fake = FakeClaude.make([probeStartup(["default", "opus", "claude-opus-4-6"])])
        yield* install
        yield* connect
        yield* until(claudeModels, (listed) => listed.length > 0)
        const models = yield* (yield* Model.Service).all()
        const window = (id: string) =>
          models.find((model) => String(model.providerID) === "claude" && String(model.id) === id)?.limit.context
        expect(window("opus")).toBe(1_000_000)
        expect(window("claude-opus-4-6")).toBe(200_000)
      }),
    30_000,
  )

  plugged.live(
    "a failed probe lists no models",
    () =>
      Effect.gen(function* () {
        const step = FakeClaude.expectStartup({ exitCode: 1 })
        state.fake = FakeClaude.make([step])
        yield* install
        yield* connect
        const probed = yield* Effect.promise(() =>
          Promise.race([state.fake!.reached(step).then(() => true), Bun.sleep(8_000).then(() => false)]),
        )
        expect(probed).toBe(true)
        yield* Effect.promise(() => Bun.sleep(300))
        expect(yield* claudeModels).toEqual([])
      }),
    30_000,
  )
})

describe("claude sign-in", () => {
  plugged.live(
    "authorize runs claude auth login in .auth and returns its URL",
    () =>
      Effect.gen(function* () {
        yield* install
        const attempt = yield* (yield* Integration.Service).oauth.connect({ integrationID, methodID })
        expect(attempt).toMatchObject({ mode: "code", url: AUTH_URL })
        const login = authExecs("login")
        expect(login).toHaveLength(1)
        expect(login[0]).toMatchObject({
          type: "exec",
          provider: PROVIDER,
          workspace: AUTH,
          program: "claude",
          args: ["auth", "login", "--claudeai"],
          cwd: AUTH,
        })
      }),
    30_000,
  )

  plugged.live(
    "callback writes the code to the login's stdin and succeeds on exit 0 and loggedIn",
    () =>
      Effect.gen(function* () {
        yield* install
        yield* signIn
        expect(state.auth.loginInput.join("")).toBe("code-1#state-1\n")
        expect(authExecs("status").length).toBeGreaterThan(0)
        expect(authExecs("status")[0]).toMatchObject({ workspace: AUTH, cwd: AUTH })
        expect(yield* (yield* Credential.Service).list(integrationID)).toHaveLength(1)
      }),
    30_000,
  )

  plugged.live(
    "callback fails when the login exits non-zero",
    () =>
      Effect.gen(function* () {
        yield* install
        state.auth.loginExit = 1
        const exit = yield* signIn.pipe(Effect.exit)
        expect(state.auth.loginInput.join("")).toBe("code-1#state-1\n")
        expect(Exit.isFailure(exit) && Cause.pretty(exit.cause)).toContain("invalid code")
        expect(yield* (yield* Credential.Service).list(integrationID)).toHaveLength(0)
      }),
    30_000,
  )
})

describe("claude login holds no token", () => {
  plugged.live(
    "the claude credential holds no token",
    () =>
      Effect.gen(function* () {
        yield* install
        yield* signIn
        const stored = yield* (yield* Credential.Service).list(integrationID)
        expect(stored).toHaveLength(1)
        expect(stored[0]!.value).toMatchObject({ type: "oauth", methodID: "claude-login", access: "", refresh: "", expires: 0 })
      }),
    30_000,
  )

  plugged.live(
    "no claude exec frame carries a login",
    () =>
      Effect.gen(function* () {
        state.fake = FakeClaude.make(turn(), { probes: true })
        Object.assign(process.env, {
          OPENCODE_HOST_CLAUDE_BASE_URL: ENDPOINT,
          OPENCODE_HOST_CLAUDE_API_KEY: "test",
          ANTHROPIC_AUTH_TOKEN: "sk-ant-api-leak",
          CLAUDE_CODE_OAUTH_TOKEN: "sk-ant-oat-leak",
        })
        yield* install
        yield* signIn
        const probe = (frame: Frame) => frame.args[0] !== "auth" && !frame.args.includes("--include-partial-messages")
        yield* until(Effect.sync(() => state.execs.filter((frame) => frame.program === "claude" && probe(frame)).length), (n) => n > 0)
        yield* drain(yield* session("ses_claude_no_login", "claude", "haiku", DIR))

        const claude = state.execs.filter((frame) => frame.program === "claude")
        expect(authExecs("login").length).toBeGreaterThan(0)
        expect(authExecs("status").length).toBeGreaterThan(0)
        expect(claude.filter(probe).length).toBeGreaterThan(0)
        expect(claude.filter((frame) => frame.args.includes("--include-partial-messages")).length).toBeGreaterThan(0)
        for (const frame of claude)
          expect(Object.keys(frame.env ?? {}).filter((key) => !["ANTHROPIC_BASE_URL", "ANTHROPIC_API_KEY"].includes(key))).toEqual([])
        const written = state.stdin.map((frame) => Buffer.from(frame.data, "base64").toString())
        expect(written.filter((text) => /accessToken|refreshToken|sk-ant-/.test(text))).toEqual([])
      }),
    30_000,
  )
})

describe("claude connection status", () => {
  plugged.live(
    "status reads needs_auth when claude auth status is logged out",
    () =>
      Effect.gen(function* () {
        state.auth.status = LOGGED_OUT
        yield* install
        const credential = yield* connect
        const status = yield* until(connectionStatus(credential.id), (value) => value !== undefined)
        expect(status).toMatchObject({ status: "needs_auth" })
        expect(authExecs("status")[0]).toMatchObject({ workspace: AUTH, cwd: AUTH, args: ["auth", "status"] })
      }),
    30_000,
  )

  plugged.live(
    "status clears when it reads loggedIn",
    () =>
      Effect.gen(function* () {
        state.auth.status = LOGGED_OUT
        yield* install
        const first = yield* connect
        expect(yield* until(connectionStatus(first.id), (value) => value !== undefined)).toMatchObject({ status: "needs_auth" })
        state.auth.status = LOGGED_IN
        yield* connect
        yield* (yield* Credential.Service).activate(first.id)
        expect(yield* until(connectionStatus(first.id), (value) => value === undefined)).toBeUndefined()
      }),
    30_000,
  )

  plugged.live(
    "status is read at host start when a connection is active",
    () =>
      Effect.gen(function* () {
        const credential = yield* connect
        expect(authExecs("status")).toHaveLength(0)
        state.auth.status = LOGGED_OUT
        yield* install
        expect(yield* until(statusReads, (count) => count > 0)).toBeGreaterThan(0)
        expect(yield* until(connectionStatus(credential.id), (value) => value !== undefined)).toMatchObject({ status: "needs_auth" })
      }),
    30_000,
  )

  plugged.live(
    "connecting reads status",
    () =>
      Effect.gen(function* () {
        yield* install
        yield* Effect.promise(() => Bun.sleep(200))
        const before = authExecs("status").length
        yield* connect
        expect(yield* until(statusReads, (count) => count > before)).toBeGreaterThan(before)
      }),
    30_000,
  )

  plugged.live(
    "a drain that fails on authentication reads status again",
    () =>
      Effect.gen(function* () {
        const plain = FakeClaude.expectTurn()
        const failing = {
          ...plain,
          replies: plain.replies.map((message) =>
            message.type === "assistant" ? { ...message, error: "authentication_failed" } : message,
          ),
        } as FakeClaude.Step
        state.fake = FakeClaude.make([FakeClaude.expectStartup(), failing], { probes: true })
        yield* install
        yield* connect
        yield* until(statusReads, (count) => count > 0)
        yield* Effect.promise(() => Bun.sleep(300))
        const before = authExecs("status").length
        yield* drain(yield* session("ses_claude_auth_failed", "claude", "haiku", DIR))
        expect(programs()).toContain("claude")
        expect(yield* until(statusReads, (count) => count > before)).toBeGreaterThan(before)
      }),
    30_000,
  )
})
