import { describe, expect, test } from "bun:test"
import { LanguageModel, LLMClient, type LLMRequest } from "@opencode/ai/effect"
import { OpenAIChat } from "@opencode/ai/protocols/openai-chat"
import { TestLLM } from "@opencode/ai/testing"
import { Database } from "@opencode/core/database/database"
import { Bus } from "@opencode/core/bus"
import { AppNodeBuilder } from "@opencode/core/effect/app-node-builder"
import { LayerNodePlatform } from "@opencode/core/effect/app-node-platform"
import { Form } from "@opencode/core/form"
import { Job } from "@opencode/core/job"
import { Integration } from "@opencode/core/integration"
import { Permission } from "@opencode/core/permission"
import { Agent } from "@opencode/core/agent"
import { Config } from "@opencode/core/config"
import { Model, ID as ModelIDs } from "@opencode/core/model"
import { Provider } from "@opencode/core/provider"
import { Location } from "@opencode/core/location"
import { AbsolutePath } from "@opencode/core/schema"
import { Plugin } from "@opencode/core/plugin"
import { PluginHooks } from "@opencode/core/plugin/hooks"
import { PluginSupervisor } from "@opencode/core/plugin/supervisor"
import { Project } from "@opencode/core/project"
import { ProjectTable } from "@opencode/core/project/sql"
import { EventTable } from "@opencode/core/event/sql"
import { Session } from "@opencode/core/session"
import { Snapshot } from "@opencode/core/snapshot"
import { SessionCompaction } from "@opencode/core/session/compaction"
import { SessionEvent } from "@opencode/core/session/event"
import { SessionInbox } from "@opencode/core/session/inbox"
import { SessionModelTransport } from "@opencode/core/session/model-transport"
import { SessionProjector } from "@opencode/core/session/projector"
import { SessionRunCoordinator } from "@opencode/core/session/run-coordinator"
import { SessionRunner } from "@opencode/core/session/runner/index"
import { SessionRunnerLLM } from "@opencode/core/session/runner/llm"
import { SessionRunnerModel } from "@opencode/core/session/runner/model"
import { InstructionEntry } from "@opencode/core/session/instruction-entry"
import { SessionStore } from "@opencode/core/session/store"
import { SessionTable } from "@opencode/core/session/sql"
import { Instructions } from "@opencode/core/instructions/index"
import { InstructionBuiltIns } from "@opencode/core/instructions/builtins"
import { InstructionDiscovery } from "@opencode/core/instruction-discovery"
import { SkillInstructions } from "@opencode/core/skill/instructions"
import { ReferenceInstructions } from "@opencode/core/reference/instructions"
import { McpInstructions } from "@opencode/core/mcp/instructions"
import { Tool } from "@opencode/core/tool"
import { ConfigCompaction } from "@opencode/schema/config/compaction"
import { Document, Info } from "@opencode/schema/config"
import { makeLocationNode } from "@opencode/util/effect/app-node"
import { LayerNode } from "@opencode/util/effect/layer-node"
import { Cause, Context, Deferred, Effect, Exit, Fiber, Layer, Schema, Stream } from "effect"
import { and, asc, eq } from "drizzle-orm"
import { testEffect } from "../../core/test/lib/effect"
import { promptLocationNode } from "../../core/test/fixture/prompt-location"
import { agentHost, modelHost, host, noProviders } from "../../core/test/plugin/host"
import { Job as JobSchema } from "@opencode/schema/job"
import { Shell } from "@opencode/schema/shell"
import { Adapter, Calls, Keys, Spawn } from "../src/adapter"
import { HarnessApi } from "../src/api"
import { Harness, type Handle } from "../src/harness"

const sessionID = Session.ID.make("ses_split_test")
const model = LanguageModel.make({ id: "fake-model", provider: "fake", route: OpenAIChat.route })
const emptyCodeMode = ""
const KEY = "stored-key-1234"

// ---------------------------------------------------------------------------------------------------
// Recorders shared by both sides of the fixture
// ---------------------------------------------------------------------------------------------------

type SpawnedHarness = {
  readonly env: Record<string, string>
  readonly sent: HarnessApi.Message[]
  readonly received: HarnessApi.Message[]
  readonly exited: Deferred.Deferred<number>
  readonly harness: Handle
  /** The harness end of the in-process channel; closing it is the harness process exiting. */
  readonly channel: HarnessApi.Channel
}

type CallRecord = { readonly service: string; readonly method: string; readonly args: readonly unknown[] }
type CallHandler = (args: readonly unknown[]) => Effect.Effect<unknown, unknown>

class Recorders extends Context.Service<
  Recorders,
  {
    readonly requests: LLMRequest[]
    readonly executions: string[]
    readonly authLog: string[]
    readonly calls: CallRecord[]
    readonly handlers: Map<string, CallHandler>
    readonly spawns: SpawnedHarness[]
    /** Messages the adapter-side tap withholds from the harness until released. */
    readonly hold: { inbox?: Deferred.Deferred<void> }
    readonly observed: { renamedSeen?: Deferred.Deferred<void>; titleAgent?: boolean }
    callsLayer?: Layer.Layer<Calls.Service>
    sharedBus?: Context.Service.Shape<typeof Bus.Service>
    readonly harnessOptions: { replacements: LayerNode.Replacements; nodes: readonly LayerNode.Graph<never, unknown>[] }
  }
>()("test/Recorders") {}

const fakeSystemKey = Instructions.Key.make("test/context")

/** Replacements shared by the interface-side stock graph and the harness graph. */
const commonReplacements = (
  recorders: Context.Service.Shape<typeof Recorders>,
  withTools: boolean,
  testLLM: Layer.Layer<TestLLM.Test | LLMClient.Service>,
) => {
  const modelTransport = Layer.succeed(
    SessionModelTransport.Service,
    SessionModelTransport.Service.of({
      bind: () => ({ execute: () => Effect.die("Unexpected WebSocket execution") }),
      close: () => Effect.void,
      closeAll: Effect.void,
    }),
  )
  const models = Layer.mock(SessionRunnerModel.Service)({
    select: (session) =>
      Effect.succeed({
        info: Model.Info.default(Provider.ID.make(model.provider), ModelIDs.make(model.id)),
        variant: session.model?.variant,
      }),
    resolve: (session) =>
      Effect.succeed(
        SessionRunnerModel.resolved(model, {
          capabilities: { tools: true, input: ["text", "image"], output: ["text"] },
          cost: [],
          limit: { context: 200_000, output: 32_000 },
          variant: session.model?.variant,
          compaction: undefined,
        }),
      ),
  })
  const systemContext = Layer.mock(InstructionBuiltIns.Service, {
    load: () =>
      Effect.sync(() =>
        Instructions.make({
          key: fakeSystemKey,
          codec: Schema.toCodecJson(Schema.String),
          read: Effect.succeed("Initial context"),
          render: { initial: String, changed: (_p, c) => c, removed: () => "removed" },
        }),
      ),
  })
  const tools = Layer.effectDiscard(
    Effect.gen(function* () {
      const registry = yield* Tool.Service
      const permission = yield* Permission.Service
      const integration = yield* Integration.Service
      const graphBus = yield* Bus.Service
      yield* registry.transform((editor) => {
        editor.add({
          name: "echo",
          description: "Echo text",
          input: Schema.Struct({ text: Schema.String }),
          output: Schema.Struct({ text: Schema.String }),
          options: { codemode: false },
          execute: ({ text }) =>
            Effect.sync(() => {
              recorders.executions.push(text)
              return { output: { text }, content: text }
            }),
        })
        editor.add({
          name: "guarded",
          description: "Runs only after the permission is granted",
          input: Schema.Struct({}),
          output: Schema.Struct({}),
          options: { codemode: false },
          execute: () =>
            permission
              .assert({ sessionID, permission: "guarded", resources: ["*"] } as never)
              .pipe(
                Effect.orDie,
                Effect.andThen(Effect.sync(() => void recorders.executions.push("guarded ran"))),
                Effect.as({ output: {}, content: "granted" }),
              ),
        })
        editor.add({
          name: "shell_events",
          description: "Publishes the ephemeral shell and job events a shell tool emits",
          input: Schema.Struct({}),
          output: Schema.Struct({}),
          options: { codemode: false },
          execute: () =>
            Effect.gen(function* () {
              // The stock graph builds its runner side apart from the interface bus; the test hands that bus in.
              const bus = recorders.sharedBus ?? graphBus
              const info = {
                id: Shell.ID.make("sh_test"),
                status: "running" as const,
                command: "true",
                cwd: "/project",
                shell: "sh",
                file: "/tmp/sh_test",
                metadata: {},
                time: { started: 1 },
              }
              const job = (status: "running" | "completed") => ({
                kind: "shell" as const,
                id: "job_test",
                sessionID,
                status,
                time: { started: 1 },
                shellID: "sh_test",
                command: "true",
              })
              yield* bus.publish(Shell.Event.Created, { info })
              yield* bus.publish(JobSchema.Event.Updated, { info: job("running") })
              yield* bus.publish(Shell.Event.Exited, { id: info.id, exit: 0, status: "exited" })
              yield* bus.publish(JobSchema.Event.Updated, { info: job("completed") })
              return { output: {}, content: "done" }
            }).pipe(Effect.orDie),
        })
        editor.add({
          name: "auth_probe",
          description: "Resolves the anthropic connection and records the credential it received",
          input: Schema.Struct({ integration: Schema.optional(Schema.String) }),
          output: Schema.Struct({}),
          options: { codemode: false },
          execute: ({ integration: integrationID = "anthropic" }) =>
            integration.connection
              .active(integrationID as never)
              .pipe(
                Effect.flatMap((connection) => (connection ? integration.connection.resolve(connection) : Effect.succeed(undefined))),
                Effect.orDie,
                Effect.tap((value) =>
                  Effect.sync(() => {
                    const credential = value as { key?: string; access?: string } | undefined
                    recorders.authLog.push(credential?.key ?? credential?.access ?? "none")
                  }),
                ),
                Effect.as({ output: {}, content: "probed" }),
              ),
        })
      })
    }),
  )
  const toolNode = makeLocationNode({
    name: "test/split-tools",
    layer: tools,
    deps: [Tool.node, Permission.node, Integration.node, Bus.node],
  })
  const replacements: LayerNode.Replacements = [
    Snapshot.node.replace(Snapshot.noopLayer),
    LayerNodePlatform.llmClient.replace(testLLM),
    SessionRunnerModel.node.replace(models),
    InstructionBuiltIns.node.replace(systemContext),
    InstructionDiscovery.node.replace(
      Layer.mock(InstructionDiscovery.Service, {
        project: true,
        global: true,
        claude: true,
        load: () => Effect.succeed(Instructions.empty),
      }),
    ),
    Location.node.replace(Location.boundNode({ directory: AbsolutePath.make("/project") })),
    SkillInstructions.node.replace(
      Layer.mock(SkillInstructions.Service, { load: () => Effect.succeed(Instructions.empty) }),
    ),
    ReferenceInstructions.node.replace(
      Layer.mock(ReferenceInstructions.Service, { load: () => Effect.succeed(Instructions.empty) }),
    ),
    McpInstructions.node.replace(Layer.mock(McpInstructions.Service, { load: () => Effect.succeed(Instructions.empty) })),
    Config.node.replace(
      Config.testLayer([
        new Document({
          type: "document",
          info: new Info({
            compaction: new ConfigCompaction.Info({ buffer: 3_000, keep: new ConfigCompaction.Keep({ tokens: 1_000 }) }),
          }),
        }),
      ]),
    ),
    PluginSupervisor.node.replace(Layer.empty),
    Plugin.node.replace(Layer.mock(Plugin.Service, { awaitActivation: Effect.void })),
    SessionModelTransport.node.replace(modelTransport),
    Model.node.replace(
      Layer.mock(Model.Service, {
        get: () => Effect.undefined,
        all: () => Effect.succeed([]),
        available: () => Effect.succeed([]),
        default: () => Effect.undefined,
        small: () => Effect.undefined,
      }),
    ),
  ]
  return { replacements, toolNode: withTools ? [toolNode] : [] }
}

/** The interface-side graph plus a coordinator whose settled hook publishes the terminal event. */
const makeFixture = (kind: "stock" | "split") =>
  Layer.unwrap(
    Effect.sync(() => {
      const recorders: Context.Service.Shape<typeof Recorders> = {
        requests: [],
        executions: [],
        authLog: [],
        calls: [],
        handlers: new Map<string, CallHandler>([
          ["Mcp.tools", () => Effect.succeed([])],
          ["Mcp.prompts", () => Effect.succeed([])],
          ["Integration.list", () => Effect.succeed([])],
        ]),
        spawns: [],
        hold: {},
        observed: {},
        harnessOptions: { replacements: [], nodes: [] },
      }
      // One TestLLM instance serves the harness graph and the test, so scripts pushed here reach the harness.
      const llmContext = Effect.runSync(
        Layer.build(
          TestLLM.testLayer({
            fallback: [],
            transformRequest: (request) => {
              const transformed = {
                ...request,
                system: request.system.map((part) => ({ ...part, text: part.text.replace(emptyCodeMode, "") })),
                tools: request.tools.filter((tool) => tool.name !== "execute"),
              }
              recorders.requests.push(transformed)
              return transformed
            },
          }),
        ).pipe(Effect.scoped),
      )
      const llmLayer = Layer.succeedContext(llmContext)
      const harnessSide = commonReplacements(recorders, true, llmLayer)
      const interfaceSide = commonReplacements(recorders, false, llmLayer)
      recorders.harnessOptions.replacements = harnessSide.replacements
      recorders.harnessOptions.nodes = harnessSide.toolNode as never

      const calls = Layer.succeed(
        Calls.Service,
        Calls.Service.of({
          call: (service, method, args) =>
            Effect.suspend(() => {
              recorders.calls.push({ service, method, args })
              const handler = recorders.handlers.get(`${service}.${method}`)
              return handler ? handler(args) : Effect.succeed({ via: service })
            }),
        }),
      )
      recorders.callsLayer = calls
      const keys = Layer.succeed(
        Keys.Service,
        Keys.Service.of({ resolve: Effect.succeed({ anthropic: KEY }) }),
      )
      const spawn = Layer.succeed(
        Spawn.Service,
        Spawn.Service.of({
            spawn: (input) =>
              Effect.gen(function* () {
                const duplex = HarnessApi.duplex()
                const exited = yield* Deferred.make<number>()
                const sent: HarnessApi.Message[] = []
                const received: HarnessApi.Message[] = []
                const tapped = HarnessApi.tap(duplex.adapter, {
                  sent: (message) => {
                    sent.push(message)
                    if (
                      message.type === "inbox" &&
                      message.event.definition.startsWith(SessionEvent.InboxCancelled.type) &&
                      recorders.hold.inbox
                    )
                      return Deferred.await(recorders.hold.inbox)
                    return Effect.void
                  },
                  received: (message) => {
                    received.push(message)
                    if (
                      message.type === "event" &&
                      message.definition.startsWith(SessionEvent.Renamed.type) &&
                      recorders.observed.renamedSeen
                    )
                      return Deferred.succeed(recorders.observed.renamedSeen, undefined).pipe(Effect.asVoid)
                    return Effect.void
                  },
                })
                const harness = yield* Harness.start(duplex.harness, {
                  keys: JSON.parse(input.env[Adapter.KEYS_ENV] ?? "{}"),
                  replacements: harnessSide.replacements,
                  nodes: harnessSide.toolNode as never,
                  onExit: (code) => Deferred.succeed(exited, code).pipe(Effect.asVoid),
                })
                yield* harness.run(
                  Effect.gen(function* () {
                    const agents = yield* Agent.Service
                    yield* agents.transform((editor) => {
                      editor.update(Agent.ID.make("build"), (agent) => {
                        agent.mode = "primary"
                      })
                      if (recorders.observed.titleAgent)
                        editor.update(Agent.ID.make("title"), (agent) => {
                          agent.mode = "primary"
                          agent.hidden = true
                          agent.system = "Generate a title."
                        })
                    })
                  }),
                )
                const record: SpawnedHarness = { env: input.env, sent, received, exited, harness, channel: duplex.harness }
                recorders.spawns.push(record)
                return tapped
              }),
        }),
      )

      const runnerNode =
        kind === "split"
          ? [
              Spawn.node.replace(spawn),
              Keys.node.replace(keys),
              Calls.node.replace(calls),
              SessionRunnerLLM.node.replace(Adapter.node),
            ]
          : []
      const runnerLayer = AppNodeBuilder.build(
        kind === "stock" ? LayerNode.group([SessionRunnerLLM.node, ...harnessSide.toolNode]) : SessionRunnerLLM.node,
        [
        ...interfaceSide.replacements,
        ...runnerNode,
        ],
      )

      const execution = Layer.effect(
        SessionExecutionService,
        Effect.gen(function* () {
          const runner = yield* SessionRunner.Service
          const bus = yield* Bus.Service
          const drain = (
            id: Session.ID,
            force: boolean,
            continuation?: SessionRunner.Continuation,
            promotable?: SessionInbox.Promotable,
            interruption?: () => "user" | "shutdown" | undefined,
          ): Effect.Effect<void, SessionRunner.RunError> =>
            runner
              .drain({ sessionID: id, force, continuation, promotable, interruption })
              .pipe(
                Effect.flatMap((result) =>
                  result._tag === "Complete" ? Effect.void : drain(id, false, result.continuation, promotable, interruption),
                ),
              )
          let coordinator: SessionRunCoordinator.Coordinator<Session.ID, SessionRunner.RunError, "user" | "shutdown">
          coordinator = yield* SessionRunCoordinator.make<Session.ID, SessionRunner.RunError, "user" | "shutdown">({
            drain: (id, force, promotable) => drain(id, force, undefined, promotable, () => coordinator.interruption(id)),
            settled: (id, exit, reason) =>
              Exit.isSuccess(exit)
                ? bus.publish(SessionEvent.Execution.Succeeded, { sessionID: id }).pipe(Effect.asVoid)
                : bus
                    .publish(SessionEvent.Execution.Interrupted, { sessionID: id, reason: reason ?? "shutdown" })
                    .pipe(Effect.asVoid),
          })
          return SessionExecutionService.of({
            active: coordinator.active,
            isActive: coordinator.isActive,
            resume: coordinator.run,
            wake: coordinator.wake,
            interrupt: (id) => coordinator.interrupt(id, "user"),
            awaitIdle: coordinator.awaitIdle,
          })
        }),
      ).pipe(Layer.provide(runnerLayer), Layer.orDie)

      const graph = AppNodeBuilder.build(
        LayerNode.group([
          Database.node,
          Bus.node,
          Form.node,
          SessionProjector.node,
          SessionStore.node,
          SessionInbox.node,
          Agent.node,
          Model.node,
          Tool.node,
          PluginHooks.node,
          Job.node,
          SessionRunnerModel.node,
          InstructionBuiltIns.node,
          InstructionDiscovery.node,
          InstructionEntry.node,
          SkillInstructions.node,
          ReferenceInstructions.node,
          Config.node,
          Snapshot.node,
          SessionCompaction.node,
          LayerNodePlatform.llmClient,
          SessionRunnerLLM.node,
          Session.node,
        ]),
        [
          ...interfaceSide.replacements,
          ...runnerNode,
          Bus.node.replace(Bus.configured({ persist: true })),
          LocationServiceMapNode,
          SessionExecutionNode.replace(execution),
        ],
      )
      return graph.pipe(
        Layer.provideMerge(Layer.succeed(Recorders, recorders)),
        Layer.provideMerge(llmLayer),
        Layer.provideMerge(Layer.succeed(SessionRunnerKind, kind)),
      )
    }),
  )

// The execution service and its node are the stock ones; named here so the fixture reads like session-runner.test.ts.
import { SessionExecution } from "@opencode/core/session/execution"
import { LocationServiceMap } from "@opencode/core/location-service-map"
const SessionExecutionService = SessionExecution.Service
const SessionExecutionNode = SessionExecution.node
const LocationServiceMapNode = LocationServiceMap.node.replace(promptLocationNode)
class SessionRunnerKind extends Context.Service<SessionRunnerKind, "stock" | "split">()("test/SessionRunnerKind") {}

// ---------------------------------------------------------------------------------------------------
// Scenario plumbing
// ---------------------------------------------------------------------------------------------------

const setup = Effect.gen(function* () {
  const { db } = yield* Database.Service
  const bus = yield* Bus.Service
  const sessionInbox = yield* SessionInbox.Service
  const agents = yield* Agent.Service
  const models = yield* Model.Service
  const hooks = yield* PluginHooks.Service
  host({
    agent: agentHost(agents),
    model: modelHost(models),
    provider: noProviders,
    session: { hook: (name, callback) => hooks.register("session", name, callback) },
  })
  yield* agents.transform((editor) =>
    editor.update(Agent.ID.make("build"), (agent) => {
      agent.mode = "primary"
    }),
  )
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
      directory: "/project",
      title: "test",
      version: "test",
    })
    .onConflictDoNothing()
    .run()
    .pipe(Effect.orDie)
  const recorders = yield* Recorders
  const session = yield* Session.Service
  const llm = yield* TestLLM.Test
  const admit = (text: string, delivery?: SessionInbox.Delivery) =>
    session.prompt({ sessionID, text, delivery, resume: false } as never)
  return Object.assign(recorders, {
    db,
    bus,
    sessionInbox,
    session,
    llm,
    agents,
    admit,
    resume: session.resume(sessionID),
    spawned: () => recorders.spawns[recorders.spawns.length - 1]!,
    sentTypes: (spawned: SpawnedHarness) => spawned.sent.map((message) => message.type),
  })
})

type Scenario = Effect.Success<typeof setup>
const splitIt = testEffect(makeFixture("split"))
const scenario = (name: string, body: (s: Scenario) => Effect.Effect<void, unknown, never>, timeout = 60_000) =>
  splitIt.effect(
    name,
    Effect.gen(function* () {
      return yield* body(yield* setup)
    }) as never,
    timeout,
  )

const prepareTitleGeneration = Effect.gen(function* () {
  const agents = yield* Agent.Service
  const { db } = yield* Database.Service
  yield* db.update(SessionTable).set({ title: null }).where(eq(SessionTable.id, sessionID)).run().pipe(Effect.orDie)
  yield* agents.transform((editor) =>
    editor.update(Agent.ID.make("title"), (agent) => {
      agent.mode = "primary"
      agent.hidden = true
      agent.system = "Generate a title."
    }),
  )
})

const recordedEvents = (id: Session.ID) =>
  Effect.gen(function* () {
    const { db } = yield* Database.Service
    return yield* db
      .select({ type: EventTable.type, data: EventTable.data })
      .from(EventTable)
      .where(eq(EventTable.aggregate_id, id))
      .orderBy(asc(EventTable.seq))
      .all()
      .pipe(Effect.orDie)
  })

/** Normalized interface-side rows: ids by first appearance, time fields dropped, as behaviour/events.ts does. */
const normalizedRows = Effect.gen(function* () {
  const { db } = yield* Database.Service
  const { SessionMessageTable, SessionPartTable } = yield* Effect.promise(() => import("@opencode/core/session/sql"))
  const rows = {
    session: yield* db.select().from(SessionTable).where(eq(SessionTable.id, sessionID)).all().pipe(Effect.orDie),
    messages: yield* db
      .select()
      .from(SessionMessageTable)
      .where(eq(SessionMessageTable.session_id, sessionID))
      .orderBy(asc(SessionMessageTable.seq))
      .all()
      .pipe(Effect.orDie),
    parts: yield* db
      .select()
      .from(SessionPartTable)
      .where(eq(SessionPartTable.session_id, sessionID))
      .all()
      .pipe(Effect.orDie),
    events: yield* recordedEvents(sessionID),
  }
  const ids = new Map<string, string>()
  const idPattern = /^[a-z]{3}_[A-Za-z0-9]+$/
  const walk = (value: unknown, key?: string): unknown => {
    if (typeof value === "string" && idPattern.test(value) && value !== sessionID) {
      if (!ids.has(value)) ids.set(value, `id#${ids.size}`)
      return ids.get(value)
    }
    if (Array.isArray(value)) return value.map((item) => walk(item))
    if (value && typeof value === "object")
      return Object.fromEntries(
        Object.entries(value)
          .filter(([name]) => name !== "time" && !name.startsWith("time_") && name !== "created" && name !== "updated")
          .map(([name, item]) => [name, walk(item, name)]),
      )
    void key
    return value
  }
  return walk(rows)
})

const turnScript = () => TestLLM.text("Scripted answer", "text-scripted")

// ---------------------------------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------------------------------

describe("opencode harness adapter", () => {
  scenario("the host graph runs the adapter, not SessionRunnerLLM", (s) =>
    Effect.gen(function* () {
      const runner = yield* SessionRunner.Service
      expect(Adapter.isAdapter(runner)).toBe(true)
      expect(s.spawns).toHaveLength(0)
      yield* s.llm.push(turnScript())
      yield* s.admit("hello")
      yield* s.resume
      expect(s.spawns).toHaveLength(1)
      // Only the harness graph runs a turn in split mode, so the model request came from it.
      expect(s.requests.length).toBeGreaterThan(0)
    }),
  )

  scenario("the harness graph has no interface-layer Database", (s) =>
    Effect.gen(function* () {
      yield* s.llm.push(turnScript())
      yield* s.admit("hello")
      yield* s.resume
      const harness = s.spawned().harness
      expect(harness.databaseLocation).toBe(":memory:")
      expect(harness.database).not.toBe(s.db)
      expect(harness.hasService("Database")).toBe(true)
      expect(harness.hasInterfaceDatabase()).toBe(false)
    }),
  )

  scenario("a drain carries the session aggregate", (s) =>
    Effect.gen(function* () {
      yield* s.llm.push(turnScript(), turnScript())
      yield* s.admit("first prompt")
      yield* s.resume
      yield* s.admit("second prompt")
      yield* s.resume
      const drains = s.spawns.flatMap((spawned) => spawned.sent).filter((message) => message.type === "drain")
      expect(drains.length).toBeGreaterThanOrEqual(2)
      const second = drains[drains.length - 1]!
      if (second.type !== "drain") throw new Error("unreachable")
      expect(second.sessionID).toBe(sessionID)
      expect(second.seed.session.id).toBe(sessionID)
      expect(JSON.stringify(second.seed.messages)).toContain("first prompt")
      expect(JSON.stringify([...second.seed.messages, ...second.seed.parts])).toContain("Scripted answer")
      expect(JSON.stringify(second.seed.inbox)).toContain("second prompt")
      expect(second.seed.instructionState).toBeDefined()
      expect(second.seed.instructionBlobs.length).toBeGreaterThan(0)
      expect(second.seed.eventSequence?.seq).toBeGreaterThan(0)
      expect(Object.keys(second.seed).sort()).toEqual(
        [
          "eventSequence",
          "inbox",
          "instructionBlobs",
          "instructionEntries",
          "instructionState",
          "messages",
          "parts",
          "session",
        ].sort(),
      )
    }),
  )

  scenario("a session whose location carries a workspace runs its turn in the harness", (s) =>
    Effect.gen(function* () {
      yield* s.db
        .update(SessionTable)
        .set({ workspace_id: "wrk_runner_test" as never })
        .where(eq(SessionTable.id, sessionID))
        .run()
        .pipe(Effect.orDie)
      yield* s.llm.push(turnScript())
      yield* s.admit("hello")
      yield* s.resume
      expect(s.requests.length).toBeGreaterThan(0)
      expect(JSON.stringify(yield* normalizedRows)).toContain("Scripted answer")
    }),
  )

  splitIt.effect(
    "a turn's rows are written by interface-layer projectors",
    Effect.gen(function* () {
      const run = (kind: "stock" | "split") =>
        Effect.gen(function* () {
          const s = yield* setup
          yield* s.llm.push(turnScript())
          yield* s.admit("same prompt")
          yield* s.resume
          return yield* normalizedRows
        }).pipe(Effect.provide(Layer.fresh(makeFixture(kind))), Effect.scoped)
      const stock = yield* run("stock")
      const split = yield* run("split")
      expect(split).toEqual(stock)
    }) as never,
    60_000,
  )

  splitIt.effect(
    "a turn publishes the same interface-bus event types as the stock runner",
    Effect.gen(function* () {
      const run = (kind: "stock" | "split") =>
        Effect.gen(function* () {
          const s = yield* setup
          const seen: string[] = []
          const located: string[] = []
          if (kind === "stock") s.sharedBus = s.bus
          yield* s.bus.listen((event) =>
            Effect.sync(() => {
              seen.push(event.type)
              located.push(`${event.type}:${event.location ? "located" : "global"}`)
            }),
          )
          yield* s.llm.push(TestLLM.toolCall("call-shell", "shell_events", {}), TestLLM.text("Done", "text-done"))
          yield* s.admit("run the shell tool")
          yield* s.resume
          return { seen, located }
        }).pipe(Effect.provide(Layer.fresh(makeFixture(kind))), Effect.scoped)
      const stockRun = yield* run("stock")
      const splitRun = yield* run("split")
      const stock = stockRun.seen
      const split = splitRun.seen
      expect(stock).toContain("shell.created")
      expect(stock).toContain("shell.exited")
      expect(stock).toContain("experimental.job.updated")
      expect(split.filter((type) => type === "session.usage.updated")).toHaveLength(
        stock.filter((type) => type === "session.usage.updated").length,
      )
      expect(split).toEqual(stock)
      expect(splitRun.located).toEqual(stockRun.located)
    }) as never,
    60_000,
  )

  scenario("a permission ask resolves from a reply", (s) =>
    Effect.gen(function* () {
      const asked = yield* Deferred.make<void>()
      const reply = yield* Deferred.make<void>()
      s.handlers.set("Permission.assert", () =>
        Deferred.succeed(asked, undefined).pipe(Effect.andThen(Deferred.await(reply)), Effect.as(undefined)),
      )
      yield* s.llm.push(TestLLM.toolCall("call-guarded", "guarded", {}), TestLLM.text("Done", "text-done"))
      yield* s.admit("use the guarded tool")
      const run = yield* s.resume.pipe(Effect.forkChild)
      yield* Deferred.await(asked).pipe(Effect.timeout("10 seconds"))
      // The harness's tool is blocked on the interface-side answer, not on a local decision.
      expect(s.executions).toEqual([])
      expect(s.calls.map((call) => `${call.service}.${call.method}`)).toContain("Permission.assert")
      yield* Deferred.succeed(reply, undefined)
      yield* Fiber.join(run)
      expect(s.executions).toEqual(["guarded ran"])
    }),
  )

  scenario("the process entry answers a drain over pipes", (s) =>
    Effect.gen(function* () {
      yield* s.llm.push(turnScript())
      yield* s.admit("first prompt")
      yield* s.resume
      const first = s.spawns[0]!.sent.find((message) => message.type === "drain")!
      if (first.type !== "drain") throw new Error("unreachable")
      const real = yield* Spawn.Service.pipe(Effect.provide(Spawn.layer))
      const channel = yield* real.spawn({
        env: { [Adapter.KEYS_ENV]: "{}", [Adapter.DIRECTORY_ENV]: process.env.TEMP ?? "/tmp" },
      })
      const answered = yield* Deferred.make<HarnessApi.Message>()
      const calls = yield* Calls.Service.pipe(Effect.provide(s.callsLayer!))
      yield* channel.incoming.pipe(
        Stream.runForEach((message) => {
          if (message.type === "drained") return Deferred.succeed(answered, message).pipe(Effect.asVoid)
          if (message.type !== "call") return Effect.void
          return calls.call(message.service, message.method, message.args).pipe(
            Effect.matchEffect({
              onSuccess: (value) => channel.send({ type: "reply", id: message.id, ok: true, value }),
              onFailure: (error) =>
                channel.send({ type: "reply", id: message.id, ok: false, error: HarnessApi.encodeError(error) }),
            }),
          )
        }),
        Effect.forkScoped,
      )
      yield* channel.send(first)
      const message = yield* Deferred.await(answered)
      // The child ran its own graph: whatever it answers, it must not be a startup defect.
      expect(JSON.stringify(message)).not.toContain("is not a function")
      expect(JSON.stringify(message)).not.toContain("Agent not found")
      yield* channel.send({ type: "shutdown" })
    }),
    120_000,
  )

  scenario("a cancel mid-turn ends interrupted", (s) =>
    Effect.gen(function* () {
      yield* s.llm.push(Stream.never)
      yield* s.admit("never finishes")
      const gate = yield* s.llm.gate()
      const run = yield* s.resume.pipe(Effect.forkChild)
      yield* gate.started
      yield* s.session.interrupt(sessionID)
      yield* gate.release
      const exit = yield* Fiber.await(run)
      expect(Exit.isFailure(exit) && Cause.hasInterruptsOnly(exit.cause)).toBe(true)
      const spawned = s.spawned()
      const cancel = spawned.sent.find((message) => message.type === "cancel")
      expect(cancel).toBeDefined()
      expect(cancel && cancel.type === "cancel" ? cancel.reason : undefined).toBe("user")
      const drained = spawned.received.filter((message) => message.type === "drained")
      expect(drained).toHaveLength(1)
      const types = (yield* recordedEvents(sessionID)).map((event) => event.type)
      expect(types.some((type) => type.startsWith(SessionEvent.Execution.Interrupted.type))).toBe(true)
    }),
  )

  // Runs outside the scenario fixture: while the bug stands the drain never settles, and the fixture's teardown would wait on it.
  test(
    "a harness that exits mid-drain fails the drain",
    async () => {
      const first = Promise.withResolvers<Exit.Exit<void, unknown> | undefined>()
      const second = Promise.withResolvers<number>()
      const program = Effect.gen(function* () {
        const s = yield* setup
        const started = yield* Deferred.make<void>()
        const release = yield* Deferred.make<void>()
        yield* s.llm.push(
          Stream.unwrap(
            Deferred.succeed(started, undefined).pipe(
              Effect.andThen(Deferred.await(release)),
              Effect.as(Stream.fromIterable(TestLLM.text("Done", "text-late"))),
            ),
          ),
          turnScript(),
        )
        yield* s.admit("the harness dies mid-turn")
        const run = yield* s.resume.pipe(Effect.forkChild)
        yield* Deferred.await(started)
        yield* s.spawned().channel.close
        yield* Effect.promise(() => new Promise<void>((resolve) => setTimeout(resolve, 3_000)))
        first.resolve(run.pollUnsafe() as Exit.Exit<void, unknown> | undefined)
        yield* Deferred.succeed(release, undefined)
        yield* Fiber.await(run)
        yield* s.admit("after the crash")
        yield* s.resume
        second.resolve(s.spawns.length)
      }).pipe(Effect.provide(Layer.fresh(makeFixture("split"))), Effect.scoped)
      Effect.runFork(program as Effect.Effect<void>)
      const exit = await first.promise
      expect(exit).toBeDefined()
      expect(exit !== undefined && Exit.isFailure(exit) && !Cause.hasInterruptsOnly(exit.cause)).toBe(true)
      expect(await Promise.race([second.promise, new Promise<number>((resolve) => setTimeout(() => resolve(-1), 20_000))])).toBe(2)
    },
    60_000,
  )

  scenario("the harness is shut down when the session settles", (s) =>
    Effect.gen(function* () {
      yield* s.llm.push(turnScript(), turnScript())
      yield* s.admit("first")
      yield* s.resume
      const first = s.spawned()
      expect(yield* Deferred.await(first.exited).pipe(Effect.timeout("10 seconds"))).toBe(0)
      expect(s.sentTypes(first)).toContain("shutdown")
      // The next busy period starts a fresh harness.
      yield* s.admit("second")
      yield* s.resume
      expect(s.spawns).toHaveLength(2)
    }),
  )

  scenario("keys reach the harness at start", (s) =>
    Effect.gen(function* () {
      yield* s.llm.push(TestLLM.toolCall("call-auth", "auth_probe", {}), TestLLM.text("Done", "text-done"))
      yield* s.admit("probe the key")
      yield* s.resume
      const spawned = s.spawned()
      expect(JSON.parse(spawned.env[Adapter.KEYS_ENV]!)).toEqual({ anthropic: KEY })
      expect(s.authLog).toEqual([KEY])
      // The key was answered inside the harness, not fetched over the harness API.
      expect(s.calls.filter((call) => call.service === "Integration")).toEqual([])
    }),
  )

  scenario("an OAuth token is resolved interface-side on request", (s) =>
    Effect.gen(function* () {
      let issued = 0
      s.handlers.set("Integration.connection.active", () => Effect.succeed({ type: "credential", id: "oauth-1" }))
      s.handlers.set("Integration.connection.resolve", () =>
        Effect.sync(() => ({ type: "oauth", access: `tok-${++issued}` })),
      )
      // Keys cover anthropic by key; the probe targets an OAuth-only integration instead.
      yield* s.llm.push(
        TestLLM.toolCall("call-oauth-1", "auth_probe", { integration: "oauth-only" }),
        TestLLM.toolCall("call-oauth-2", "auth_probe", { integration: "oauth-only" }),
        TestLLM.text("Done", "text-done"),
      )
      yield* s.admit("probe the token twice")
      yield* s.resume
      const spawned = s.spawned()
      expect(spawned.env[Adapter.KEYS_ENV]).not.toContain("tok-")
      expect(s.authLog).toEqual(["tok-1", "tok-2"])
      expect(s.calls.filter((call) => call.service === "Integration" && call.method === "connection.resolve")).toHaveLength(2)
    }),
  )

  scenario("each proxied service call reaches the interface-layer service", (s) =>
    Effect.gen(function* () {
      const duplex = HarnessApi.duplex()
      const harness = yield* Harness.start(duplex.harness, {
        keys: {},
        replacements: s.harnessOptions.replacements,
        nodes: s.harnessOptions.nodes as never,
      })
      yield* Adapter.dispatch(duplex.adapter).pipe(Effect.provide(s.callsLayer!))
      for (const name of ["Form", "Mcp", "Session", "SessionSearch", "SubagentJob", "Automation"] as const) {
        s.calls.length = 0
        s.handlers.set(`${name}.probe`, (args) => Effect.succeed({ answered: name, args }))
        const result = yield* harness.proxied[name].probe("arg-1", { n: 2 })
        expect(result).toEqual({ answered: name, args: ["arg-1", { n: 2 }] })
        expect(s.calls.filter((call) => call.method === "probe")).toEqual([{ service: name, method: "probe", args: ["arg-1", { n: 2 }] }])
      }
    }),
  )

  scenario("a steer pushed mid-turn is promoted at the next step", (s) =>
    Effect.gen(function* () {
      yield* s.llm.push(TestLLM.toolCall("call-echo", "echo", { text: "working" }), TestLLM.text("Done", "text-done"))
      yield* s.admit("start the turn")
      const gate = yield* s.llm.gate()
      const run = yield* s.resume.pipe(Effect.forkChild)
      yield* gate.started
      yield* s.admit("steer toward the east", "steer")
      yield* gate.release
      yield* Fiber.join(run)
      const forwarded = s.spawned().sent.filter((message) => message.type === "inbox")
      expect(forwarded.map((message) => (message.type === "inbox" ? message.event.definition : ""))).toContain(
        Bus.versionedType(SessionEvent.InboxEnqueued.type, 1),
      )
      expect(s.requests).toHaveLength(2)
      expect(JSON.stringify(s.requests[0]!.messages)).not.toContain("steer toward the east")
      expect(JSON.stringify(s.requests[1]!.messages)).toContain("steer toward the east")
    }),
  )

  scenario("a rename made mid-turn is not overwritten by the title", (s) =>
    Effect.gen(function* () {
      yield* prepareTitleGeneration
      s.observed.titleAgent = true
      s.observed.renamedSeen = yield* Deferred.make<void>()
      const titleStarted = yield* Deferred.make<void>()
      const releaseTitle = yield* Deferred.make<void>()
      const releaseMain = yield* Deferred.make<void>()
      yield* s.llm.push(
        Stream.unwrap(
          Deferred.succeed(titleStarted, undefined).pipe(
            Effect.andThen(Deferred.await(releaseTitle)),
            Effect.as(Stream.fromIterable(TestLLM.text("Generated title", "text-title"))),
          ),
        ),
        Stream.unwrap(Deferred.await(releaseMain).pipe(Effect.as(Stream.fromIterable(TestLLM.text("Done", "text-main"))))),
      )
      yield* s.admit("name this session")
      const run = yield* s.resume.pipe(Effect.forkChild)
      yield* Deferred.await(titleStarted).pipe(Effect.timeout("10 seconds"))
      yield* s.session.rename({ sessionID, title: "Manual title" })
      yield* Deferred.succeed(releaseTitle, undefined)
      // The harness emitted its Renamed event; the adapter must have dropped it.
      yield* Deferred.await(s.observed.renamedSeen).pipe(Effect.timeout("10 seconds"))
      yield* Effect.yieldNow
      yield* Deferred.succeed(releaseMain, undefined)
      yield* Fiber.join(run)
      expect((yield* s.session.get(sessionID)).title).toBe("Manual title")
      const renames = (yield* recordedEvents(sessionID)).filter((event) =>
        event.type.startsWith(SessionEvent.Renamed.type),
      )
      expect(renames).toHaveLength(1)
    }),
  )

  scenario("an inbox row cancelled while the harness promotes it is a lost race", (s) =>
    Effect.gen(function* () {
      yield* s.llm.push(TestLLM.toolCall("call-echo", "echo", { text: "working" }), TestLLM.text("Done", "text-done"))
      yield* s.admit("start the turn")
      const gate = yield* s.llm.gate()
      const run = yield* s.resume.pipe(Effect.forkChild)
      yield* gate.started
      // Withhold inbox messages from the harness so its view of the row outlives the cancellation.
      s.hold.inbox = yield* Deferred.make<void>()
      const steered = yield* s.admit("steer that is cancelled", "steer")
      yield* s.sessionInbox.cancel({ sessionID, id: steered.id } as never)
      yield* gate.release
      yield* Effect.yieldNow
      yield* Deferred.succeed(s.hold.inbox, undefined)
      const exit = yield* Fiber.await(run)
      // The lost race neither fails the drain nor writes the cancelled row's message on the interface side.
      expect(Exit.isSuccess(exit)).toBe(true)
      const { SessionMessageTable } = yield* Effect.promise(() => import("@opencode/core/session/sql"))
      const rows = yield* s.db
        .select()
        .from(SessionMessageTable)
        .where(and(eq(SessionMessageTable.session_id, sessionID), eq(SessionMessageTable.type, "user")))
        .all()
        .pipe(Effect.orDie)
      expect(JSON.stringify(rows)).not.toContain("steer that is cancelled")
      // Nothing was sent to the harness about that row after the loss.
      const after = s.spawned().sent.filter((message) => message.type === "reply" && message.ok === false)
      expect(after).toEqual([])
    }),
  )
})

