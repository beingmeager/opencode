export * as Harness from "./harness"

import { Agent } from "@opencode/core/agent"
import { Automation } from "@opencode/core/automation"
import { Bus } from "@opencode/core/bus"
import { Config } from "@opencode/core/config"
import { Database } from "@opencode/core/database/database"
import { AppNodeBuilder } from "@opencode/core/effect/app-node-builder"
import { EventSequenceTable } from "@opencode/core/event/sql"
import { Form } from "@opencode/core/form"
import { Integration } from "@opencode/core/integration"
import { Location } from "@opencode/core/location"
import { Mcp } from "@opencode/core/mcp/index"
import { Permission } from "@opencode/core/permission"
import { PluginSupervisor } from "@opencode/core/plugin/supervisor"
import { AbsolutePath } from "@opencode/core/schema"
import { Session } from "@opencode/core/session"
import { SessionEvent } from "@opencode/core/session/event"
import { SessionInbox } from "@opencode/core/session/inbox"
import { SessionProjector } from "@opencode/core/session/projector"
import { SessionRunner } from "@opencode/core/session/runner/index"
import { SessionRunnerLLM } from "@opencode/core/session/runner/llm"
import { SessionSearch } from "@opencode/core/session/search"
import { SessionStore } from "@opencode/core/session/store"
import { SubagentJob } from "@opencode/core/session/subagent-job"
import {
  InstructionBlobTable,
  InstructionEntryTable,
  InstructionStateTable,
  SessionInboxTable,
  SessionMessageTable,
  SessionPartTable,
  SessionTable,
} from "@opencode/core/session/sql"
import { Event } from "@opencode/schema/event"
import { LayerNode } from "@opencode/util/effect/layer-node"
import { Cause, Context, Deferred, Effect, Exit, Fiber, Layer, Queue, Schema, Stream } from "effect"
import { HarnessApi } from "./api"

export interface StartOptions {
  /** Provider keys by integration ID, answered locally instead of over the harness API. */
  readonly keys: Readonly<Record<string, string>>
  readonly replacements: LayerNode.Replacements
  /** Further graph nodes to build alongside the runner. */
  readonly nodes?: readonly LayerNode.Graph<never, unknown>[]
  readonly onExit?: (code: number) => Effect.Effect<void>
}

type Remote = Record<string, any>

export interface Handle {
  readonly database: unknown
  readonly databaseLocation: string
  readonly hasInterfaceDatabase: () => boolean
  readonly hasService: (name: string) => boolean
  /** Runs an effect against the harness graph's services. */
  readonly run: <A, E>(effect: Effect.Effect<A, E, Agent.Service | Bus.Service | Database.Service>) => Effect.Effect<A, E>
  /** Interface-owned services as the harness sees them: every method is a `call` over the harness API. */
  readonly proxied: Record<"Permission" | "Form" | "Mcp" | "Integration" | "Session" | "SessionSearch" | "SubagentJob" | "Automation", Remote>
}

const PASSTHROUGH = new Set(["then", "toJSON", "constructor", "asymmetricMatch", "$$typeof"])

/** A service whose every method, at any depth, is a call to the interface layer; `local` answers selected paths here. */
const remote = (
  service: string,
  call: (service: string, method: string, args: readonly unknown[]) => Effect.Effect<unknown, unknown>,
  local: {
    readonly members?: Record<string, unknown>
    readonly intercept?: (method: string, args: readonly unknown[]) => Effect.Effect<unknown> | undefined
  } = {},
): Remote => {
  const at = (path: readonly string[]): Remote =>
    new Proxy(function () {}, {
      get: (_target, property) => {
        if (typeof property === "symbol" || PASSTHROUGH.has(property)) return undefined
        if (path.length === 0 && local.members && property in local.members) return local.members[property]
        return at([...path, property])
      },
      apply: (_target, _this, args) => {
        const method = path.join(".")
        // A plugin's registrations on an interface-owned service belong to the interface layer's own plugins.
        if (method === "transform") return Effect.succeed({ dispose: Effect.void })
        if (method === "reload") return Effect.void
        const callback = args.findIndex((arg) => typeof arg === "function")
        if (callback >= 0)
          return Effect.die(new Error(`Harness call ${service}.${method} cannot carry a function (argument ${callback})`))
        return local.intercept?.(method, args) ?? Effect.suspend(() => call(service, method, args))
      },
    }) as Remote
  return at([])
}

const envKeyPrefix = "harness-key:"

/** Runs the harness over a channel until it is told to shut down or its scope closes. */
export const start = (channel: HarnessApi.Channel, options: StartOptions) =>
  Effect.gen(function* () {
    const scope = yield* Effect.scope
    let nextCall = 0
    const pending = new Map<number, Deferred.Deferred<HarnessApi.Message & { type: "reply" }>>()
    const skip = new Set<string>()

    const call = (service: string, method: string, args: readonly unknown[]) =>
      Effect.gen(function* () {
        const id = nextCall++
        const reply = yield* Deferred.make<HarnessApi.Message & { type: "reply" }>()
        pending.set(id, reply)
        yield* channel.send({ type: "call", id, service, method, args: JSON.parse(JSON.stringify(args)) })
        const answer = yield* Deferred.await(reply).pipe(Effect.ensuring(Effect.sync(() => pending.delete(id))))
        return answer.ok ? answer.value : yield* Effect.fail(HarnessApi.decodeError(answer.error!))
      })

    const proxied = {
      Permission: remote("Permission", call, { members: { close: Effect.void, nested: () => Effect.void } }),
      Form: remote("Form", call, { members: { close: Effect.void } }),
      Mcp: remote("Mcp", call),
      Integration: remote("Integration", call, {
        members: { revision: () => 0 },
        intercept: (method, args) => {
          if (method === "connection.active") {
            const id = String(args[0])
            return Object.hasOwn(options.keys, id)
              ? Effect.succeed({ type: "env", name: `${envKeyPrefix}${id}` })
              : undefined
          }
          if (method === "connection.resolve") {
            const connection = args[0] as { type?: string; name?: string } | undefined
            if (connection?.type === "env" && connection.name?.startsWith(envKeyPrefix)) {
              const key = options.keys[connection.name.slice(envKeyPrefix.length)]
              if (key !== undefined) return Effect.succeed({ type: "key", key })
            }
          }
          return undefined
        },
      }),
      Session: remote("Session", call),
      SessionSearch: remote("SessionSearch", call),
      SubagentJob: remote("SubagentJob", call),
      Automation: remote("Automation", call),
    }
    const proxy = <A, S>(node: { replace: (layer: never) => LayerNode.Replacement }, tag: Context.Key<A, S>, value: Remote) =>
      node.replace(Layer.succeed(tag, value as S) as never)
    const replacements: LayerNode.Replacements = [
      proxy(Permission.node, Permission.Service, proxied.Permission),
      proxy(Form.node, Form.Service, proxied.Form),
      proxy(Mcp.node, Mcp.Service, proxied.Mcp),
      proxy(Integration.node, Integration.Service, proxied.Integration),
      proxy(Session.node, Session.Service, proxied.Session),
      proxy(SessionSearch.node, SessionSearch.Service, proxied.SessionSearch),
      proxy(SubagentJob.node, SubagentJob.Service, proxied.SubagentJob),
      proxy(Automation.node, Automation.Service, proxied.Automation),
      ...options.replacements,
    ]
    const graph = AppNodeBuilder.build(
      LayerNode.group([
        SessionRunnerLLM.node,
        SessionProjector.node,
        Bus.node,
        Database.node,
        SessionStore.node,
        SessionInbox.node,
        Agent.node,
        ...(options.nodes ?? []),
      ]) as never,
      replacements,
    ) as Layer.Layer<SessionRunner.Service | Bus.Service | Database.Service | Agent.Service, never, never>
    const services = yield* Layer.buildWithMemoMap(graph, Layer.makeMemoMapUnsafe(), scope)
    const runner = Context.get(services, SessionRunner.Service)
    const bus = Context.get(services, Bus.Service)
    const { db } = Context.get(services, Database.Service)
    yield* db.run("PRAGMA foreign_keys = OFF").pipe(Effect.orDie)

    const blobsFor = (hashes: readonly string[]) =>
      hashes.length === 0
        ? Effect.succeed([] as readonly Record<string, unknown>[])
        : db.select().from(InstructionBlobTable).all().pipe(
            Effect.orDie,
            Effect.map((rows) => rows.filter((row) => hashes.includes(row.hash)) as Record<string, unknown>[]),
          )

    yield* bus.listen((event) => {
      if (skip.delete(event.id)) return Effect.void
      // The interface layer's own projector publishes usage from its rows, as stock does.
      if (event.type === SessionEvent.UsageUpdated.type) return Effect.void
      const name = event.durable ? Event.versionedType(event.type, event.durable.version) : event.type
      const wire = HarnessApi.definitionOf(name)
      if (!wire) return Effect.void
      return Effect.gen(function* () {
        const data = Schema.encodeUnknownSync(wire.data)(event.data)
        const delta = event.type === SessionEvent.InstructionsUpdated.type ? (data as { delta?: Record<string, unknown> }).delta : undefined
        const hashes = delta ? Object.values(delta).filter((value): value is string => typeof value === "string") : []
        const blobs = delta ? yield* blobsFor(hashes) : undefined
        yield* channel.send({
          type: "event",
          definition: name,
          data,
          id: event.id,
          ...(event.metadata ? { metadata: event.metadata } : {}),
          // Only session events route by their session; the rest need the Location they were published under.
          ...(event.location && !event.type.startsWith("session.") ? { location: event.location } : {}),
          ...(blobs ? { blobs: [...blobs] } : {}),
          ...(event.type === SessionEvent.Renamed.type && event.durable ? { titleExpectedSequence: event.durable.seq } : {}),
        })
      })
    })

    const seedFrom = Effect.fnUntraced(function* (seed: HarnessApi.Seed) {
      for (const table of [
        InstructionBlobTable,
        InstructionEntryTable,
        InstructionStateTable,
        SessionInboxTable,
        SessionPartTable,
        SessionMessageTable,
        SessionTable,
        EventSequenceTable,
      ])
        yield* db.delete(table).run().pipe(Effect.orDie)
      const insert = (table: any, rows: readonly Record<string, unknown>[]) =>
        rows.length === 0 ? Effect.void : db.insert(table).values(rows as never).run().pipe(Effect.orDie, Effect.asVoid)
      // The harness Location is the directory alone; a seeded workspace would fail SessionContext's location match.
      yield* insert(SessionTable, [{ ...seed.session, workspace_id: null }])
      yield* insert(SessionMessageTable, seed.messages)
      yield* insert(SessionPartTable, seed.parts)
      yield* insert(SessionInboxTable, seed.inbox)
      yield* insert(InstructionBlobTable, seed.instructionBlobs)
      yield* insert(InstructionEntryTable, seed.instructionEntries)
      if (seed.instructionState) yield* insert(InstructionStateTable, [seed.instructionState])
      if (seed.eventSequence) yield* insert(EventSequenceTable, [seed.eventSequence])
    })

    let cancelReason: "user" | "shutdown" | undefined
    let running: Fiber.Fiber<SessionRunner.DrainResult, SessionRunner.RunError> | undefined

    const exited = Deferred.makeUnsafe<void>()
    const finish = (code: number) =>
      (options.onExit ? options.onExit(code) : Effect.void).pipe(
        Effect.andThen(channel.close),
        Effect.andThen(Deferred.succeed(exited, undefined)),
        Effect.asVoid,
      )

    const runDrain = (message: HarnessApi.Message & { type: "drain" }) =>
      Effect.gen(function* () {
        cancelReason = undefined
        yield* seedFrom(message.seed)
        const inner = yield* runner
          .drain({
            sessionID: message.sessionID as never,
            force: message.force,
            continuation: message.continuation,
            promotable: message.scope,
            stepped: message.stepped,
            interruption: () => cancelReason,
          })
          .pipe(Effect.forkIn(scope))
        running = inner
        const exit = yield* Fiber.await(inner)
        if (Exit.isSuccess(exit)) return yield* channel.send({ type: "drained", result: { ...exit.value } })
        if (Cause.hasInterruptsOnly(exit.cause)) return yield* channel.send({ type: "drained", interrupted: true })
        return yield* channel.send({ type: "drained", error: HarnessApi.encodeError(Cause.squash(exit.cause)) })
      })

    const publishInbox = (message: HarnessApi.Message & { type: "inbox" }) =>
      Effect.gen(function* () {
        const definition = HarnessApi.definitionOf(message.event.definition)
        if (!definition) return
        skip.add(message.event.id)
        yield* bus.publish(definition as never, Schema.decodeUnknownSync(definition.data)(message.event.data) as never, {
          id: message.event.id as never,
          ...(message.event.metadata ? { metadata: message.event.metadata } : {}),
        })
      })

    const handle = (message: HarnessApi.Message): Effect.Effect<void> => {
      switch (message.type) {
        case "drain":
          return Effect.gen(function* () {
            yield* runDrain(message).pipe(
              Effect.catchCause((cause) => Effect.logError("Harness drain failed", cause)),
              Effect.forkIn(scope),
            )
          })
        case "inbox":
          return publishInbox(message).pipe(Effect.catchCause((cause) => Effect.logError("Harness inbox failed", cause)))
        case "cancel":
          return Effect.suspend(() => {
            cancelReason = message.reason as "user" | "shutdown"
            return running ? Fiber.interrupt(running) : Effect.void
          })
        case "shutdown":
          return Effect.suspend(() => (running ? Fiber.interrupt(running) : Effect.void)).pipe(
            Effect.andThen(finish(0)),
          )
        case "reply":
          return Effect.suspend(() => {
            const waiting = pending.get(message.id)
            return waiting ? Deferred.succeed(waiting, message).pipe(Effect.asVoid) : Effect.void
          })
        default:
          return Effect.void
      }
    }

    yield* Stream.runForEach(channel.incoming, handle).pipe(Effect.forkIn(scope))

    const databaseFile = yield* db
      .all<{ file: string }>("PRAGMA database_list" as never)
      .pipe(Effect.orElseSucceed(() => [{ file: "" }]))
    const file = (databaseFile as readonly { file?: string }[])[0]?.file ?? ""
    const databaseLocation = file === "" ? ":memory:" : file
    const known: Record<string, boolean> = {
      Database: true,
      Bus: true,
      SessionRunner: true,
      ...Object.fromEntries(Object.keys(proxied).map((name) => [name, true])),
    }
    return {
      database: db,
      databaseLocation,
      hasInterfaceDatabase: () => databaseLocation !== ":memory:",
      hasService: (name: string) => known[name] === true,
      proxied,
      run: (effect) => Effect.provide(effect, services),
      exited: Deferred.await(exited),
    } satisfies Handle & { exited: Effect.Effect<void> }
  })

/** The process entry: NDJSON on stdio, provider keys and directory from the environment. */
export const main = Effect.scoped(
  Effect.gen(function* () {
    const stdout = process.stdout
    // Stdout carries the harness API; everything else must go to stderr.
    console.log = console.error
    console.info = console.error
    console.debug = console.error
    const incoming = yield* Queue.unbounded<string>()
    const channel: HarnessApi.Channel = {
      send: (message) => Effect.sync(() => void stdout.write(`${HarnessApi.encode(message)}\n`)),
      incoming: Stream.fromQueue(incoming).pipe(Stream.map(HarnessApi.decode)),
      close: Effect.void,
    }
    void (async () => {
      let buffer = ""
      const decoder = new TextDecoder()
      for await (const chunk of Bun.stdin.stream()) {
        buffer += decoder.decode(chunk, { stream: true })
        let index = buffer.indexOf("\n")
        while (index >= 0) {
          const line = buffer.slice(0, index).trim()
          buffer = buffer.slice(index + 1)
          if (line) Effect.runFork(Queue.offer(incoming, line))
          index = buffer.indexOf("\n")
        }
      }
      Effect.runFork(Queue.end(incoming))
    })()
    yield* start(channel, {
      keys: JSON.parse(process.env.OPENCODE_HARNESS_KEYS ?? "{}"),
      replacements: [
        Location.node.replace(
          Location.boundNode({ directory: AbsolutePath.make(process.env.OPENCODE_HARNESS_DIRECTORY ?? process.cwd()) }),
        ),
        ...(process.env.OPENCODE_HARNESS_CONFIG
          ? [Config.node.replace(Config.configured({ content: process.env.OPENCODE_HARNESS_CONFIG, global: false }))]
          : []),
      ],
      nodes: [PluginSupervisor.node],
      onExit: (code) => Effect.sync(() => process.exit(code)),
    })
    return yield* Effect.never
  }),
)

if (import.meta.main)
  Effect.runPromise(main as Effect.Effect<never>).catch((error) => {
    console.error(error)
    process.exit(1)
  })
