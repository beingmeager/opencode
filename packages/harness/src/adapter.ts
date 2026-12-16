import { Automation } from "@opencode/core/automation"
import { Bus } from "@opencode/core/bus"
import { Database } from "@opencode/core/database/database"
import { EventSequenceTable } from "@opencode/core/event/sql"
import { Form } from "@opencode/core/form"
import { Integration } from "@opencode/core/integration"
import { Mcp } from "@opencode/core/mcp/index"
import { Permission } from "@opencode/core/permission"
import { Session } from "@opencode/core/session"
import { SessionEvent } from "@opencode/core/session/event"
import { SessionInbox } from "@opencode/core/session/inbox"
import { StepFailedError } from "@opencode/core/session/error"
import { SessionRunner } from "@opencode/core/session/runner/index"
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
import { makeLocationNode } from "@opencode/util/effect/app-node"
import { asc, eq, inArray } from "drizzle-orm"
import { Context, Deferred, Effect, Exit, Layer, Queue, Schema, Scope, Stream } from "effect"
import { fileURLToPath } from "node:url"
import { Config } from "@opencode/core/config"
import { Claude } from "./claude"
import { HarnessApi } from "./api"
import { HarnessExe } from "./host/harness-exe"
import { Runner } from "./runner"

const KEYS_ENV = "OPENCODE_HARNESS_KEYS"
const DIRECTORY_ENV = "OPENCODE_HARNESS_DIRECTORY"

// ---------------------------------------------------------------------------------------------------
// Spawn: the one place a harness process is started; stage 3 replaces it with the runner API.
// ---------------------------------------------------------------------------------------------------

export interface SpawnInterface {
  readonly spawn: (input: { readonly env: Record<string, string> }) => Effect.Effect<HarnessApi.Channel, never, Scope.Scope>
}
class SpawnService extends Context.Service<SpawnService, SpawnInterface>()("@opencode-host/harness/Spawn") {}

const spawnLayer = Layer.succeed(
  SpawnService,
  SpawnService.of({
    spawn: (input) =>
      Effect.gen(function* () {
        const entry = fileURLToPath(new URL("./harness.ts", import.meta.url))
        const child = Bun.spawn([process.execPath, "run", entry], {
          stdin: "pipe",
          stdout: "pipe",
          stderr: "inherit",
          env: { ...process.env, ...input.env },
        })
        yield* Effect.addFinalizer(() => Effect.sync(() => child.kill()))
        const lines = yield* Queue.unbounded<HarnessApi.Message>()
        void (async () => {
          let buffer = ""
          const decoder = new TextDecoder()
          for await (const chunk of child.stdout as unknown as AsyncIterable<Uint8Array>) {
            buffer += decoder.decode(chunk, { stream: true })
            let index = buffer.indexOf("\n")
            while (index >= 0) {
              const line = buffer.slice(0, index).trim()
              buffer = buffer.slice(index + 1)
              if (line.startsWith("{")) {
                try {
                  Effect.runFork(Queue.offer(lines, HarnessApi.decode(line)))
                } catch {
                  console.error(line)
                }
              }
              index = buffer.indexOf("\n")
            }
          }
          Effect.runFork(Queue.end(lines))
        })()
        return {
          send: (message) =>
            Effect.sync(() => {
              child.stdin.write(`${HarnessApi.encode(message)}\n`)
              child.stdin.flush()
            }),
          incoming: Stream.fromQueue(lines),
          close: Effect.sync(() => void child.stdin.end()),
        } satisfies HarnessApi.Channel
      }),
  }),
)

export const Spawn = {
  Service: SpawnService,
  layer: spawnLayer,
  node: makeLocationNode({ service: SpawnService, layer: spawnLayer, deps: [] }),
}

// ---------------------------------------------------------------------------------------------------
// Keys: provider keys handed to the harness at start.
// ---------------------------------------------------------------------------------------------------

export interface KeysInterface {
  readonly resolve: Effect.Effect<Record<string, string>>
}
class KeysService extends Context.Service<KeysService, KeysInterface>()("@opencode-host/harness/Keys") {}

const keysLayer = Layer.effect(
  KeysService,
  Effect.gen(function* () {
    const integration = yield* Integration.Service
    return KeysService.of({
      resolve: Effect.gen(function* () {
        const result: Record<string, string> = {}
        for (const info of yield* integration.list()) {
          const connection = yield* integration.connection.active(info.id)
          if (!connection) continue
          const value = yield* integration.connection.resolve(connection).pipe(Effect.orElseSucceed(() => undefined))
          if (value?.type === "key") result[info.id] = value.key
        }
        return result
      }),
    })
  }),
)

export const Keys = {
  Service: KeysService,
  layer: keysLayer,
  node: makeLocationNode({ service: KeysService, layer: keysLayer, deps: [Integration.node] }),
}

// ---------------------------------------------------------------------------------------------------
// Calls: the interface-owned services the harness reaches by `call`.
// ---------------------------------------------------------------------------------------------------

export interface CallsInterface {
  readonly call: (service: string, method: string, args: readonly unknown[]) => Effect.Effect<unknown, unknown>
}
class CallsService extends Context.Service<CallsService, CallsInterface>()("@opencode-host/harness/Calls") {}

const callsLayer = Layer.effect(
  CallsService,
  Effect.gen(function* () {
    const services: Record<string, unknown> = {
      Permission: yield* Permission.Service,
      Form: yield* Form.Service,
      Mcp: yield* Mcp.Service,
      Integration: yield* Integration.Service,
      Session: yield* Session.Service,
      SessionSearch: yield* SessionSearch.Service,
      SubagentJob: yield* SubagentJob.Service,
      Automation: yield* Automation.Service,
    }
    return CallsService.of({
      call: (service, method, args) =>
        Effect.suspend(() => {
          const path = method.split(".")
          const name = path.pop()!
          const owner = path.reduce<any>((value, key) => value?.[key], services[service])
          const target = owner?.[name]
          if (typeof target !== "function") return Effect.die(new Error(`Unknown harness call ${service}.${method}`))
          return target.apply(owner, args) as Effect.Effect<unknown, unknown>
        }),
    })
  }),
)

export const Calls = {
  Service: CallsService,
  layer: callsLayer,
  node: makeLocationNode({
    service: CallsService,
    layer: callsLayer,
    deps: [
      Permission.node,
      Form.node,
      Mcp.node,
      Integration.node,
      Session.node,
      SessionSearch.node,
      SubagentJob.node,
      Automation.node,
    ],
  }),
}

/** Answers each `call` on a channel from the interface-layer services; other messages go to `rest`. */
const dispatch = (channel: HarnessApi.Channel, rest: (message: HarnessApi.Message) => Effect.Effect<void> = () => Effect.void) =>
  Effect.gen(function* () {
    const calls = yield* CallsService
    return yield* Stream.runForEach(channel.incoming, (message) => {
      if (message.type !== "call") return rest(message)
      return calls.call(message.service, message.method, message.args).pipe(
        Effect.matchEffect({
          onSuccess: (value) => channel.send({ type: "reply", id: message.id, ok: true, value }),
          onFailure: (error) => channel.send({ type: "reply", id: message.id, ok: false, error: HarnessApi.encodeError(error) }),
        }),
        Effect.catchCause((cause) =>
          channel.send({ type: "reply", id: message.id, ok: false, error: HarnessApi.encodeError(cause) }),
        ),
        Effect.forkScoped,
        Effect.asVoid,
      )
    })
  })

// ---------------------------------------------------------------------------------------------------
// The runner
// ---------------------------------------------------------------------------------------------------

const marker = Symbol.for("@opencode-host/harness/adapter")
const titleChanged = Symbol("titleChanged")
const FORWARDED = new Set<string>([
  SessionEvent.InboxEnqueued.type,
  SessionEvent.InboxDeliveryChanged.type,
  SessionEvent.InboxCancelled.type,
])
const TERMINAL = new Set<string>([
  SessionEvent.Execution.Succeeded.type,
  SessionEvent.Execution.Failed.type,
  SessionEvent.Execution.Interrupted.type,
])

interface Live {
  readonly channel: HarnessApi.Channel
  readonly scope: Scope.Closeable
  readonly forward: Queue.Queue<HarnessApi.Message>
  readonly echoed: Set<string>
  readonly ended: Deferred.Deferred<void>
  drained?: Deferred.Deferred<HarnessApi.Message & { type: "drained" }, SessionRunner.RunError>
  /** The session title the harness was seeded with; a generated title applies only while it still holds. */
  title: string | null
}

const layer = Layer.effect(
  SessionRunner.Service,
  Effect.gen(function* () {
    const bus = yield* Bus.Service
    const { db } = yield* Database.Service
    const spawn = yield* SpawnService
    const keys = yield* KeysService
    const config = yield* Config.Service
    const calls = yield* CallsService
    const claude = yield* Claude.make
    const store = yield* SessionStore.Service
    const layerScope = yield* Effect.scope
    const harnesses = new Map<string, Live>()

    const readSeed = Effect.fnUntraced(function* (sessionID: string) {
      const one = <T>(rows: readonly T[]) => rows[0] ?? null
      const session = one(yield* db.select().from(SessionTable).where(eq(SessionTable.id, sessionID as never)).all().pipe(Effect.orDie))
      const state = one(
        yield* db.select().from(InstructionStateTable).where(eq(InstructionStateTable.session_id, sessionID as never)).all().pipe(Effect.orDie),
      )
      const hashes = state ? [...Object.values(state.initial_values ?? {}), ...Object.values(state.current_values ?? {})] : []
      return {
        session: session as Record<string, unknown>,
        messages: yield* db
          .select()
          .from(SessionMessageTable)
          .where(eq(SessionMessageTable.session_id, sessionID as never))
          .orderBy(asc(SessionMessageTable.seq))
          .all()
          .pipe(Effect.orDie),
        parts: yield* db.select().from(SessionPartTable).where(eq(SessionPartTable.session_id, sessionID as never)).all().pipe(Effect.orDie),
        inbox: yield* db.select().from(SessionInboxTable).where(eq(SessionInboxTable.session_id, sessionID as never)).all().pipe(Effect.orDie),
        instructionState: state as Record<string, unknown> | null,
        instructionBlobs:
          hashes.length === 0
            ? []
            : yield* db.select().from(InstructionBlobTable).where(inArray(InstructionBlobTable.hash, hashes as never)).all().pipe(Effect.orDie),
        instructionEntries: yield* db
          .select()
          .from(InstructionEntryTable)
          .where(eq(InstructionEntryTable.session_id, sessionID as never))
          .all()
          .pipe(Effect.orDie),
        eventSequence: one(
          yield* db.select().from(EventSequenceTable).where(eq(EventSequenceTable.aggregate_id, sessionID)).all().pipe(Effect.orDie),
        ) as Record<string, unknown> | null,
      } satisfies HarnessApi.Seed
    })

    const latest = (sessionID: string) =>
      db
        .select({ seq: EventSequenceTable.seq })
        .from(EventSequenceTable)
        .where(eq(EventSequenceTable.aggregate_id, sessionID))
        .get()
        .pipe(
          Effect.orDie,
          Effect.map((row) => row?.seq ?? -1),
        )

    const applyEvent = (sessionID: string, live: Live, message: HarnessApi.Message & { type: "event" }) =>
      Effect.gen(function* () {
        const definition = HarnessApi.definitionOf(message.definition)
        if (!definition) return
        const data = Schema.decodeUnknownSync(definition.data)(message.data)
        const renamed = definition.type === SessionEvent.Renamed.type
        if (renamed) {
          const current = yield* store.get(sessionID as never)
          const title = (data as { title?: string }).title
          if (!current || (current.title ?? null) !== live.title || current.title === title) return
        }
        const expected = (yield* latest(sessionID)) + 1
        const blobs = (message.blobs ?? []) as { hash: string; value: unknown }[]
        live.echoed.add(message.id)
        yield* bus
          .publish(definition as never, data as never, {
            id: message.id as never,
            ...(message.metadata ? { metadata: message.metadata } : {}),
            ...(message.location ? { location: message.location as never } : {}),
            ...(blobs.length > 0 || renamed
              ? {
                  commit: (sequence: number) =>
                    Effect.gen(function* () {
                      if (blobs.length > 0)
                        yield* db.insert(InstructionBlobTable).values(blobs as never).onConflictDoNothing().run().pipe(Effect.orDie)
                      if (renamed && sequence !== expected) return yield* Effect.die(titleChanged)
                    }),
                }
              : {}),
          })
          .pipe(
            Effect.catchDefect((defect) =>
              defect === titleChanged || defect instanceof SessionInbox.LifecycleConflict
                ? Effect.succeed(undefined)
                : Effect.die(defect),
            ),
          )
      })

    const start = (sessionID: string, directory: string, workspaceID: string | undefined) =>
      Effect.gen(function* () {
        const scope = yield* Scope.fork(layerScope, "sequential")
        const env = {
          [KEYS_ENV]: JSON.stringify(yield* keys.resolve),
          [DIRECTORY_ENV]: directory,
        }
        const runner = Runner.forDirectory(process.env, directory, workspaceID, HarnessExe.sha256)
        if (runner) {
          const documents = (yield* config.entries()).flatMap((entry) => (entry.type === "document" ? [entry.info] : []))
          Object.assign(env, { OPENCODE_HARNESS_CONFIG: Runner.harnessConfig(documents) })
        }
        const channel = yield* (runner ? runner.spawn({ env, directory }) : spawn.spawn({ env })).pipe(Scope.provide(scope))
        const live: Live = {
          channel,
          scope,
          forward: yield* Queue.unbounded<HarnessApi.Message>(),
          echoed: new Set(),
          ended: yield* Deferred.make<void>(),
          title: null,
        }
        yield* Stream.runForEach(live.forward ? Stream.fromQueue(live.forward) : Stream.empty, (message) => channel.send(message)).pipe(
          Effect.forkIn(scope),
        )
        yield* dispatch(channel, (message) => {
          if (message.type === "event") return applyEvent(sessionID, live, message)
          if (message.type === "drained")
            return live.drained ? Deferred.succeed(live.drained, message).pipe(Effect.asVoid) : Effect.void
          return Effect.void
        }).pipe(
          Effect.ensuring(
            Effect.suspend(() => {
              if (harnesses.get(sessionID) === live) harnesses.delete(sessionID)
              const pending = live.drained
              return (pending
                ? Deferred.fail(
                    pending,
                    new StepFailedError({
                      error: { type: "harness-exited", message: "The harness exited before the drain completed" },
                    }),
                  )
                : Effect.void
              ).pipe(Effect.andThen(Deferred.succeed(live.ended, undefined)), Effect.asVoid)
            }),
          ),
          Effect.provideService(CallsService, calls),
          Scope.provide(scope),
          Effect.forkIn(scope),
        )
        const unlisten = yield* bus.listen((event) => {
          const data = event.data as { sessionID?: string }
          if (data.sessionID !== sessionID) return Effect.void
          if (FORWARDED.has(event.type) && event.durable && !live.echoed.has(event.id)) {
            const name = HarnessApi.definitionName(HarnessApi.definitionOf(`${event.type}.${event.durable.version}`)!)
            return Queue.offer(live.forward, {
              type: "inbox",
              event: { definition: name, data: Schema.encodeUnknownSync(HarnessApi.definitionOf(name)!.data)(event.data), id: event.id },
            }).pipe(Effect.asVoid)
          }
          if (!TERMINAL.has(event.type)) return Effect.void
          harnesses.delete(sessionID)
          return Queue.offer(live.forward, { type: "shutdown" }).pipe(
            Effect.andThen(Deferred.await(live.ended).pipe(Effect.timeout("10 seconds"), Effect.ignore)),
            Effect.andThen(Scope.close(scope, Exit.void)),
            Effect.forkIn(layerScope),
            Effect.asVoid,
          )
        })
        yield* Scope.addFinalizer(scope, unlisten)
        return live
      })

    const drain: SessionRunner.Interface["drain"] = (input) =>
      Effect.gen(function* () {
        const session = yield* store.get(input.sessionID)
        if (session?.model?.providerID === "claude") return yield* claude.drain(input)
        const existing = harnesses.get(input.sessionID)
        const live = existing ?? (yield* start(input.sessionID, session?.location.directory ?? process.cwd(), session?.location.workspaceID))
        harnesses.set(input.sessionID, live)
        const done = yield* Deferred.make<HarnessApi.Message & { type: "drained" }, SessionRunner.RunError>()
        live.drained = done
        const seed = yield* readSeed(input.sessionID)
        live.title = ((seed.session as { title?: string | null }).title ?? null)
        yield* live.channel.send({
          type: "drain",
          sessionID: input.sessionID,
          force: input.force,
          scope: input.promotable ?? "input",
          ...(input.continuation ? { continuation: input.continuation } : {}),
          ...(input.stepped ? { stepped: true } : {}),
          seed,
        })
        const answer = yield* Deferred.await(done).pipe(
          Effect.onInterrupt(() =>
            live.channel
              .send({ type: "cancel", reason: input.interruption?.() ?? "user" })
              .pipe(Effect.andThen(Deferred.await(done)), Effect.ignore),
          ),
        )
        if (answer.interrupted) return yield* Effect.interrupt
        if (answer.error) return yield* Effect.fail(HarnessApi.decodeError(answer.error) as SessionRunner.RunError)
        const { _tag, ...fields } = (answer.result ?? { _tag: "Complete" }) as { _tag: string } & Record<string, unknown>
        return (SessionRunner.DrainResult as unknown as Record<string, (fields: unknown) => SessionRunner.DrainResult>)[_tag]!(fields)
      }).pipe(Effect.annotateSpans("session.id", input.sessionID))

    return Object.assign(SessionRunner.Service.of({ drain }), { [marker]: true })
  }),
)

export const Adapter = {
  KEYS_ENV,
  DIRECTORY_ENV,
  layer,
  node: makeLocationNode({
    service: SessionRunner.Service,
    layer,
    deps: [
      Bus.node,
      Database.node,
      SessionStore.node,
      SessionInbox.node,
      Permission.node,
      Integration.node,
      Spawn.node,
      Keys.node,
      Calls.node,
      Config.node,
    ],
  }),
  dispatch: (channel: HarnessApi.Channel) => dispatch(channel).pipe(Effect.forkScoped, Effect.asVoid),
  isAdapter: (runner: unknown) => (runner as Record<symbol, unknown>)[marker] === true,
}

