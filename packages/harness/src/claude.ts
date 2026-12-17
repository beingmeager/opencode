export * as Claude from "./claude"

import { query, type SDKMessage } from "@anthropic-ai/claude-agent-sdk"
import { Usage, type LLMEvent } from "@opencode/ai/effect"
import { Agent } from "@opencode/core/agent"
import { Bus } from "@opencode/core/bus"
import { Database } from "@opencode/core/database/database"
import { Permission } from "@opencode/core/permission"
import { StepFailedError } from "@opencode/core/session/error"
import { SessionEvent } from "@opencode/core/session/event"
import { SessionInbox } from "@opencode/core/session/inbox"
import { SessionMessage } from "@opencode/core/session/message"
import { SessionRunner } from "@opencode/core/session/runner/index"
import { createLLMEventPublisher } from "@opencode/core/session/runner/publish-llm-event"
import { SessionStore } from "@opencode/core/session/store"
import { SessionMessageTable } from "@opencode/core/session/sql"
import { SessionUsage } from "@opencode/core/session/usage"
import { asc, eq } from "drizzle-orm"
import { Cause, Effect, FiberHandle, Stream } from "effect"
import { createHash } from "node:crypto"
import { define } from "@opencode/plugin/effect/plugin"
import type { Connection } from "@opencode/schema/connection"
import { Credential } from "@opencode/core/credential"
import { Integration } from "@opencode/core/integration"
import { Model } from "@opencode/core/model"
import { Provider } from "@opencode/core/provider"
import { Runner } from "./runner"

const integrationID = "claude"
const methodID = "claude-login"

/** The only environment a `claude` exec gets: the configured endpoint and key, each only when set. */
const claudeEnv = () => {
  const env: Record<string, string> = {}
  if (process.env.OPENCODE_HOST_CLAUDE_BASE_URL) env.ANTHROPIC_BASE_URL = process.env.OPENCODE_HOST_CLAUDE_BASE_URL
  if (process.env.OPENCODE_HOST_CLAUDE_API_KEY) env.ANTHROPIC_API_KEY = process.env.OPENCODE_HOST_CLAUDE_API_KEY
  return env
}

/** Whether the runner's `claude auth status` reads logged in; a failed exec or unparsable output reads false. */
const loggedIn = Effect.scoped(
  Effect.gen(function* () {
    const handle = yield* Runner.claudeAuth(process.env, ["auth", "status"], claudeEnv())
    yield* handle.started
    const chunks = yield* Stream.runCollect(handle.output.pipe(Stream.filter((chunk) => chunk.stream === "stdout")))
    const text = Buffer.concat(Array.from(chunks, (chunk) => chunk.bytes)).toString("utf8")
    return (JSON.parse(text) as { loggedIn?: boolean }).loggedIn === true
  }),
).pipe(Effect.catchCause(() => Effect.succeed(false)))

/** Sets the active connection's status from `loggedIn`: logged out is `needs_auth`, logged in clears it. */
const readStatus = <C>(
  active: Effect.Effect<C | undefined>,
  set: (connection: C, status: Connection.Status | undefined) => Effect.Effect<void>,
) =>
  Effect.gen(function* () {
    const connection = yield* active
    if (!connection) return
    yield* set(
      connection,
      (yield* loggedIn) ? undefined : { status: "needs_auth", message: "Claude Code is not signed in; sign in with Claude" },
    )
  })

/** The Claude drain: one turn of a `claude` provider session, run in Claude Code on the runner. */
export const make = Effect.gen(function* () {
  const bus = yield* Bus.Service
  const { db } = yield* Database.Service
  const store = yield* SessionStore.Service
  const inbox = yield* SessionInbox.Service
  const permission = yield* Permission.Service
  const run = Effect.runPromiseWith(yield* Effect.context())

  const integration = yield* Integration.Service
  const readStatusAfterAuthenticationFailure = readStatus(
    integration.connection.active(Integration.ID.make(integrationID)),
    (connection, status) =>
      integration.connection.status({ integrationID: Integration.ID.make(integrationID), connection, status }),
  )

  const drain: SessionRunner.Interface["drain"] = (input) =>
    Effect.gen(function* () {
      const sessionID = input.sessionID
      const session = (yield* store.get(sessionID))!
      const directory = session.location.directory
      const spawn = Runner.claudeFor(process.env, directory, session.location.workspaceID)
      if (!spawn)
        return yield* new StepFailedError({
          error: { type: "claude.workspace", message: "claude sessions run only in a runner workspace" },
        })

      yield* inbox.promote(sessionID, input.promotable ?? "input")
      const rows = yield* db
        .select()
        .from(SessionMessageTable)
        .where(eq(SessionMessageTable.session_id, sessionID))
        .orderBy(asc(SessionMessageTable.seq))
        .all()
        .pipe(Effect.orDie)
      const answered = rows.findLast((row) => row.type === "assistant")
      const prompt = rows
        .filter((row) => row.type === "user" && row.seq > (answered?.seq ?? -1))
        .map((row) => (row.data as { text?: string }).text ?? "")
        .join("\n\n")
      if (prompt === "") return SessionRunner.DrainResult.Complete()

      const hash = createHash("sha256").update(sessionID).digest("hex").slice(0, 32)
      const claudeSessionID = `${hash.slice(0, 8)}-${hash.slice(8, 12)}-${hash.slice(12, 16)}-${hash.slice(16, 20)}-${hash.slice(20)}`
      const env = claudeEnv()
      const model = session.model!

      const q = query({
        prompt,
        options: {
          cwd: directory,
          model: model.id,
          pathToClaudeCodeExecutable: "claude",
          spawnClaudeCodeProcess: (options) => spawn({ args: options.args, cwd: options.cwd ?? directory, env }),
          permissionMode: "default",
          settingSources: [],
          includePartialMessages: true,
          ...(answered ? { resume: claudeSessionID } : { sessionId: claudeSessionID }),
          canUseTool: (name, toolInput) =>
            run(
              permission
                .assert({
                  sessionID,
                  action: name,
                  resources: [String(toolInput.file_path ?? toolInput.path ?? toolInput.command ?? "*")],
                })
                .pipe(
                  Effect.as({ behavior: "allow" as const, updatedInput: toolInput }),
                  Effect.catchCause((cause) =>
                    Effect.succeed({ behavior: "deny" as const, message: Cause.pretty(cause) }),
                  ),
                ),
            ),
        },
      })

      let step:
        | {
            readonly publisher: ReturnType<typeof createLLMEventPublisher>
            readonly assistantMessageID: SessionMessage.ID
            readonly blocks: Set<number>
            usage: { input: number; read: number; write: number; output: number }
            finished: boolean
          }
        | undefined
      let stepIndex = 0
      let authenticationFailed = false
      const iterator = q[Symbol.asyncIterator]()

      yield* Effect.gen(function* () {
        while (true) {
          const next = yield* Effect.promise(() => iterator.next())
          if (next.done) return
          const message: SDKMessage = next.value
          if (message.type === "assistant" && message.error === "authentication_failed") authenticationFailed = true
          if (message.type === "result") {
            if (authenticationFailed || (message.subtype === "success" && message.api_error_status === 401)) {
              yield* readStatusAfterAuthenticationFailure
              return yield* new StepFailedError({
                error: { type: "claude.authentication", message: "Claude Code is not signed in; run `claude auth login`" },
              })
            }
            return
          }
          if (message.type !== "stream_event" || message.parent_tool_use_id !== null) continue
          const event = message.event
          if (event.type === "message_start") {
            const assistantMessageID = SessionMessage.ID.create()
            step = {
              publisher: createLLMEventPublisher(bus, {
                sessionID,
                agent: session.agent ?? Agent.defaultID,
                model: model as never,
                providerMetadataKey: "claude",
                started: Date.now(),
                assistantMessageID,
              }),
              assistantMessageID,
              blocks: new Set(),
              usage: { input: 0, read: 0, write: 0, output: 0 },
              finished: false,
            }
            yield* step.publisher.publish({ type: "step-start", index: stepIndex++ })
          }
          if (!step) continue
          const usage = (event as { usage?: Record<string, number | null | undefined> }).usage ??
            (event.type === "message_start" ? event.message.usage : undefined)
          if (usage) {
            step.usage = {
              input: Math.max(step.usage.input, usage.input_tokens ?? 0),
              read: Math.max(step.usage.read, usage.cache_read_input_tokens ?? 0),
              write: Math.max(step.usage.write, usage.cache_creation_input_tokens ?? 0),
              output: Math.max(step.usage.output, usage.output_tokens ?? 0),
            }
          }
          if (event.type === "content_block_start" && event.content_block.type === "text") {
            step.blocks.add(event.index)
            yield* step.publisher.publish({ type: "text-start", id: `${step.assistantMessageID}:${event.index}` })
            if (event.content_block.text)
              yield* step.publisher.publish({
                type: "text-delta",
                id: `${step.assistantMessageID}:${event.index}`,
                text: event.content_block.text,
              })
          }
          if (event.type === "content_block_delta" && event.delta.type === "text_delta")
            yield* step.publisher.publish({
              type: "text-delta",
              id: `${step.assistantMessageID}:${event.index}`,
              text: event.delta.text,
            })
          if (event.type === "content_block_stop" && step.blocks.delete(event.index))
            yield* step.publisher.publish({ type: "text-end", id: `${step.assistantMessageID}:${event.index}` })
          if (event.type === "message_delta") {
            const stop = event.delta.stop_reason
            const total = step.usage.input + step.usage.read + step.usage.write
            const finish = stop === "max_tokens" ? "length" : stop === "tool_use" ? "tool-calls" : "stop"
            yield* step.publisher.publish({
              type: "step-finish",
              index: stepIndex - 1,
              reason: { normalized: finish, ...(stop ? { raw: stop } : {}) },
              usage: new Usage({
                inputTokens: total,
                nonCachedInputTokens: step.usage.input,
                cacheReadInputTokens: step.usage.read,
                cacheWriteInputTokens: step.usage.write,
                outputTokens: step.usage.output,
                totalTokens: total + step.usage.output,
              }),
            } satisfies LLMEvent)
            yield* step.publisher.flush()
            yield* step.publisher.streamed()
            const finished = step.publisher.record().finish!
            yield* bus.publish(SessionEvent.Step.Ended, {
              sessionID,
              assistantMessageID: step.assistantMessageID,
              finish: finished.finish,
              rawFinish: finished.rawFinish,
              native: finished.native,
              ...SessionUsage.record(finished.usage, []),
            })
            step.finished = true
          }
        }
      }).pipe(
        Effect.onInterrupt(() =>
          step && !step.finished
            ? step.publisher.failAssistant({ type: "aborted", message: "Step interrupted" }).pipe(
                Effect.andThen(step.publisher.publishStepFailure()),
              )
            : Effect.void,
        ),
        Effect.ensuring(Effect.sync(() => q.close())),
      )
      return SessionRunner.DrainResult.Complete()
    }).pipe(Effect.annotateSpans("session.id", input.sessionID))

  return { drain }
})

/** The `claude` integration and provider: sign-in, connection status and model catalog, all through `claude` on the runner. */
export const plugin = define({
  id: "opencode-host.provider.claude",
  effect: Effect.fn(function* (ctx) {
    const probing = yield* FiberHandle.make<void, never>()
    const catalog = { models: [] as { readonly id: string; readonly name: string; contextWindow?: number }[] }

    yield* ctx.integration.transform((editor) => {
      editor.update(integrationID, (integration) => {
        integration.name = "Claude Code"
      })
      editor.method.update({
        integrationID,
        method: { id: methodID, type: "oauth", label: "Sign in with Claude" },
        authorize: () =>
          Effect.gen(function* () {
            const login = yield* Runner.claudeAuth(process.env, ["auth", "login", "--claudeai"], claudeEnv())
            yield* login.started
            const lines = login.output.pipe(
              Stream.filter((chunk) => chunk.stream === "stdout"),
              Stream.map((chunk) => chunk.bytes),
              Stream.decodeText(),
              Stream.splitLines,
            )
            const printed = yield* lines.pipe(
              Stream.filter((line) => line.includes("https://") && line.includes("/oauth/authorize")),
              Stream.runHead,
            )
            const url = printed._tag === "Some" ? printed.value.slice(printed.value.indexOf("https://")).trim() : undefined
            if (!url) return yield* Effect.fail(new Error("claude auth login printed no authorize URL"))
            return {
              mode: "code" as const,
              url,
              instructions: "Sign in, then paste the code shown.",
              callback: (code: string) =>
                Effect.gen(function* () {
                  yield* login.stdin(Buffer.from(`${code.trim()}\n`))
                  const chunks = yield* Stream.runCollect(login.output)
                  const exit = yield* login.exited
                  if (exit.code !== 0) {
                    const stderr = Buffer.concat(Array.from(chunks.filter((chunk) => chunk.stream === "stderr"), (chunk) => chunk.bytes))
                    const last = stderr.toString("utf8").split("\n").map((line) => line.trim()).findLast((line) => line !== "")
                    return yield* Effect.fail(new Error(last ?? `claude auth login exited ${exit.code}`))
                  }
                  if (!(yield* loggedIn)) return yield* Effect.fail(new Error("claude is not signed in after login"))
                  return Credential.OAuth.make({ type: "oauth", methodID: Integration.MethodID.make(methodID), access: "", refresh: "", expires: 0 })
                }),
            }
          }),
      })
    })

    yield* ctx.provider.transform((editor) => {
      editor.add({
        info: {
          id: Provider.ID.make(integrationID),
          name: "Claude Code",
          activation: "auto",
          package: Provider.aisdk("@opencode/claude-agent"),
        },
        models: catalog.models.map((model) => {
          const defaults = Model.Info.default(Provider.ID.make(integrationID), Model.ID.make(model.id))
          return {
            ...defaults,
            name: model.name,
            limit: { ...defaults.limit, context: model.contextWindow ?? defaults.limit.context },
            capabilities: { tools: true, input: ["text", "image", "pdf"], output: ["text"] },
          }
        }),
      })
    })

    const active = ctx.integration.connection.active(integrationID)
    const refresh = Effect.gen(function* () {
      yield* readStatus(active, (connection, status) => ctx.integration.connection.status({ integrationID, connection, status }))
      yield* FiberHandle.run(
        probing,
        Effect.gen(function* () {
          const connection = yield* active
          const directory = Runner.authDirectory(process.env)
          if (!directory) return
          const stop = Promise.withResolvers<void>()
          const listed = connection
            ? yield* Effect.acquireUseRelease(
                Effect.sync(() => {
                  const spawn = Runner.claudeFor(process.env, directory, Runner.authWorkspaceID(process.env))!
                  return query({
                    prompt: (async function* (): AsyncGenerator<never> {
                      await stop.promise
                    })(),
                    options: {
                      cwd: directory,
                      persistSession: false,
                      settingSources: [],
                      pathToClaudeCodeExecutable: "claude",
                      spawnClaudeCodeProcess: (options) => spawn({ args: options.args, cwd: options.cwd ?? directory, env: claudeEnv() }),
                    },
                  })
                }),
                (q) =>
                  Effect.gen(function* () {
                    const init = yield* Effect.tryPromise(() => q.initializationResult()).pipe(Effect.timeout("30 seconds"))
                    const models: (typeof catalog.models)[number][] = init.models.map((model) => ({
                      id: model.value,
                      name: model.displayName,
                    }))
                    // rawMaxTokens is capacity; maxTokens can be Claude's compaction window.
                    // Set in place, so a timeout keeps the windows already read.
                    yield* Effect.forEach(
                      models.filter((model) => model.id !== "default"),
                      (model) =>
                        Effect.tryPromise(async () => {
                          await q.setModel(model.id)
                          const usage = await q.getContextUsage({ detail: "summary" })
                          if (Number.isSafeInteger(usage.rawMaxTokens) && usage.rawMaxTokens > 0)
                            model.contextWindow = usage.rawMaxTokens
                        }).pipe(Effect.ignore),
                    ).pipe(Effect.timeout("30 seconds"), Effect.ignore)
                    return models
                  }).pipe(Effect.catchCause(() => Effect.succeed([]))),
                (q) =>
                  Effect.sync(() => {
                    stop.resolve()
                    q.close()
                  }),
              )
            : []
          if (JSON.stringify(listed) === JSON.stringify(catalog.models)) return
          catalog.models = listed
          yield* ctx.provider.reload()
        }),
        { onlyIfMissing: true },
      )
    })

    yield* ctx.event.subscribe({ types: ["credential.switched"] }).pipe(
      Stream.filter((event) => String(event.data.integrationID) === integrationID),
      Stream.runForEach(() => refresh),
      Effect.forkScoped({ startImmediately: true }),
    )
    yield* refresh.pipe(Effect.forkScoped)
  }),
})
