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
import { Cause, Effect } from "effect"
import { createHash } from "node:crypto"
import { Runner } from "./runner"

/** The Claude drain: one turn of a `claude` provider session, run in Claude Code on the runner. */
export const make = Effect.gen(function* () {
  const bus = yield* Bus.Service
  const { db } = yield* Database.Service
  const store = yield* SessionStore.Service
  const inbox = yield* SessionInbox.Service
  const permission = yield* Permission.Service
  const run = Effect.runPromiseWith(yield* Effect.context())

  // Ticket 3 replaces this with the integration's `claude auth status` read.
  const readStatusAfterAuthenticationFailure = Effect.void

  const drain: SessionRunner.Interface["drain"] = (input) =>
    Effect.gen(function* () {
      const sessionID = input.sessionID
      const session = (yield* store.get(sessionID))!
      const directory = session.location.directory
      const spawn = Runner.claudeFor(process.env, directory)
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
      const env: Record<string, string> = {}
      if (process.env.OPENCODE_HOST_CLAUDE_BASE_URL) env.ANTHROPIC_BASE_URL = process.env.OPENCODE_HOST_CLAUDE_BASE_URL
      if (process.env.OPENCODE_HOST_CLAUDE_API_KEY) env.ANTHROPIC_API_KEY = process.env.OPENCODE_HOST_CLAUDE_API_KEY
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
