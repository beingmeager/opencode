export * as HarnessApi from "./api"

import { Permission } from "@opencode/core/permission"
import { SessionInbox } from "@opencode/core/session/inbox"
import { SessionEvent } from "@opencode/core/session/event"
import { Event } from "@opencode/schema/event"
import { Job } from "@opencode/schema/job"
import { Shell } from "@opencode/schema/shell"
import { Effect, Queue, Schema, Stream } from "effect"

const Row = Schema.Record(Schema.String, Schema.Unknown)
const Rows = Schema.Array(Row)

export const Seed = Schema.Struct({
  session: Row,
  messages: Rows,
  parts: Rows,
  inbox: Rows,
  instructionState: Schema.NullOr(Row),
  instructionBlobs: Rows,
  instructionEntries: Rows,
  eventSequence: Schema.NullOr(Row),
})
export type Seed = typeof Seed.Type

export const WireError = Schema.Struct({
  tag: Schema.String,
  message: Schema.String,
  fields: Schema.Record(Schema.String, Schema.Unknown),
})
export type WireError = typeof WireError.Type

const WireEvent = Schema.Struct({
  definition: Schema.String,
  data: Schema.Unknown,
  id: Schema.String,
  metadata: Schema.optional(Schema.Record(Schema.String, Schema.Unknown)),
})

export const Message = Schema.Union([
  Schema.Struct({
    type: Schema.Literal("drain"),
    sessionID: Schema.String,
    force: Schema.Boolean,
    scope: Schema.Literals(["input", "steer"]),
    continuation: Schema.optional(Schema.Struct({ step: Schema.Number })),
    stepped: Schema.optional(Schema.Boolean),
    seed: Seed,
  }),
  Schema.Struct({ type: Schema.Literal("inbox"), event: WireEvent }),
  Schema.Struct({ type: Schema.Literal("cancel"), reason: Schema.String }),
  Schema.Struct({ type: Schema.Literal("shutdown") }),
  Schema.Struct({
    type: Schema.Literal("event"),
    definition: Schema.String,
    data: Schema.Unknown,
    id: Schema.String,
    metadata: Schema.optional(Schema.Record(Schema.String, Schema.Unknown)),
    location: Schema.optional(Schema.Record(Schema.String, Schema.Unknown)),
    blobs: Schema.optional(Rows),
    titleExpectedSequence: Schema.optional(Schema.Number),
  }),
  Schema.Struct({
    type: Schema.Literal("drained"),
    result: Schema.optional(Schema.Record(Schema.String, Schema.Unknown)),
    error: Schema.optional(WireError),
    interrupted: Schema.optional(Schema.Boolean),
  }),
  Schema.Struct({
    type: Schema.Literal("call"),
    id: Schema.Number,
    service: Schema.String,
    method: Schema.String,
    args: Schema.Array(Schema.Unknown),
  }),
  Schema.Struct({
    type: Schema.Literal("reply"),
    id: Schema.Number,
    ok: Schema.Boolean,
    value: Schema.optional(Schema.Unknown),
    error: Schema.optional(WireError),
  }),
])
export type Message = typeof Message.Type

/** Encodes one message as an NDJSON line, validating its shape. */
export const encode = (message: Message) => JSON.stringify(Schema.encodeUnknownSync(Message)(message))

/** Decodes one NDJSON line, validating its shape. */
export const decode = (line: string): Message => Schema.decodeUnknownSync(Message)(JSON.parse(line))

/** Carries a failure whose class this side cannot rebuild. */
export class RemoteError extends Schema.TaggedError<RemoteError>()("HarnessApi.RemoteError", {
  tag: Schema.String,
  detail: Schema.String,
}) {
  override get message() {
    return `${this.tag}: ${this.detail}`
  }
}

type Rebuildable = new (fields: never) => unknown
const rebuildable: Record<string, Rebuildable> = {
  "Permission.BlockedError": Permission.BlockedError as unknown as Rebuildable,
  "Permission.DeclinedError": Permission.DeclinedError as unknown as Rebuildable,
  "Permission.CorrectedError": Permission.CorrectedError as unknown as Rebuildable,
  "SessionInbox.LifecycleConflict": SessionInbox.LifecycleConflict as unknown as Rebuildable,
}

/** Captures a failure's tagged class name and fields. */
export const encodeError = (error: unknown): WireError => {
  const record = (error && typeof error === "object" ? error : {}) as Record<string, unknown>
  const { _tag, message: _message, stack: _stack, cause: _cause, ...fields } = record
  return {
    tag: typeof _tag === "string" ? _tag : "Defect",
    message: error instanceof Error ? error.message : String(error),
    fields: JSON.parse(JSON.stringify(fields)),
  }
}

/** Rebuilds a failure from its wire form; classes outside the rebuildable set become RemoteError. */
export const decodeError = (wire: WireError): unknown => {
  const Class = rebuildable[wire.tag]
  return Class ? new Class(wire.fields as never) : new RemoteError({ tag: wire.tag, detail: wire.message })
}

export interface Channel {
  readonly send: (message: Message) => Effect.Effect<void>
  readonly incoming: Stream.Stream<Message>
  /** Ends this side's outgoing stream. */
  readonly close: Effect.Effect<void>
}

/** An in-memory pair of channels; every message crosses as its NDJSON line. */
export const duplex = (): { readonly adapter: Channel; readonly harness: Channel } => {
  const toHarness = Effect.runSync(Queue.unbounded<string>())
  const toAdapter = Effect.runSync(Queue.unbounded<string>())
  const side = (outgoing: Queue.Queue<string>, incoming: Queue.Queue<string>): Channel => ({
    send: (message) => Queue.offer(outgoing, encode(message)).pipe(Effect.asVoid),
    incoming: Stream.fromQueue(incoming).pipe(Stream.map(decode)),
    close: Queue.end(outgoing).pipe(Effect.asVoid),
  })
  return { adapter: side(toHarness, toAdapter), harness: side(toAdapter, toHarness) }
}

/** Wraps a channel so each message sent or received first passes through a hook; a hook may hold it. */
export const tap = (
  channel: Channel,
  hooks: {
    readonly sent?: (message: Message) => Effect.Effect<void>
    readonly received?: (message: Message) => Effect.Effect<void>
  },
): Channel => ({
  send: (message) => (hooks.sent ? hooks.sent(message) : Effect.void).pipe(Effect.andThen(channel.send(message))),
  incoming: channel.incoming.pipe(
    Stream.mapEffect((message) => (hooks.received ? hooks.received(message) : Effect.void).pipe(Effect.as(message))),
  ),
  close: channel.close,
})

const definitions = new Map<string, Event.Definition>()
// The events a harness turn produces that the interface layer republishes: session, shell and job events.
for (const definition of [
  ...SessionEvent.DurableDefinitions,
  ...SessionEvent.EphemeralDefinitions,
  ...Shell.Event.Definitions,
  ...Job.Event.Definitions,
] as Event.Definition[])
  definitions.set(
    definition.durable ? Event.versionedType(definition.type, definition.durable.version) : definition.type,
    definition,
  )

/** The wire name of an event definition: versioned for durable events, plain for ephemeral ones. */
export const definitionName = (definition: Event.Definition) =>
  definition.durable ? Event.versionedType(definition.type, definition.durable.version) : definition.type

/** Looks an event definition up by its wire name. */
export const definitionOf = (name: string) => definitions.get(name)
