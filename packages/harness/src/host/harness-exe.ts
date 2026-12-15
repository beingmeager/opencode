export * as HarnessExe from "./harness-exe"

import { Effect } from "effect"
import { HttpServerRequest, HttpServerResponse } from "effect/http"
import { createHash } from "node:crypto"
import { existsSync, readFileSync } from "node:fs"
import type { Transform } from "./process"

const harness = process.env.OPENCODE_HARNESS_EXE ?? "/opt/harness/harness.exe"
const claude = process.env.OPENCODE_CLAUDE_EXE ?? "/opt/harness/claude.exe"
const files = new Map<string, Buffer>()

const load = (file: string) => {
  if (!existsSync(file)) return undefined
  const bytes = readFileSync(file)
  const sha256 = createHash("sha256").update(bytes).digest("hex")
  files.set(sha256, bytes)
  return sha256
}

export const sha256 = load(harness)
export const claudeSha256 = load(claude)

/** Serves the harness and claude images unauthenticated at `/harness/<sha256>.exe`, ahead of the wrapped app. */
export const transform: Transform = (app) =>
  Effect.gen(function* () {
    const request = yield* HttpServerRequest.HttpServerRequest
    if (request.method === "GET") {
      const served = /^\/harness\/([0-9a-f]{64})\.exe$/.exec(new URL(request.url, "http://localhost").pathname)
      const bytes = served && files.get(served[1]!)
      if (bytes) return HttpServerResponse.raw(bytes, { contentType: "application/octet-stream" })
    }
    return yield* app
  })
