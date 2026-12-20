export * as HarnessExe from "./harness-exe"

import { Effect } from "effect"
import { HttpServerRequest, HttpServerResponse } from "effect/http"
import { createHash } from "node:crypto"
import { existsSync, readFileSync } from "node:fs"
import type { Transform } from "./process"

const harness = process.env.OPENCODE_HARNESS_EXE ?? "/opt/harness/harness.exe"
const claude = process.env.OPENCODE_CLAUDE_EXE ?? "/opt/harness/claude.exe"
const runner = process.env.OPENCODE_RUNNER_EXE ?? "/opt/harness/runner.exe"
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
export const runnerSha256 = load(runner)

/** Serves the harness, claude and runner images unauthenticated at `/harness/<sha256>.exe`, and the runner's hash at `/harness/runner.sha256`, ahead of the wrapped app. */
export const transform: Transform = (app) =>
  Effect.gen(function* () {
    const request = yield* HttpServerRequest.HttpServerRequest
    if (request.method === "GET") {
      const pathname = new URL(request.url, "http://localhost").pathname
      if (pathname === "/harness/runner.sha256" && runnerSha256)
        return HttpServerResponse.text(runnerSha256, { contentType: "text/plain" })
      const served = /^\/harness\/([0-9a-f]{64})\.exe$/.exec(pathname)
      const bytes = served && files.get(served[1]!)
      if (bytes) return HttpServerResponse.raw(bytes, { contentType: "application/octet-stream" })
    }
    return yield* app
  })
