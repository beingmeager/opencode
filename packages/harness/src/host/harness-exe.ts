export * as HarnessExe from "./harness-exe"

import { Effect } from "effect"
import { HttpServerRequest, HttpServerResponse } from "effect/http"
import { createHash } from "node:crypto"
import { existsSync, readFileSync } from "node:fs"
import type { Transform } from "./process"

const file = process.env.OPENCODE_HARNESS_EXE ?? "/opt/harness/harness.exe"
const bytes = existsSync(file) ? readFileSync(file) : undefined

export const sha256 = bytes && createHash("sha256").update(bytes).digest("hex")

/** Serves the harness image unauthenticated at `/harness/<sha256>.exe`, ahead of the wrapped app. */
export const transform: Transform = (app) =>
  Effect.gen(function* () {
    const request = yield* HttpServerRequest.HttpServerRequest
    if (bytes && request.method === "GET" && new URL(request.url, "http://localhost").pathname === `/harness/${sha256}.exe`)
      return HttpServerResponse.raw(bytes, { contentType: "application/octet-stream" })
    return yield* app
  })
