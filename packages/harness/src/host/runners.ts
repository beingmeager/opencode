export * as Runners from "./runners"

import { ServerAuth } from "@opencode/server/auth"
import { authorizedRequest, unauthorizedResponse } from "@opencode/server/middleware/authorization"
import { Effect, Option, Stream } from "effect"
import { HttpServerRequest, HttpServerResponse } from "effect/http"
import { mkdir } from "node:fs/promises"
import path from "node:path"
import { workspaceIDOf, type Link } from "../runner"
import type { Transform } from "./process"

const json = (body: unknown, status = 200) => HttpServerResponse.jsonUnsafe(body, { status })

/** Serves the connected runners, their folders and folder creation at `/api/runner`, ahead of the wrapped app. */
export const transform = (input: { readonly client: Link; readonly password: string }): Transform => {
  const auth = ServerAuth.Config.of({ password: Option.some(input.password), username: "opencode" })
  const find = (workspaceID: string | null | undefined) =>
    input.client.runners().find((runner) => workspaceIDOf(runner.provider, runner.root) === workspaceID)
  return (app) =>
    Effect.gen(function* () {
      const request = yield* HttpServerRequest.HttpServerRequest
      const url = new URL(request.url, "http://localhost")
      if (!url.pathname.startsWith("/api/runner")) return yield* app
      const get = request.method === "GET"
      const post = request.method === "POST"
      if (
        !(
          (get && (url.pathname === "/api/runner" || url.pathname === "/api/runner/folders")) ||
          (post && url.pathname === "/api/runner/folder")
        )
      )
        return yield* app
      if (!(yield* authorizedRequest(request, auth))) return unauthorizedResponse(request)

      if (url.pathname === "/api/runner")
        return json(
          input.client.runners().map((runner) => ({
            name: runner.provider,
            workspaceID: workspaceIDOf(runner.provider, runner.root),
            roots: runner.roots,
          })),
        )

      if (url.pathname === "/api/runner/folders") {
        const runner = find(url.searchParams.get("workspaceID"))
        const target = url.searchParams.get("path")
        if (!runner || !target) return json({ error: "unknown runner or missing path" }, 400)
        const listed = yield* Effect.scoped(
          Effect.gen(function* () {
            const workspace = path.win32.join(runner.root, ".auth")
            const handle = yield* input.client.exec({
              provider: runner.provider,
              workspace,
              program: "fs-worker",
              args: [],
              cwd: workspace,
              env: {},
            })
            yield* handle.stdin(Buffer.from(`${JSON.stringify({ id: 1, path: target, op: "folders" })}\n`))
            const line = yield* handle.output.pipe(
              Stream.filter((chunk) => chunk.stream === "stdout"),
              Stream.map((chunk) => chunk.bytes),
              Stream.decodeText(),
              Stream.splitLines,
              Stream.runHead,
            )
            return Option.isSome(line) ? (JSON.parse(line.value) as { ok: boolean; result?: unknown }) : { ok: false }
          }),
        ).pipe(Effect.catchCause(() => Effect.succeed({ ok: false } as { ok: boolean; result?: unknown })))
        if (listed.ok) return json(listed.result)
        if (path.win32.parse(target).root.toLowerCase() === target.toLowerCase())
          return json(runner.roots.map((root) => ({ name: root })))
        return json({ error: "folders failed" }, 502)
      }

      const body = (yield* request.json) as { workspaceID?: string; path?: string }
      if (typeof body.path !== "string" || body.path === "") return json({ error: "path required" }, 400)
      if (body.workspaceID === undefined) {
        yield* Effect.tryPromise(() => mkdir(body.path!, { recursive: true }))
        return json({})
      }
      const runner = find(body.workspaceID)
      if (!runner) return json({ error: "unknown runner" }, 404)
      yield* input.client.mkdir(runner.provider, body.path)
      return json({})
    }).pipe(Effect.catchCause((cause) => Effect.succeed(json({ error: String(cause) }, 500))))
}
