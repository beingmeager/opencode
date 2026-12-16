import { NodeServices } from "@effect/platform-node"
import { LayerNode } from "@opencode/util/effect/layer-node"
import { Global } from "@opencode/util/global"
import { SessionRunnerLLM } from "@opencode/core/session/runner/llm"
import { AppProcess } from "@opencode/util/process"
import { Effect } from "effect"
import { existsSync, readFileSync } from "node:fs"
import path from "node:path"
import { InstancePlugins } from "@opencode/core/plugin/instance"
import { Location } from "@opencode/core/location"
import { sourceAssets } from "./assets"
import { Adapter } from "../adapter"
import { Claude } from "../claude"
import { Runner } from "../runner"
import { Runners } from "./runners"
import { HarnessExe } from "./harness-exe"
import { start } from "./process"
import { handler } from "./web-ui"

const program = Effect.scoped(
  Effect.gen(function* () {
    const passwordFile = process.env.OPENCODE_PASSWORD_FILE ?? "/run/secrets/opencode-password"
    const password = existsSync(passwordFile) ? readFileSync(passwordFile, "utf8").trim() : ""
    if (!password) return yield* Effect.fail(new Error(`password file ${passwordFile} is missing or empty`))
    const global = yield* Global.Service
    const assets = yield* sourceAssets(process.env.OPENCODE_APP_DIST ?? "/app/dist")
    const transform = yield* handler({ assets })
    if (process.env.OPENCODE_HOST_WORKSPACES)
      Location.runnerWorkspaces(Runner.entries(process.env).map(({ prefix, workspaceID }) => ({ prefix, workspaceID })))
    const server = yield* start(
      {
        app: { name: "opencode-host", version: "2.4.2", channel: "latest" },
        hostname: process.env.OPENCODE_HOSTNAME ?? "0.0.0.0",
        port: Number(process.env.OPENCODE_PORT ?? 11443),
        password,
        database: { path: path.resolve(global.data, "opencode.db") },
      },
      { onListen: () => Effect.succeed(Effect.void) },
      (app) => HarnessExe.transform(process.env.OPENCODE_HOST_RUNNER ? Runners.transform({ client: Runner.hostClient(process.env), password })(transform(app)) : transform(app)),
      undefined,
      [
        SessionRunnerLLM.node.replace(Adapter.node),
        ...Runner.overrides(process.env),
        ...(process.env.OPENCODE_HOST_RUNNER ? [InstancePlugins.node.replace(InstancePlugins.bound([Claude.plugin]))] : []),
      ],
    )
    console.log(`server listening on ${JSON.stringify(server.address)}`)
    return yield* Effect.never
  }),
)

program.pipe(
  Effect.provide(LayerNode.compile(LayerNode.group([Global.node, AppProcess.node]))),
  Effect.provide(NodeServices.layer),
  Effect.runPromise,
).catch((error) => {
  console.error(error)
  process.exit(1)
})
