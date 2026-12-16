import path from "path"
import { afterEach, beforeEach, describe, expect, test } from "bun:test"
import { Effect, Layer } from "effect"
import { AppNodeBuilder } from "@opencode/core/effect/app-node-builder"
import { Database } from "@opencode/core/database/database"
import { storedAbsolutePath } from "@opencode/core/database/path"
import { Environment, makeMemoryDriver } from "@opencode/core/environment/index"
import { FileAccess } from "@opencode/core/file-access"
import { Location } from "@opencode/core/location"
import { Permission } from "@opencode/core/permission"
import { Project } from "@opencode/core/project"
import { AbsolutePath } from "@opencode/core/schema"
import { Workspace } from "@opencode/core/workspace"
import { WorkspaceDriver } from "@opencode/core/workspace/driver"
import { LayerNode } from "@opencode/util/effect/layer-node"
import { location } from "./fixture/location"
import { it as live, testEffect } from "./lib/effect"
import { permissionLayer } from "./lib/permission"

const memory = makeMemoryDriver()

const runnerDriver = WorkspaceDriver.make({
  create: ({ workspaceID }) => Effect.succeed({ binding: { workspaceID } }),
  connect: () => Effect.succeed(memory),
  suspendForIdle: () => Effect.void,
  destroy: () => Effect.void,
  options: { path: path.win32, shell: "powershell" },
})

const workspaces = testEffect(
  AppNodeBuilder.build(
    LayerNode.group([Database.node, Workspace.configured({ idleThreshold: "5 minutes", pollInterval: "1 minute" })]),
    [WorkspaceDriver.node.replace(WorkspaceDriver.registryNode({ runner: runnerDriver }))],
  ),
)

describe("runner workspace driver options", () => {
  workspaces.effect("Workspace.connect carries the driver's options", () =>
    Effect.gen(function* () {
      const workspace = yield* Workspace.Service
      const workspaceID = yield* workspace.create({ provider: "runner" })
      const driver = yield* workspace.connect(workspaceID)
      expect(driver.options?.shell).toBe("powershell")
      expect(driver.options?.path).toBe(path.win32)
    }),
  )
})

const resolveIn = (rules: typeof path.posix, directory: string) =>
  Effect.provide(
    LayerNode.compile(FileAccess.node, {
      replacements: [
        Environment.node.replace(
          Layer.succeed(
            Environment.Service,
            Environment.make(Environment.localID, { ...memory, options: { path: rules } }),
          ),
        ),
        Permission.node.replace(permissionLayer()),
        Location.node.replace(
          Layer.succeed(
            Location.Service,
            Location.Service.of(
              location(
                { directory: AbsolutePath.make(directory) },
                { projectDirectory: AbsolutePath.make(directory) },
              ),
            ),
          ),
        ),
      ],
    }),
  )

describe("FileAccess.resolve with the environment's path rules", () => {
  live.live("resolves a relative path under a Windows directory with win32 rules", () =>
    Effect.gen(function* () {
      const access = yield* FileAccess.Service
      const target = yield* access.resolve({ path: "a.txt" })
      expect(target.absolute).toBe(AbsolutePath.make("C:\\services-ai\\dev-sessions\\bt-a\\a.txt"))
      expect(target.externalDirectory).toBeUndefined()
    }).pipe(resolveIn(path.win32, "C:\\services-ai\\dev-sessions\\bt-a")),
  )

  live.live("resolves a relative path under a POSIX directory with posix rules", () =>
    Effect.gen(function* () {
      const access = yield* FileAccess.Service
      const target = yield* access.resolve({ path: "a.txt" })
      expect(target.absolute).toBe(AbsolutePath.make("/srv/ws/bt-a/a.txt"))
      expect(target.externalDirectory).toBeUndefined()
    }).pipe(resolveIn(path.posix, "/srv/ws/bt-a")),
  )
})

const resolved: string[] = []
const projectLayer = Layer.succeed(
  Project.Service,
  Project.Service.of({
    list: () => Effect.succeed([]),
    update: () => Effect.die("not implemented"),
    activate: () => Effect.void,
    sweep: () => Effect.void,
    resolve: (directory) =>
      Effect.sync(() => {
        resolved.push(directory)
        return {
          id: Project.ID.make("project"),
          directory: AbsolutePath.make(directory),
          canonical: AbsolutePath.make(directory),
        }
      }),
  }),
)
const workspaceID = Workspace.ID.make("wrk_runner")
const runnerDirectory = AbsolutePath.make("c:\\Services-AI\\dev-sessions\\bt-a")
const located = testEffect(
  AppNodeBuilder.build(Location.boundNode({ directory: runnerDirectory }), [Project.node.replace(projectLayer)]),
)

afterEach(() => {
  Location.runnerWorkspaces([])
  resolved.splice(0)
})

describe("runner Locations", () => {
  describe("with a runner prefix", () => {
    beforeEach(() => Location.runnerWorkspaces([{ prefix: "C:\\services-ai\\dev-sessions\\", workspaceID }]))

    located.effect("a directory under a runner prefix gets the workspace and the global project", () =>
      Effect.gen(function* () {
        const service = yield* Location.Service
        expect(service.workspaceID).toBe(workspaceID)
        expect(service.project.id).toBe(Project.ID.global)
        expect(service.project.directory).toBe(runnerDirectory)
        expect(service.vcs).toBeUndefined()
        expect(resolved).toEqual([])
      }),
    )
  })

  located.effect("a host without OPENCODE_HOST_WORKSPACES gives every session no workspaceID", () =>
    Effect.gen(function* () {
      const service = yield* Location.Service
      expect(service.workspaceID).toBeUndefined()
      expect(resolved).toEqual(process.platform === "win32" ? [runnerDirectory] : [])
    }),
  )
})

test("a runner directory is a storable absolute path on any host platform", () => {
  expect(storedAbsolutePath("C:\\services-ai\\dev-sessions\\bt")).toBeDefined()
  expect(storedAbsolutePath("\\\\server\\share\\bt")).toBeDefined()
})
