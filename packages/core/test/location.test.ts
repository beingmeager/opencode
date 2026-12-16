import { describe, expect } from "bun:test"
import { eq } from "drizzle-orm"
import { Effect, Layer } from "effect"
import { AppNodeBuilder } from "@opencode/core/effect/app-node-builder"
import { Location } from "@opencode/core/location"
import { Project } from "@opencode/core/project"
import { AbsolutePath } from "@opencode/core/schema"
import { Bus } from "@opencode/core/bus"
import { Database } from "@opencode/core/database/database"
import { ProjectTable } from "@opencode/core/project/sql"
import { Workspace } from "@opencode/core/workspace"
import { LayerNode } from "@opencode/util/effect/layer-node"
import { testEffect } from "./lib/effect"

const ref = { directory: AbsolutePath.make("/repo/packages/app") }
const projectLayer = Layer.succeed(
  Project.Service,
  Project.Service.of({
    list: () => Effect.succeed([]),
    update: () => Effect.die("not implemented"),
    activate: () => Effect.void,
    sweep: () => Effect.void,
    resolve: () =>
      Effect.succeed({
        id: Project.ID.make("project"),
        directory: AbsolutePath.make("/repo"),
        canonical: AbsolutePath.make("/main/repo"),
        vcs: { type: "git", store: AbsolutePath.make("/repo/.git") },
      }),
  }),
)
const it = testEffect(AppNodeBuilder.build(Location.boundNode(ref), [Project.node.replace(projectLayer)]))

describe("Location", () => {
  it.effect("resolves the current project and vcs information", () =>
    Effect.gen(function* () {
      const location = yield* Location.Service

      expect(location.directory).toBe(AbsolutePath.make("/repo/packages/app"))
      expect(location.workspaceID).toBeUndefined()
      expect(location.project.id).toBe(Project.ID.make("project"))
      expect(location.project.directory).toBe(AbsolutePath.make("/repo"))
      expect(location.project.canonical).toBe(AbsolutePath.make("/main/repo"))
      expect(location.vcs).toEqual({
        type: "git",
        store: AbsolutePath.make("/repo/.git"),
      })
    }),
  )
})

const machineID = Workspace.ID.make("wrk_runner_machine")
const runnerFolder = AbsolutePath.make("C:\\_repo\\rm-gate")
const onMachine = (ref: Location.Ref) =>
  testEffect(
    AppNodeBuilder.build(LayerNode.group([Location.boundNode(ref), Project.node, Database.node, Bus.node])),
  )
const workspaceLocated = onMachine({ directory: runnerFolder, workspaceID: machineID })
const windowsLocated = onMachine({ directory: runnerFolder })

describe("Location on a machine", () => {
  workspaceLocated.effect("a workspace location gets a <workspaceID>~ project at its Windows path and no host row", () =>
    Effect.gen(function* () {
      const location = yield* Location.Service
      const projects = yield* Project.Service

      expect(location.workspaceID).toBe(machineID)
      expect(location.project.id.startsWith(`${machineID}~`)).toBe(true)
      expect(location.project.directory).toBe(runnerFolder)
      expect(location.project.canonical).toBe(runnerFolder)
      const rows = (yield* projects.list({ archived: true })).filter((item) => item.id !== Project.ID.global)
      expect(rows.map((item) => [item.id, item.canonical])).toEqual([[location.project.id, runnerFolder]])
    }),
  )

  workspaceLocated.effect("sweep leaves a workspace project alone", () =>
    Effect.gen(function* () {
      const location = yield* Location.Service
      const projects = yield* Project.Service
      const db = (yield* Database.Service).db
      expect(location.project.id.startsWith(`${machineID}~`)).toBe(true)
      yield* db.update(ProjectTable).set({ time_updated: 1, time_active: 1 }).where(eq(ProjectTable.id, location.project.id)).run()

      yield* projects.sweep()

      const row = (yield* projects.list({ archived: true })).find((item) => item.id === location.project.id)
      expect(row?.time.archived).toBeUndefined()
    }),
  )

  if (process.platform !== "win32")
    windowsLocated.effect("a Windows path without a workspace gets the global project and no row", () =>
      Effect.gen(function* () {
        const location = yield* Location.Service
        const projects = yield* Project.Service

        expect(location.workspaceID).toBeUndefined()
        expect(location.project.id).toBe(Project.ID.global)
        expect((yield* projects.list({ archived: true })).filter((item) => item.id !== Project.ID.global)).toEqual([])
      }),
    )
})
