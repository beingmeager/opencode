import type { ServerSDK } from "@/runtime/server/client"
import { ServerConnection } from "@/runtime/server/registry"
import { useGlobal } from "@/runtime/server/runtime"

export const HOST = "host"

export type Runner = { name: string; workspaceID: string; roots: string[] }

const STORAGE_KEY = "opencode.project.machine"

/** The machine the dialog opens on: the only runner, else the last chosen one while it is still Host or connected, else Host. */
export function defaultMachine(runners: ReadonlyArray<string>, last: string | undefined): string {
  if (runners.length === 1) return runners[0]

  return last && runners.includes(last) ? last : HOST
}

export function lastMachine() {
  try {
    return globalThis.localStorage?.getItem(STORAGE_KEY) ?? undefined
  } catch {
    return undefined
  }
}

export function rememberMachine(machine: string) {
  try {
    globalThis.localStorage?.setItem(STORAGE_KEY, machine)
  } catch {}
}

/** The machine a project lives on: the workspace id before `~` in its id, Host without one. */
export function projectMachine(projectID: string) {
  const split = projectID.indexOf("~")

  return split < 0 ? HOST : projectID.slice(0, split)
}

/** The workspace id of a project, undefined on Host. */
export function projectWorkspace(projectID?: string) {
  const machine = projectID === undefined ? HOST : projectMachine(projectID)

  return machine === HOST ? undefined : machine
}

export function windowsPath(path: string) {
  return path.replaceAll("/", "\\")
}

/** The harness routes that list runners, list a runner's folders and make folders. */
export function createMachineClient(http: { url: string; password?: string }, fetcher: typeof fetch = globalThis.fetch) {
  const base = http.url.endsWith("/") ? http.url : `${http.url}/`

  const call = async <T>(path: string, query?: Record<string, string>, body?: unknown, signal?: AbortSignal) => {
    const url = new URL(path, base)
    Object.entries(query ?? {}).forEach(([key, value]) => url.searchParams.set(key, value))

    const response = await fetcher(url.href, {
      method: body === undefined ? "GET" : "POST",
      signal,
      headers: {
        ...(http.password ? { Authorization: `Basic ${btoa(`opencode:${http.password}`)}` } : {}),
        ...(body === undefined ? {} : { "Content-Type": "application/json" }),
      },
      body: body === undefined ? undefined : JSON.stringify(body),
    })

    if (!response.ok) throw new Error(`${path} failed with ${response.status}`)

    return (await response.json().catch(() => undefined)) as T
  }

  return {
    runners: () => call<Runner[]>("api/runner"),
    folders: (workspaceID: string, path: string, signal?: AbortSignal) =>
      call<Array<{ name: string }>>("api/runner/folders", { workspaceID, path: windowsPath(path) }, undefined, signal),
    mkdir: (path: string, workspaceID?: string) =>
      call("api/runner/folder", undefined, { path: workspaceID ? windowsPath(path) : path, workspaceID }),
  }
}

/** A server SDK whose location and folder listing read a runner's filesystem, for the folder tree. */
export function createRunnerSDK(sdk: ServerSDK, client: ReturnType<typeof createMachineClient>, runner: Runner) {
  const api = Object.create(sdk.api, {
    location: {
      value: { get: async () => ({ directory: runner.roots[0], workspaceID: runner.workspaceID }) },
    },
    file: {
      value: {
        list: async (input: { path: string }, options?: { signal?: AbortSignal }) => ({
          data: (await client.folders(runner.workspaceID, input.path, options?.signal)).map((entry) => ({
            path: entry.name,
            type: "directory" as const,
          })),
          location: { directory: input.path },
        }),
      },
    },
  })

  return Object.create(sdk, { api: { value: api } }) as ServerSDK
}

/** Registers each directory as a project on one runner machine and marks it used. */
export function useMachineProjectAdd() {
  const global = useGlobal()

  return (conn: ServerConnection.Any, directories: string[], workspaceID: string) =>
    Promise.all(directories.map((directory) => global.serverCtx(ServerConnection.key(conn))?.projects.add(directory, workspaceID)))
}

/** The workspace id of the project holding a directory, undefined on Host or when no project holds it. */
export function directoryWorkspace(ctx: { projects: { forDirectory(directory: string): { id: string } | undefined } } | undefined, directory: string) {
  return projectWorkspace(ctx?.projects.forDirectory(directory)?.id)
}
