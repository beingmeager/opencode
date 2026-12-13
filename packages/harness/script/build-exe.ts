import { createHash } from "node:crypto"
import path from "node:path"
import type { BunPlugin } from "bun"
import { resolveOpencodePty } from "../../cli/script/opencode-pty"
import { bundledModelsSnapshot, modelsSnapshotPlugin } from "../../core/script/models-snapshot"

const flag = process.argv.indexOf("--outfile")
const outfile = flag >= 0 ? process.argv[flag + 1] : undefined
if (!outfile) throw new Error("--outfile <path> is required")

const pty = await resolveOpencodePty({ platform: "win32", arch: "x64" })
const plugins: BunPlugin[] = [
  {
    name: "opencode-pty-binary",
    setup(build) {
      build.onLoad({ filter: /persistent-pty[/\\]pty-binding\.ts$/ }, () => ({
        loader: "js",
        contents: pty
          ? `import file from ${JSON.stringify(pty.source)} with { type: "file" }
export default { path: file, version: ${JSON.stringify(pty.version)}, sha256: ${JSON.stringify(pty.sha256)} }`
          : "export default undefined",
      }))
    },
  },
  {
    name: "parcel-watcher-binding",
    setup(build) {
      build.onLoad({ filter: /filesystem[/\\]watcher-binding\.ts$/ }, () => ({
        contents: `export default () => require("@parcel/watcher-win32-x64")`,
        loader: "js",
      }))
    },
  },
  {
    name: "iroh-binding",
    setup(build) {
      build.onLoad({ filter: /machine[/\\]iroh-binding\.ts$/ }, () => ({
        contents: `export default async () => require("@number0/iroh-win32-x64-msvc")`,
        loader: "js",
      }))
    },
  },
  {
    name: "ws-named-reexports",
    setup(build) {
      build.onLoad({ filter: /platform-node-shared[/\\]dist[/\\]NodeWS\.js$/ }, () => ({
        contents:
          'export { createWebSocketStream, extension, Receiver, Sender, subprotocol, WebSocket, WebSocketServer } from "ws"',
        loader: "js",
      }))
    },
  },
  modelsSnapshotPlugin(await bundledModelsSnapshot()),
]

const result = await Bun.build({
  entrypoints: [path.resolve(import.meta.dirname, "../src/entry.ts")],
  plugins,
  external: ["node-gyp"],
  format: "esm",
  minify: true,
  compile: { autoloadBunfig: false, autoloadDotenv: false, target: "bun-windows-x64", outfile: path.resolve(outfile) },
})
if (!result.success) {
  for (const log of result.logs) console.error(log)
  process.exit(1)
}
console.log(createHash("sha256").update(await Bun.file(path.resolve(outfile)).bytes()).digest("hex"))
