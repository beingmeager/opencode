// Compiles the runner into a standalone windows x64 exe and prints its sha256.
import { createHash } from "node:crypto"
import path from "node:path"

const flag = process.argv.indexOf("--outfile")
const outfile = flag >= 0 ? process.argv[flag + 1] : undefined
if (!outfile) throw new Error("--outfile <path> is required")

const result = await Bun.build({
  entrypoints: [path.resolve(import.meta.dirname, "../src/main.ts")],
  format: "esm",
  minify: true,
  compile: { autoloadBunfig: false, autoloadDotenv: false, target: "bun-windows-x64", outfile: path.resolve(outfile) },
})
if (!result.success) {
  for (const log of result.logs) console.error(log)
  process.exit(1)
}
console.log(createHash("sha256").update(await Bun.file(path.resolve(outfile)).bytes()).digest("hex"))
