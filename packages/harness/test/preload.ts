// HarnessExe reads its image paths at import time, before any test file runs.
import { mkdtempSync, writeFileSync } from "node:fs"
import { tmpdir } from "node:os"
import path from "node:path"

const images = mkdtempSync(path.join(tmpdir(), "harness-images-"))
process.env.OPENCODE_CLAUDE_EXE = path.join(images, "claude.exe")
process.env.OPENCODE_HARNESS_EXE = path.join(images, "harness.exe")
process.env.OPENCODE_RUNNER_EXE = path.join(images, "runner.exe")
writeFileSync(process.env.OPENCODE_CLAUDE_EXE, "claude image bytes")
writeFileSync(process.env.OPENCODE_HARNESS_EXE, "harness image bytes")
writeFileSync(process.env.OPENCODE_RUNNER_EXE, "runner image bytes")
