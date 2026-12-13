import { Effect } from "effect"
import { main } from "./harness"

Effect.runPromise(main as Effect.Effect<never>).catch((error) => {
  console.error(error)
  process.exit(1)
})
