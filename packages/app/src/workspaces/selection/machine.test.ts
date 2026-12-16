import { expect, test } from "bun:test"
import { defaultMachine } from "./machine"

test("the default machine is the only runner, else the last chosen, else Host", () => {
  expect(defaultMachine([], undefined)).toBe("host")
  expect(defaultMachine([], "wrk_runner_a")).toBe("host")
  expect(defaultMachine(["wrk_runner_a"], undefined)).toBe("wrk_runner_a")
  expect(defaultMachine(["wrk_runner_a"], "host")).toBe("wrk_runner_a")
  expect(defaultMachine(["wrk_runner_a", "wrk_runner_b"], undefined)).toBe("host")
  expect(defaultMachine(["wrk_runner_a", "wrk_runner_b"], "wrk_runner_b")).toBe("wrk_runner_b")
  expect(defaultMachine(["wrk_runner_a", "wrk_runner_b"], "host")).toBe("host")
  expect(defaultMachine(["wrk_runner_a", "wrk_runner_b"], "wrk_runner_gone")).toBe("host")
})
