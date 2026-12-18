import { describe, expect, test } from "bun:test"
import { parseOptions } from "../src/options.ts"

describe("parseOptions", () => {
  test("uses an empty provider rule list by default", () => {
    expect(parseOptions({}).options).toEqual({ rules: [], queueTimeoutMs: 240_000 })
  })

  test("rejects a configuration that is not an object", () => {
    expect(() => parseOptions("nvidia")).toThrow("config must be an object")
    expect(() => parseOptions(null)).toThrow("config must be an object")
    expect(() => parseOptions([])).toThrow("config must be an object")
  })

  test("rejects a rules container that is not an array", () => {
    expect(() => parseOptions({ rules: {} })).toThrow("rules must be an array")
    expect(() => parseOptions({ rules: null })).toThrow("rules must be an array")
  })

  test("reports unknown fields and keeps the rule", () => {
    const parsed = parseOptions({
      unknownField: "ignored",
      rules: [{ providerID: "nvidia", futureField: true }],
    })

    expect(parsed.options.rules).toHaveLength(1)
    expect(parsed.options.rules[0]?.providerID).toBe("nvidia")
    expect(parsed.issues.map((issue) => issue.message)).toEqual([
      "ignoring unknown field(s): unknownField",
      "ignoring unknown field(s): futureField",
    ])
  })

  test("parses independent provider rules", () => {
    const parsed = parseOptions({
      queueTimeoutMs: 30_000,
      rules: [
        {
          providerID: "nvidia",
          enabled: 1,
          requestsPerMinute: 38,
          maxConcurrent: 8,
          concurrencyScope: "root-session",
          includeSubagents: true,
        },
        {
          providerID: "zai",
          enabled: 0,
          requestsPerMinute: 0,
          maxConcurrent: 1,
          concurrencyScope: "provider",
          includeSubagents: false,
        },
      ],
    })

    expect(parsed.issues).toEqual([])
    expect(parsed.options.queueTimeoutMs).toBe(30_000)
    expect(parsed.options.rules).toHaveLength(2)
    expect(parsed.options.rules[0]).toEqual({
      providerID: "nvidia",
      enabled: 1,
      requestsPerMinute: 38,
      maxConcurrent: 8,
      concurrencyScope: "root-session",
      includeSubagents: true,
    })
    expect(parsed.options.rules[1]).toEqual({
      providerID: "zai",
      enabled: 0,
      requestsPerMinute: 0,
      maxConcurrent: 1,
      concurrencyScope: "provider",
      includeSubagents: false,
    })
  })

  test("defaults enabled limits and scopes", () => {
    const parsed = parseOptions({
      rules: [{ providerID: "example" }],
    })

    expect(parsed.issues).toEqual([])
    expect(parsed.options.rules[0]).toEqual({
      providerID: "example",
      enabled: 1,
      requestsPerMinute: 0,
      maxConcurrent: 0,
      concurrencyScope: "provider",
      includeSubagents: true,
    })
  })

  test("keeps the first rule of a duplicated provider", () => {
    const parsed = parseOptions({
      rules: [
        { providerID: "nvidia", requestsPerMinute: 38 },
        { providerID: "nvidia", requestsPerMinute: 1 },
      ],
    })

    expect(parsed.options.rules).toHaveLength(1)
    expect(parsed.options.rules[0]?.requestsPerMinute).toBe(38)
    expect(parsed.issues).toEqual([
      {
        path: "rules[1].providerID",
        message: 'duplicate providerID "nvidia", so this rule was ignored',
      },
    ])
  })

  test("drops only the rule that has an invalid value", () => {
    const parsed = parseOptions({
      rules: [
        { providerID: "nvidia", requestsPerMinute: 38 },
        { providerID: "broken", enabled: 2 },
        { providerID: "zai", maxConcurrent: 1 },
      ],
    })

    expect(parsed.options.rules.map((rule) => rule.providerID)).toEqual(["nvidia", "zai"])
    expect(parsed.issues).toEqual([
      {
        path: "rules[1].enabled",
        message: "must be 0 or 1, so this rule was ignored",
      },
    ])
  })

  test("reports an invalid rule value", () => {
    const cases: Array<[unknown, string]> = [
      [{ providerID: "" }, "rules[0].providerID"],
      [{ providerID: "x", enabled: 2 }, "rules[0].enabled"],
      [{ providerID: "x", requestsPerMinute: -1 }, "rules[0].requestsPerMinute"],
      [
        { providerID: "x", requestsPerMinute: Number.MAX_SAFE_INTEGER + 1 },
        "rules[0].requestsPerMinute",
      ],
      [{ providerID: "x", maxConcurrent: 1.5 }, "rules[0].maxConcurrent"],
      [{ providerID: "x", concurrencyScope: "global" }, "rules[0].concurrencyScope"],
      [{ providerID: "x", includeSubagents: "yes" }, "rules[0].includeSubagents"],
      [{ providerID: "x", enabled: null }, "rules[0].enabled"],
      [{ providerID: "x", requestsPerMinute: null }, "rules[0].requestsPerMinute"],
      [{ providerID: "x", maxConcurrent: null }, "rules[0].maxConcurrent"],
      [{ providerID: "x", concurrencyScope: null }, "rules[0].concurrencyScope"],
      [{ providerID: "x", includeSubagents: null }, "rules[0].includeSubagents"],
    ]

    for (const [rule, path] of cases) {
      const parsed = parseOptions({ rules: [rule] })
      expect(parsed.options.rules).toHaveLength(0)
      expect(parsed.issues).toHaveLength(1)
      expect(parsed.issues[0]?.path).toBe(path)
      expect(parsed.issues[0]?.message).toContain("this rule was ignored")
    }
  })

  test("reports a rule that is not an object", () => {
    const parsed = parseOptions({ rules: ["nvidia"] })

    expect(parsed.options.rules).toHaveLength(0)
    expect(parsed.issues).toEqual([
      { path: "rules[0]", message: "must be an object, so this rule was ignored" },
    ])
  })

  test("uses the default queue timeout when the configured one is invalid", () => {
    for (const value of [0, null, -1, 240_001, 1.5]) {
      const parsed = parseOptions({ queueTimeoutMs: value, rules: [] })

      expect(parsed.options.queueTimeoutMs).toBe(240_000)
      expect(parsed.issues).toHaveLength(1)
      expect(parsed.issues[0]?.path).toBe("queueTimeoutMs")
      expect(parsed.issues[0]?.message).toContain("using 240000 instead")
    }
  })
})
