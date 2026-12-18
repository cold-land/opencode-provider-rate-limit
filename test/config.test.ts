import { afterAll, beforeAll, describe, expect, test } from "bun:test"
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises"
import os from "node:os"
import path from "node:path"
import {
  BUILTIN_CONFIG,
  loadConfig,
  resolveConfigDirectory,
  resolveConfigPath,
} from "../src/config.ts"
import { CONFIG_FILENAME } from "../src/constants.ts"

let root: string

beforeAll(async () => {
  root = await mkdtemp(path.join(os.tmpdir(), "prl-config-test-"))
})

afterAll(async () => {
  await rm(root, { recursive: true, force: true })
})

describe("resolveConfigDirectory", () => {
  test("prefers OPENCODE_CONFIG_DIR", () => {
    const explicit = path.join(root, "explicit")
    expect(resolveConfigDirectory({ env: { OPENCODE_CONFIG_DIR: explicit } })).toBe(
      path.resolve(explicit),
    )
  })

  test("appends the app directory to XDG_CONFIG_HOME", () => {
    const xdg = path.join(root, "xdg")
    expect(resolveConfigDirectory({ env: { XDG_CONFIG_HOME: xdg } })).toBe(
      path.join(xdg, "opencode"),
    )
  })

  test("falls back to the home config directory", () => {
    const home = path.join(root, "home")
    expect(resolveConfigDirectory({ env: {}, homeDir: home })).toBe(
      path.join(home, ".config", "opencode"),
    )
  })

  test("ignores blank environment variables", () => {
    const home = path.join(root, "blank-home")
    expect(
      resolveConfigDirectory({ env: { OPENCODE_CONFIG_DIR: "  ", XDG_CONFIG_HOME: "" }, homeDir: home }),
    ).toBe(path.join(home, ".config", "opencode"))
  })

  test("resolves the configuration file path", () => {
    const explicit = path.join(root, "explicit-path")
    expect(resolveConfigPath({ env: { OPENCODE_CONFIG_DIR: explicit } })).toBe(
      path.join(path.resolve(explicit), CONFIG_FILENAME),
    )
  })
})

describe("loadConfig", () => {
  test("creates the configuration file with the built-in default when it is missing", async () => {
    const directory = path.join(root, "created")
    const loaded = await loadConfig({ env: { OPENCODE_CONFIG_DIR: directory } })

    expect(loaded.source).toBe("file")
    expect(loaded.created).toBe(true)
    expect(loaded.error).toBeUndefined()
    expect(loaded.path).toBe(path.join(directory, CONFIG_FILENAME))
    expect(loaded.options).toEqual(BUILTIN_CONFIG)

    const written = JSON.parse(await readFile(loaded.path, "utf8")) as unknown
    expect(written).toEqual(BUILTIN_CONFIG)
  })

  test("never overwrites an existing configuration file", async () => {
    const directory = path.join(root, "existing")
    await mkdir(directory, { recursive: true })
    const file = path.join(directory, CONFIG_FILENAME)
    await writeFile(
      file,
      JSON.stringify({ rules: [{ providerID: "custom", requestsPerMinute: 5 }] }),
      "utf8",
    )

    const loaded = await loadConfig({ env: { OPENCODE_CONFIG_DIR: directory } })

    expect(loaded.created).toBe(false)
    expect(loaded.source).toBe("file")
    expect(loaded.error).toBeUndefined()
    expect(loaded.options.rules).toHaveLength(1)
    expect(loaded.options.rules[0]?.providerID).toBe("custom")
    expect(loaded.options.rules[0]?.requestsPerMinute).toBe(5)
  })

  test("keeps every rule of a multi-provider configuration file", async () => {
    const directory = path.join(root, "multi")
    await mkdir(directory, { recursive: true })
    await writeFile(
      path.join(directory, CONFIG_FILENAME),
      JSON.stringify({
        queueTimeoutMs: 30_000,
        rules: [
          { providerID: "nvidia", requestsPerMinute: 38, maxConcurrent: 8 },
          { providerID: "zai", enabled: 0, maxConcurrent: 1, concurrencyScope: "provider" },
        ],
      }),
      "utf8",
    )

    const loaded = await loadConfig({ env: { OPENCODE_CONFIG_DIR: directory } })

    expect(loaded.source).toBe("file")
    expect(loaded.options.queueTimeoutMs).toBe(30_000)
    expect(loaded.options.rules.map((rule) => rule.providerID)).toEqual(["nvidia", "zai"])
    expect(loaded.options.rules[1]?.enabled).toBe(0)
  })

  test("falls back to the built-in default when the file is not valid JSON", async () => {
    const directory = path.join(root, "broken-json")
    await mkdir(directory, { recursive: true })
    await writeFile(path.join(directory, CONFIG_FILENAME), "{ not json", "utf8")

    const loaded = await loadConfig({ env: { OPENCODE_CONFIG_DIR: directory } })

    expect(loaded.source).toBe("builtin")
    expect(loaded.options).toEqual(BUILTIN_CONFIG)
    expect(loaded.error).toBeTruthy()
  })

  test("keeps the other rules when a single rule is invalid", async () => {
    const directory = path.join(root, "broken-rule")
    await mkdir(directory, { recursive: true })
    await writeFile(
      path.join(directory, CONFIG_FILENAME),
      JSON.stringify({
        rules: [
          { providerID: "nvidia", enabled: 2 },
          { providerID: "zai", requestsPerMinute: 5 },
        ],
      }),
      "utf8",
    )

    const loaded = await loadConfig({ env: { OPENCODE_CONFIG_DIR: directory } })

    expect(loaded.source).toBe("file")
    expect(loaded.error).toBeUndefined()
    expect(loaded.options.rules.map((rule) => rule.providerID)).toEqual(["zai"])
    expect(loaded.issues).toHaveLength(1)
    expect(loaded.issues[0]?.path).toBe("rules[0].enabled")
    expect(loaded.issues[0]?.message).toContain("must be 0 or 1")
  })

  test("falls back to the built-in default when the rules field is not an array", async () => {
    const directory = path.join(root, "broken-rules-field")
    await mkdir(directory, { recursive: true })
    await writeFile(
      path.join(directory, CONFIG_FILENAME),
      JSON.stringify({ rules: { providerID: "nvidia" } }),
      "utf8",
    )

    const loaded = await loadConfig({ env: { OPENCODE_CONFIG_DIR: directory } })

    expect(loaded.source).toBe("builtin")
    expect(loaded.options).toEqual(BUILTIN_CONFIG)
    expect(loaded.error).toContain("rules must be an array")
  })

  test("falls back to the built-in default when the directory cannot be created", async () => {
    const blocked = path.join(root, "blocked-file")
    await writeFile(blocked, "not a directory", "utf8")

    const loaded = await loadConfig({ env: { OPENCODE_CONFIG_DIR: blocked } })

    expect(loaded.source).toBe("builtin")
    expect(loaded.options).toEqual(BUILTIN_CONFIG)
    expect(loaded.error).toBeTruthy()
  })
})
