import { mkdir, readFile, writeFile } from "node:fs/promises"
import os from "node:os"
import path from "node:path"
import {
  CONFIG_FILENAME,
  DEFAULT_QUEUE_TIMEOUT_MS,
  OPENCODE_APP_DIR,
} from "./constants.ts"
import { parseOptions, type ConfigIssue, type ProviderRateLimitOptions } from "./options.ts"

/**
 * Rules applied when the user has no configuration file yet. Only NVIDIA is
 * covered: it is the provider whose free tier is tight enough to need a guard.
 */
export const BUILTIN_CONFIG: ProviderRateLimitOptions = {
  rules: [
    {
      providerID: "nvidia",
      enabled: 1,
      requestsPerMinute: 38,
      maxConcurrent: 8,
      concurrencyScope: "root-session",
      includeSubagents: true,
    },
  ],
  queueTimeoutMs: DEFAULT_QUEUE_TIMEOUT_MS,
}

export interface ConfigEnvironment {
  /** Environment variables; defaults to `process.env`. */
  readonly env?: Record<string, string | undefined>
  /** Home directory used when neither environment variable is set. */
  readonly homeDir?: string
}

export interface LoadedConfig {
  /** Effective configuration. */
  readonly options: ProviderRateLimitOptions
  /** Absolute path of the configuration file. */
  readonly path: string
  /** Absolute path of the directory holding the configuration file. */
  readonly directory: string
  /** `file` when the user file was used, `builtin` when the default was used. */
  readonly source: "file" | "builtin"
  /** True when this run created the configuration file. */
  readonly created: boolean
  /** Problems found in the file that did not invalidate it. */
  readonly issues: readonly ConfigIssue[]
  /** Why the user file could not be used, when it could not. */
  readonly error?: string
}

/**
 * Resolves the directory OpenCode keeps its global configuration in. Mirrors
 * the resolution in OpenCode's own global paths so the plugin always looks in
 * the same place as `opencode.json`.
 */
export function resolveConfigDirectory(environment: ConfigEnvironment = {}): string {
  const env = environment.env ?? process.env
  const explicit = env.OPENCODE_CONFIG_DIR?.trim()
  if (explicit) return path.resolve(explicit)
  const xdg = env.XDG_CONFIG_HOME?.trim()
  const home = environment.homeDir ?? os.homedir()
  const base = xdg ? xdg : path.join(home, ".config")
  return path.join(base, OPENCODE_APP_DIR)
}

/** Resolves the absolute path of the plugin configuration file. */
export function resolveConfigPath(environment: ConfigEnvironment = {}): string {
  return path.join(resolveConfigDirectory(environment), CONFIG_FILENAME)
}

function describe(error: unknown): string {
  if (error instanceof Error) return error.message
  return String(error)
}

function alreadyExists(error: unknown): boolean {
  return (
    typeof error === "object" &&
    error !== null &&
    (error as { code?: unknown }).code === "EEXIST"
  )
}

function serialize(config: ProviderRateLimitOptions): string {
  return `${JSON.stringify(config, null, 2)}\n`
}

async function ensureConfigFile(
  directory: string,
  file: string,
): Promise<{ created: boolean; error?: string }> {
  try {
    await mkdir(directory, { recursive: true })
  } catch (error) {
    return { created: false, error: `cannot create ${directory}: ${describe(error)}` }
  }
  try {
    // The exclusive flag fails when the file exists, so an edited
    // configuration is never overwritten.
    await writeFile(file, serialize(BUILTIN_CONFIG), { encoding: "utf8", flag: "wx" })
    return { created: true }
  } catch (error) {
    if (alreadyExists(error)) return { created: false }
    return { created: false, error: `cannot create ${file}: ${describe(error)}` }
  }
}

/**
 * Reads the plugin configuration, creating it with the built-in default when
 * it does not exist yet. A configuration that cannot be read or parsed never
 * breaks the plugin: the built-in default is used instead. A configuration
 * that only has a broken rule keeps every other rule.
 */
export async function loadConfig(environment: ConfigEnvironment = {}): Promise<LoadedConfig> {
  const directory = resolveConfigDirectory(environment)
  const file = path.join(directory, CONFIG_FILENAME)
  const ensured = await ensureConfigFile(directory, file)
  const base = { path: file, directory, created: ensured.created }

  let text: string
  try {
    text = await readFile(file, "utf8")
  } catch (error) {
    return {
      ...base,
      options: BUILTIN_CONFIG,
      source: "builtin",
      issues: [],
      error: ensured.error ?? `cannot read ${file}: ${describe(error)}`,
    }
  }

  try {
    const parsed = parseOptions(JSON.parse(text) as unknown)
    return { ...base, options: parsed.options, source: "file", issues: parsed.issues }
  } catch (error) {
    return { ...base, options: BUILTIN_CONFIG, source: "builtin", issues: [], error: describe(error) }
  }
}
