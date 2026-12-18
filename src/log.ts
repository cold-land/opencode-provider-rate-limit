import { appendFile, rename, rm, stat } from "node:fs/promises"
import { MAX_LOG_BYTES } from "./constants.ts"

/** Prefix every plugin message carries, in the console and in the log file. */
export const PLUGIN_LOG_PREFIX = "[opencode.provider-rate-limit]"

export interface PluginLogger {
  info(message: string): void
  warn(message: string): void
  /** Waits until every queued message has reached the file. */
  flush(): Promise<void>
}

/**
 * Appends plugin diagnostics to a file next to the configuration file. Hosts
 * such as the desktop app spawn the server without a terminal and drop its
 * standard output, so a file is the only reliable place for the plugin's own
 * messages.
 */
export class LogFile {
  private queue: Promise<void> = Promise.resolve()

  constructor(private readonly path: string) {}

  write(level: "info" | "warn", message: string): void {
    const line = `${new Date().toISOString()} ${level.toUpperCase()} ${PLUGIN_LOG_PREFIX} ${message}\n`
    this.queue = this.queue.then(async () => {
      try {
        await appendFile(this.path, line, "utf8")
      } catch {
        // An unwritable log directory must never break the plugin.
      }
    })
  }

  /** Waits until every queued message has reached the file. */
  async flush(): Promise<void> {
    await this.queue
  }

  /** Moves an oversized log aside so a single run cannot grow it without end. */
  async rotate(): Promise<void> {
    try {
      const info = await stat(this.path)
      if (info.size < MAX_LOG_BYTES) return
      await rm(`${this.path}.1`, { force: true })
      await rename(this.path, `${this.path}.1`)
    } catch {
      // No log file yet, or it cannot be rotated: keep appending.
    }
  }
}

/** Creates a logger that writes to both the console and the log file. */
export async function createLogger(path: string): Promise<PluginLogger> {
  const file = new LogFile(path)
  await file.rotate()
  return {
    info: (message) => {
      console.info(`${PLUGIN_LOG_PREFIX} ${message}`)
      file.write("info", message)
    },
    warn: (message) => {
      console.warn(`${PLUGIN_LOG_PREFIX} ${message}`)
      file.write("warn", message)
    },
    flush: () => file.flush(),
  }
}
