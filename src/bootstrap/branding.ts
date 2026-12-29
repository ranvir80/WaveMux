import process from 'node:process'
import type { NodelinkConfig } from '../typings/config/config.types.ts'
import {
  checkDependencyUpdates,
  getGitInfo,
  getVersion,
  logger
} from '../utils.ts'
import { UpdateStateStore } from './updater/state.ts'
import { UpdateManager } from './updater/updater.ts'

const SHUTDOWN_BANNER = `  \x1b[36mWaveMux audio server stopped.\x1b[0m`

const SUPPORT_GUIDELINES = `\x1b[35m
╭──────────────────────────────────────────────────────────────────────────────╮
│                            DIAGNOSTIC CHECKLIST                              │
│                                                                              │
│  1. Enable debug logging in config.ts when troubleshooting.                  │
│  2. Include Node.js version, config overrides, and full startup logs.        │
│  3. Check Fluxer LiveKit endpoint/token expiry when diagnosing voice drops.  │
╰──────────────────────────────────────────────────────────────────────────────╯\x1b[0m
`

function printSupportGuidelines(): void {
  process.stdout.write(SUPPORT_GUIDELINES)
}

function printStartupBanner(version: string, isCluster: boolean): void {
  const modeLabel = isCluster ? 'Cluster Mode' : 'Single Process'
  const displayVersion = version.startsWith('v') ? version : `v${version}`

  const ascii = `
██╗    ██╗ █████╗ ██╗   ██╗███████╗███╗   ███╗██╗   ██╗██╗  ██╗
██║    ██║██╔══██╗██║   ██║██╔════╝████╗ ████║██║   ██║╚██╗██╔╝
██║ █╗ ██║███████║██║   ██║█████╗  ██╔████╔██║██║   ██║ ╚███╔╝   ${modeLabel}
██║███╗██║██╔══██║╚██╗ ██╔╝██╔══╝  ██║╚██╔╝██║██║   ██║ ██╔██╗   ${displayVersion}
╚███╔███╔╝██║  ██║ ╚████╔╝ ███████╗██║ ╚═╝ ██║╚██████╔╝██╔╝ ██╗  Fluxer-native LiveKit Audio
 ╚══╝╚══╝ ╚═╝  ╚═╝  ╚═══╝  ╚══════╝╚═╝     ╚═╝ ╚═════╝ ╚═╝  ╚═╝  Lavalink v4 Compatible
`

  process.stdout.write(`\x1b[36m${ascii}\x1b[0m\n`)
}

interface PostUpdateBannerInfo {
  previousVersion?: string
  previousCommit?: string
  currentVersion: string
  currentCommit: string
}

function printPostUpdateBanner(info: PostUpdateBannerInfo): void {
  const prevVer = info.previousVersion
    ? info.previousVersion.startsWith('v')
      ? info.previousVersion
      : `v${info.previousVersion}`
    : 'unknown'
  const currVer = info.currentVersion.startsWith('v')
    ? info.currentVersion
    : `v${info.currentVersion}`
  const prevCommit = info.previousCommit?.slice(0, 7) ?? 'unknown'
  const currCommit = info.currentCommit?.slice(0, 7) ?? 'unknown'

  const lines = [
    '',
    '  \x1b[1;36mWaveMux Updated\x1b[0m',
    `  \x1b[36m➜\x1b[0m Before : \x1b[33m${prevVer}\x1b[0m \x1b[90m(${prevCommit})\x1b[0m`,
    `  \x1b[36m➜\x1b[0m After  : \x1b[1;32m${currVer}\x1b[0m \x1b[90m(${currCommit})\x1b[0m`,
    ''
  ]
  process.stdout.write(`${lines.join('\n')}\n`)
}

async function checkPostUpdateNotice(): Promise<void> {
  try {
    const store = new UpdateStateStore(process.cwd())
    const state = await store.read()
    const currentVersion = String(getVersion())
    const gitInfo = getGitInfo()
    const currentCommit =
      gitInfo.commit !== 'unknown'
        ? gitInfo.commit
        : (state?.commit ?? 'unknown')

    if (!state) {
      await store.recordBoot(currentVersion, currentCommit)
      return
    }

    const wasAutoUpdated = Boolean(state.justUpdated)
    const commitChanged = Boolean(
      state.commit &&
        state.commit !== 'unknown' &&
        currentCommit !== 'unknown' &&
        state.commit !== currentCommit
    )
    const pendingNotice = Boolean(
      state.previousCommit && state.lastAcknowledgedCommit !== state.commit
    )

    if (wasAutoUpdated || commitChanged || pendingNotice) {
      const prevVersion =
        state.previousVersion ?? (commitChanged ? state.version : undefined)
      const prevCommit =
        state.previousCommit ?? (commitChanged ? state.commit : undefined)

      printPostUpdateBanner({
        previousVersion: prevVersion,
        previousCommit: prevCommit,
        currentVersion,
        currentCommit
      })

      logger(
        'info',
        'Updater',
        `WaveMux updated from ${prevVersion ?? 'previous'} (${prevCommit?.slice(0, 7) ?? 'unknown'}) to ${currentVersion} (${currentCommit.slice(0, 7)})`
      )

      await store.write({
        ...state,
        version: currentVersion,
        commit: currentCommit,
        justUpdated: false,
        lastAcknowledgedCommit: currentCommit,
        lastBootTimestamp: Date.now(),
        consecutiveCrashCount: 0
      })
    } else {
      await store.recordBoot(currentVersion, currentCommit)
    }
  } catch (error) {
    logger(
      'warn',
      'Branding',
      `Failed to check post-update status: ${error instanceof Error ? error.message : String(error)}`
    )
  }
}

function printShutdownMessage(): void {
  process.stdout.write(`\n${SHUTDOWN_BANNER}\n\n`)
}

async function checkUpdates(config?: NodelinkConfig): Promise<void> {
  const updater = new UpdateManager(process.cwd())
  const isAutoUpdateEnabled = Boolean(config?.server?.autoUpdate?.enabled)

  if (!isAutoUpdateEnabled && !config?.server?.autoUpdate?.checkOnBoot) {
    return
  }

  try {
    const gitInfo = getGitInfo()
    const currentVersion = String(getVersion())
    const channel = config?.server?.autoUpdate?.channel ?? 'stable'

    const result = await updater.check(currentVersion, gitInfo.commit, channel)

    if (result.available && result.latest) {
      if (isAutoUpdateEnabled) {
        logger(
          'info',
          'Updater',
          `Update available (${result.current.version} -> ${result.latest.version} @ ${result.latest.commit.slice(0, 7)}). Applying update...`
        )
        const success = await updater.applyUpdate(result.latest)
        if (success) return
      } else {
        logger(
          'warn',
          'Updater',
          `A new version of WaveMux is available: ${result.current.version} -> ${result.latest.version} (${result.latest.commit.slice(0, 7)})`
        )
      }
    } else if (result.reason) {
      logger('debug', 'Updater', `Update check: ${result.reason}`)
    } else {
      logger('info', 'Updater', 'WaveMux is up to date.')
    }
  } catch (error) {
    logger(
      'error',
      'Updater',
      `Server update check failed: ${error instanceof Error ? error.message : String(error)}`
    )
  }

  if (!isAutoUpdateEnabled) return

  try {
    if ((await updater.selectProvider()).type === 'docker') return
    await checkDependencyUpdates()
  } catch (error) {
    logger(
      'error',
      'Server',
      `Dependency check failed: ${error instanceof Error ? error.message : String(error)}`
    )
  }
}

export {
  checkPostUpdateNotice,
  checkUpdates,
  printPostUpdateBanner,
  printShutdownMessage,
  printStartupBanner,
  printSupportGuidelines
}
