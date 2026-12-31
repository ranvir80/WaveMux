import { createHash, timingSafeEqual } from 'node:crypto'
import { createWriteStream } from 'node:fs'
import { stat, unlink } from 'node:fs/promises'
import { Readable } from 'node:stream'
import { pipeline } from 'node:stream/promises'
import type {
  UpdateChannel,
  UpdateDownloadResult,
  UpdateManifest,
  UpdateProvider
} from '../../../typings/updater.types.ts'
import { logger } from '../../../utils.ts'
import {
  DEFAULT_DOWNLOAD_TIMEOUT,
  GITHUB_API,
  GITHUB_ARCHIVE_BASE,
  GITHUB_RAW_BASE,
  GITHUB_REPOSITORY,
  MANIFEST_FILE_NAME,
  USER_AGENT
} from '../constants.ts'
import { parseUpdateManifest } from '../manifest.ts'

export class HttpProvider implements UpdateProvider {
  public readonly type = 'http' as const
  private readonly timeout: number

  public constructor(timeout = DEFAULT_DOWNLOAD_TIMEOUT) {
    this.timeout = timeout
  }

  public async isAvailable(): Promise<boolean> {
    return Boolean(GITHUB_REPOSITORY && GITHUB_RAW_BASE && GITHUB_ARCHIVE_BASE)
  }

  public async getLatest(
    channel: UpdateChannel
  ): Promise<UpdateManifest | null> {
    if (!GITHUB_REPOSITORY || !GITHUB_RAW_BASE) {
      return null
    }
    const branch = channel === 'stable' ? 'main' : 'dev'

    const manifestFromRepo = await this.fetchManifestFromRepo(branch)
    if (manifestFromRepo) {
      return manifestFromRepo
    }

    return this.fetchLatestFromGithubApi(channel, branch)
  }

  private async fetchManifestFromRepo(
    branch: string
  ): Promise<UpdateManifest | null> {
    const controller = new AbortController()
    const timer = setTimeout(() => controller.abort(), this.timeout)

    try {
      const response = await fetch(
        `${GITHUB_RAW_BASE}/${branch}/${MANIFEST_FILE_NAME}`,
        {
          signal: controller.signal,
          headers: {
            'User-Agent': USER_AGENT
          }
        }
      )

      if (!response.ok) {
        return null
      }

      const raw = await response.json()
      return parseUpdateManifest(raw)
    } catch (error) {
      logger(
        'debug',
        'HttpProvider',
        `Remote manifest.json fetch failed: ${error instanceof Error ? error.message : String(error)}`
      )
      return null
    } finally {
      clearTimeout(timer)
    }
  }

  private async fetchLatestFromGithubApi(
    channel: UpdateChannel,
    branch: string
  ): Promise<UpdateManifest | null> {
    const controller = new AbortController()
    const timer = setTimeout(() => controller.abort(), this.timeout)

    try {
      const commitPromise = fetch(
        `${GITHUB_API}/repos/${GITHUB_REPOSITORY}/commits/${branch}`,
        {
          signal: controller.signal,
          headers: {
            'User-Agent': USER_AGENT,
            Accept: 'application/vnd.github+json'
          }
        }
      )

      const packageJsonPromise = fetch(
        `${GITHUB_RAW_BASE}/${branch}/package.json`,
        {
          signal: controller.signal,
          headers: {
            'User-Agent': USER_AGENT
          }
        }
      )

      const [commitRes, packageRes] = await Promise.all([
        commitPromise,
        packageJsonPromise
      ])

      if (!commitRes.ok) {
        logger(
          'warn',
          'HttpProvider',
          `GitHub commits API returned HTTP ${commitRes.status}`
        )
        return null
      }

      const commitData = (await commitRes.json()) as { sha?: string }
      if (!commitData.sha) {
        logger(
          'warn',
          'HttpProvider',
          'GitHub commits API returned missing commit SHA'
        )
        return null
      }

      let version = 'unknown'
      if (packageRes.ok) {
        try {
          const packageData = (await packageRes.json()) as { version?: string }
          if (typeof packageData.version === 'string') {
            version = packageData.version
          }
        } catch (error) {
          logger(
            'debug',
            'HttpProvider',
            `Failed to parse remote package.json: ${error instanceof Error ? error.message : String(error)}`
          )
        }
      }

      return {
        channel,
        version,
        commit: commitData.sha,
        url: `${GITHUB_ARCHIVE_BASE}/refs/heads/${branch}.tar.gz`
      }
    } catch (error) {
      logger(
        'error',
        'HttpProvider',
        `GitHub API fetch failed: ${error instanceof Error ? error.message : String(error)}`
      )
      return null
    } finally {
      clearTimeout(timer)
    }
  }

  public async download(
    manifest: UpdateManifest,
    destination: string
  ): Promise<UpdateDownloadResult> {
    const parsedUrl = new URL(manifest.url)
    const allowedHosts = new Set([
      'github.com',
      'codeload.github.com',
      'raw.githubusercontent.com'
    ])
    if (
      parsedUrl.protocol !== 'https:' ||
      !allowedHosts.has(parsedUrl.hostname)
    ) {
      throw new Error(`Rejected untrusted update URL: ${manifest.url}`)
    }
    if (!manifest.sha256 || !/^[0-9a-f]{64}$/i.test(manifest.sha256)) {
      throw new Error('Update manifest is missing a valid SHA-256 checksum')
    }
    const maxBytes = 100 * 1024 * 1024
    const controller = new AbortController()
    const timer = setTimeout(() => controller.abort(), this.timeout)

    try {
      const response = await fetch(manifest.url, {
        signal: controller.signal,
        headers: {
          'User-Agent': USER_AGENT
        }
      })

      if (!response.ok) {
        throw new Error(`Update download failed: HTTP ${response.status}`)
      }

      if (!response.body) {
        throw new Error('Update response has no readable body')
      }

      const hash = createHash('sha256')
      const output = createWriteStream(destination)
      const source = Readable.fromWeb(response.body as never)
      let downloadedBytes = 0

      source.on('data', (chunk: Buffer) => {
        downloadedBytes += chunk.length
        if (downloadedBytes > maxBytes) {
          source.destroy(
            new Error(`Update archive exceeds max size (${maxBytes} bytes)`)
          )
          return
        }
        hash.update(chunk)
      })

      await pipeline(source, output)

      const fileStat = await stat(destination)
      const sha256 = hash.digest('hex')

      const expected = Buffer.from(manifest.sha256.toLowerCase(), 'utf8')
      const actual = Buffer.from(sha256.toLowerCase(), 'utf8')
      if (
        expected.length !== actual.length ||
        !timingSafeEqual(expected, actual)
      ) {
        throw new Error(
          `SHA-256 mismatch: expected ${manifest.sha256}, got ${sha256}`
        )
      }

      return {
        path: destination,
        sha256,
        size: fileStat.size
      }
    } catch (error) {
      await unlink(destination).catch(() => {})
      throw error
    } finally {
      clearTimeout(timer)
    }
  }
}
