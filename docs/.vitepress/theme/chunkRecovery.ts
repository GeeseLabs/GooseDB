// Copyright 2026 GooseDB Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

import type { Router } from 'vitepress'

const RELOAD_GUARD_PREFIX = 'goose-docs:chunk-reload:'

// Matches VitePress/Rollup's sanitizeFileName so hash-map lookups mirror
// vitepress/dist/client/app/utils.js#pathToFile.
const INVALID_CHAR_REGEX = /[\u0000-\u001F"#$&*+,:;<=>?[\]^`{|}\u007F]/g
const DRIVE_LETTER_REGEX = /^[a-z]:/i

function sanitizeFileName(name: string): string {
  const match = DRIVE_LETTER_REGEX.exec(name)
  const driveLetter = match ? match[0] : ''
  return (
    driveLetter +
    name
      .slice(driveLetter.length)
      .replace(INVALID_CHAR_REGEX, '_')
      .replace(/(^|\/)_+(?=[^/]*$)/, '$1')
  )
}

export function isKnownPagePath(
  href: string,
  hashMap: Record<string, string> | undefined,
  base = '/',
): boolean {
  if (!hashMap || typeof hashMap !== 'object') return false
  try {
    const pathname = new URL(href, 'https://goosedb.org').pathname
    if (!pathname.startsWith(base)) return false
    let pagePath = pathname.replace(/\.html$/, '')
    pagePath = decodeURIComponent(pagePath)
    pagePath = pagePath.replace(/\/$/, '/index')
    const rel = pagePath.slice(base.length).replace(/\//g, '_') || 'index'
    const primary = `${sanitizeFileName(rel)}.md`.toLowerCase()
    if (Object.prototype.hasOwnProperty.call(hashMap, primary)) return true
    const alternate = primary.endsWith('_index.md')
      ? `${primary.slice(0, -9)}.md`
      : `${primary.slice(0, -3)}_index.md`
    return Object.prototype.hasOwnProperty.call(hashMap, alternate)
  } catch {
    return false
  }
}

type ReloadReason = 'route' | 'preload'

function guardKey(reason: ReloadReason, pathname: string): string {
  return `${RELOAD_GUARD_PREFIX}${reason}:${pathname}`
}

function tryGuardedReload(reason: ReloadReason, pathname: string): boolean {
  try {
    const key = guardKey(reason, pathname)
    // Allow at most one automatic reload per (reason, pathname) per tab session
    // until recovery is explicitly confirmed.
    if (window.sessionStorage.getItem(key) === '1') {
      return false
    }
    window.sessionStorage.setItem(key, '1')
    window.location.reload()
    return true
  } catch {
    // Fail safe without reloading if sessionStorage is unavailable.
    return false
  }
}

function clearReloadGuard(reason: ReloadReason, pathname: string): void {
  try {
    window.sessionStorage.removeItem(guardKey(reason, pathname))
  } catch {
    // Ignore storage access errors in restricted browsing contexts.
  }
}

function normalizePathname(href: string, origin: string): string | null {
  try {
    return new URL(href, origin).pathname
  } catch {
    return null
  }
}

type HashMapWindow = Window & { __VP_HASH_MAP__?: Record<string, string> }

export function installChunkRecovery(router: Router): void {
  if (typeof window === 'undefined') return

  window.addEventListener('vite:preloadError', (event) => {
    if (tryGuardedReload('preload', window.location.pathname)) {
      event.preventDefault()
    }
  })

  const base = import.meta.env?.BASE_URL ?? '/'
  const previousAfterRouteChange = router.onAfterRouteChange

  router.onAfterRouteChange = async (to: string) => {
    if (previousAfterRouteChange) {
      await previousAfterRouteChange(to)
    }

    const targetPath = normalizePathname(to, window.location.origin)
    const activeRoutePath = normalizePathname(router.route.path, window.location.origin)
    const currentPath = window.location.pathname
    // Ignore callbacks from superseded SPA navigations.
    if (!targetPath || targetPath !== activeRoutePath || targetPath !== currentPath) {
      return
    }

    if (!router.route.data.isNotFound) {
      // Only clear the route-level guard; keep any preload guard intact so
      // persistent lazy-chunk failures cannot trigger repeated reloads.
      clearReloadGuard('route', targetPath)
      return
    }

    const hashMap = (window as HashMapWindow).__VP_HASH_MAP__
    if (isKnownPagePath(targetPath, hashMap, base)) {
      tryGuardedReload('route', targetPath)
    }
  }
}
