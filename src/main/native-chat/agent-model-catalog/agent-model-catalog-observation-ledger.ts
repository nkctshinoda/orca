import { readFileSync, statSync, writeFileSync } from 'node:fs'
import { join } from 'node:path'
import {
  acquireOrcadInstanceLock,
  type OrcadInstanceLockHooks
} from '../../orcad/instance-lock/orcad-instance-lock'
import type { OrcadInstanceLock } from '../../orcad/instance-lock/orcad-instance-lock-hold'
import SyncDatabase from '../../sqlite/sync-database'
import type { AgentModelCatalogObservationLedger } from './agent-model-catalog-observation-sequence'

const LEDGER_FILE = 'agent-model-catalog-observation-seq.db'
// Its own lock, shared by the desktop backend and orcad: their instance locks guard different roots.
const OWNER_DIRECTORY = 'agent-model-catalog-observation-owner'
const BUSY_TIMEOUT_MS = 250
const LEGACY_FILE = 'agent-model-catalog-observation-seq.json'
const MARKER_FILE = 'agent-model-catalog-observation-seq.initialized'

function present(path: string): boolean {
  try {
    statSync(path)
    return true
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code === 'ENOENT') {
      return false
    }
    throw error
  }
}

function legacyReserved(path: string): number | null {
  if (!present(path)) {
    return null
  }
  const value = (JSON.parse(readFileSync(path, 'utf8')) as { reserved?: unknown }).reserved
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 0) {
    throw new Error('invalid legacy reservation')
  }
  return value
}

/**
 * One row in its own SQLite file, apart from the catalog database whose schema changes rebuild it.
 * SQLite's rollback journal with synchronous=EXTRA requests strict rollback-journal durability.
 * Actual power-loss guarantees depend on the filesystem and storage device.
 */
function openLedger(directory: string, existing: boolean): SyncDatabase {
  const path = join(directory, LEDGER_FILE)
  const marker = join(directory, MARKER_FILE)
  const initialized = present(marker)
  if (!existing && initialized) {
    throw new Error('previous observation ledger missing')
  }
  const legacy = legacyReserved(join(directory, LEGACY_FILE))
  // Record initialization before opening a new database. An interrupted initialization
  // must fail closed rather than silently create a replacement.
  if (!initialized) {
    writeFileSync(marker, '1', { flag: 'wx', flush: true })
  }
  const db = new SyncDatabase(path, { timeout: BUSY_TIMEOUT_MS, fileMustExist: existing })
  try {
    db.pragma('journal_mode = DELETE')
    db.exec('PRAGMA synchronous = EXTRA')
    if (
      String(db.pragma('journal_mode', { simple: true })).toLowerCase() !== 'delete' ||
      Number(db.pragma('synchronous', { simple: true })) !== 3
    ) {
      throw new Error('ledger durability settings were not applied')
    }
    if (!existing) {
      db.exec('BEGIN IMMEDIATE')
      db.exec(
        `CREATE TABLE ledger(id INTEGER PRIMARY KEY CHECK (id = 1), reserved INTEGER NOT NULL CHECK (reserved >= 0), ${stateColumn('pending')})`
      )
      // A ledger migrated from the legacy file inherits its trust; a brand-new one stays pending until
      // the catalog shows whether observations it never issued already exist (settle).
      db.prepare('INSERT INTO ledger(id, reserved, state) VALUES (1, ?, ?)').run(
        legacy ?? 0,
        legacy === null ? 'pending' : 'trusted'
      )
      db.exec('COMMIT')
    } else if (
      !db
        .prepare('PRAGMA table_info(ledger)')
        .all()
        .some((c) => c.name === 'state')
    ) {
      // Written by a build before the state column, which trusted every ledger it kept.
      db.exec(`ALTER TABLE ledger ADD COLUMN ${stateColumn('trusted')}`)
    }
    const row = readRow(db)
    if (row === null || row.reserved < (legacy ?? 0)) {
      throw new Error('missing or regressed observation reservation')
    }
    return db
  } catch (error) {
    db.close()
    throw error
  }
}

function stateColumn(initial: 'pending' | 'trusted'): string {
  return `state TEXT NOT NULL DEFAULT '${initial}' CHECK (state IN ('pending', 'trusted', 'distrusted'))`
}

type LedgerRow = { reserved: number; state: 'pending' | 'trusted' | 'distrusted' }

function readRow(db: SyncDatabase): LedgerRow | null {
  const row = db.prepare('SELECT reserved, state FROM ledger WHERE id = 1').get()
  const reserved = row?.reserved
  const state = row?.state
  return typeof reserved === 'number' &&
    Number.isSafeInteger(reserved) &&
    reserved >= 0 &&
    (state === 'pending' || state === 'trusted' || state === 'distrusted')
    ? { reserved, state }
    : null
}

/** Only a settled, trusted ledger vouches for its reservation. */
function readReserved(db: SyncDatabase): number | null {
  const row = readRow(db)
  return row?.state === 'trusted' ? row.reserved : null
}

/**
 * Owned by one process at a time and never reset: an unreadable, corrupt or unwritable ledger, or one
 * whose commit failed, issues nothing, so consumers fail closed rather than see a number again.
 */
export function createAgentModelCatalogObservationLedger(
  directory: string,
  lockHooks: OrcadInstanceLockHooks = {}
): AgentModelCatalogObservationLedger & { close: () => void } {
  const path = join(directory, LEDGER_FILE)
  let lost = false
  let lock: OrcadInstanceLock | null = null
  // Taken before the ledger is read and held for the process: a live holder elsewhere means this
  // process never issues. A crashed holder's lock is reclaimed by the lock's own dead-holder check.
  try {
    lock = acquireOrcadInstanceLock(join(directory, OWNER_DIRECTORY), {
      enforcePrivateDataRoot: false,
      ...lockHooks,
      onExclusivityLost: () => {
        lost = true
        lockHooks.onExclusivityLost?.()
      }
    })
  } catch {
    lock = null
  }
  let db: SyncDatabase | null = null
  if (lock) {
    try {
      db = openLedger(directory, present(path))
    } catch {
      db = null
    }
  }
  const owns = (): boolean => lock !== null && db !== null && !lost
  return {
    owns,
    settle(restoredObservations) {
      if (!owns()) {
        return
      }
      const ledger = db!
      try {
        ledger.exec('BEGIN IMMEDIATE')
      } catch {
        return
      }
      try {
        // Decided once and stored: a ledger first settled beside observations it did not issue
        // stays distrusted through every later restart and catalog eviction.
        if (readRow(ledger)?.state === 'pending') {
          ledger
            .prepare('UPDATE ledger SET state = ? WHERE id = 1')
            .run(restoredObservations ? 'distrusted' : 'trusted')
        }
        ledger.exec('COMMIT')
      } catch {
        try {
          ledger.exec('ROLLBACK')
        } catch {
          // The transaction already ended; the stored row stays authoritative.
        }
      }
    },
    reserved() {
      try {
        return owns() ? readReserved(db!) : null
      } catch {
        return null
      }
    },
    reserve(from, size) {
      if (!owns()) {
        return null
      }
      const ledger = db!
      try {
        ledger.exec('BEGIN IMMEDIATE')
      } catch {
        return null
      }
      try {
        const reserved = readReserved(ledger)
        const start = reserved === null ? null : Math.max(from, reserved + 1)
        const limit = start === null ? null : start + size - 1
        if (start === null || limit === null || !Number.isSafeInteger(limit)) {
          ledger.exec('ROLLBACK')
          return null
        }
        ledger.prepare('UPDATE ledger SET reserved = ? WHERE id = 1').run(limit)
        // Only a completed COMMIT issues; an uncertain one issues nothing and the next call rereads.
        ledger.exec('COMMIT')
        return owns() ? { start, limit } : null
      } catch {
        try {
          ledger.exec('ROLLBACK')
        } catch {
          // The transaction already ended; the stored row stays authoritative.
        }
        return null
      }
    },
    close() {
      db?.close()
      db = null
      lock?.release()
      lock = null
    }
  }
}
