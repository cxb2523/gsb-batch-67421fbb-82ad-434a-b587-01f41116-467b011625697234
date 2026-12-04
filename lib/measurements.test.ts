import { Database } from 'bun:sqlite';
import { beforeEach, describe, expect, it } from 'bun:test';

import { drizzle } from 'drizzle-orm/bun-sqlite';

import * as schema from './db/schema';
import { alerts, measurements as measurementsTable } from './db/schema';
import { cutoffForRetentionDays, isRange, listMeasurementsPaged, purgeByRetention } from './measurements';

describe('isRange', () => {
  it('accepts the documented ranges', () => {
    for (const r of ['6h', '12h', '24h', '7d', '30d']) {
      expect(isRange(r)).toBe(true);
    }
  });

  it('rejects unknown values', () => {
    expect(isRange('1h')).toBe(false);
    expect(isRange('1m')).toBe(false);
    expect(isRange('')).toBe(false);
    expect(isRange('24H')).toBe(false);
    expect(isRange('365d')).toBe(false);
  });
});

describe('cutoffForRetentionDays', () => {
  const now = new Date('2026-04-17T12:00:00Z');

  it('returns now minus N days', () => {
    expect(cutoffForRetentionDays(1, now).toISOString()).toBe('2026-04-16T12:00:00.000Z');
    expect(cutoffForRetentionDays(30, now).toISOString()).toBe('2026-03-18T12:00:00.000Z');
    expect(cutoffForRetentionDays(90, now).toISOString()).toBe('2026-01-17T12:00:00.000Z');
  });

  it('returns now for retention=0 (boundary - callers validate range)', () => {
    expect(cutoffForRetentionDays(0, now).getTime()).toBe(now.getTime());
  });
});

describe('purgeByRetention extended to alerts', () => {
  let sqlite: Database;
  beforeEach(() => {
    sqlite = new Database(':memory:');
    const db = drizzle(sqlite, { schema });
    sqlite.exec(`
      CREATE TABLE measurements (
        id INTEGER PRIMARY KEY AUTOINCREMENT, timestamp INTEGER NOT NULL,
        download_mbps REAL, upload_mbps REAL,
        latency_unloaded_ms REAL, latency_loaded_ms REAL, buffer_bloat_ms REAL,
        status TEXT NOT NULL, error TEXT, server_locations TEXT,
        user_location TEXT, user_ip TEXT, jitter_ms REAL,
        packet_loss_pct REAL, user_isp TEXT
      );
      CREATE TABLE alerts (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        timestamp INTEGER NOT NULL, kind TEXT NOT NULL, event TEXT NOT NULL,
        measurement_id INTEGER, threshold REAL, observed REAL, delivery_status TEXT
      );
    `);
    globalThis.__speedtestDb = { sqlite, db };
  });

  it('purges old alerts too', () => {
    const db = drizzle(sqlite, { schema });
    const old = new Date(Date.now() - 10 * 24 * 60 * 60 * 1000);
    db.insert(alerts).values({ kind: 'download_below', event: 'fired', timestamp: old }).run();
    db.insert(alerts).values({ kind: 'download_below', event: 'resolved', timestamp: new Date() }).run();
    purgeByRetention(5);
    const rows = db.select().from(alerts).all();
    expect(rows).toHaveLength(1);
    expect(rows[0].event).toBe('resolved');
  });

  it('removes alerts whose measurement is purged, even if the alert is recent', () => {
    const db = drizzle(sqlite, { schema });
    const now = new Date();
    const old = new Date(now.getTime() - 10 * 24 * 60 * 60 * 1000);

    const oldMeasurement = db.insert(measurementsTable).values({ timestamp: old, status: 'success' }).returning().get();
    const freshMeasurement = db
      .insert(measurementsTable)
      .values({ timestamp: now, status: 'success' })
      .returning()
      .get();

    // Recent alert tied to the soon-deleted measurement: must go with it.
    db.insert(alerts)
      .values({ kind: 'download_below', event: 'fired', timestamp: now, measurementId: oldMeasurement.id })
      .run();
    // Old alert tied to a measurement that survives: purged by its own time.
    db.insert(alerts)
      .values({ kind: 'download_below', event: 'resolved', timestamp: old, measurementId: freshMeasurement.id })
      .run();
    // Recent alerts that keep a live (or no) measurement reference: stay.
    db.insert(alerts)
      .values({ kind: 'download_below', event: 'fired', timestamp: now, measurementId: freshMeasurement.id })
      .run();
    db.insert(alerts).values({ kind: 'download_below', event: 'resolved', timestamp: now, measurementId: null }).run();

    const removed = purgeByRetention(5, now);
    expect(removed).toBe(1);

    const rows = db.select().from(alerts).all();
    expect(rows).toHaveLength(2);
    expect(rows.map((r) => r.measurementId).sort()).toEqual([freshMeasurement.id, null]);

    // No surviving alert may point at a measurement that no longer exists.
    const dangling = sqlite
      .prepare(
        `SELECT count(*) AS n FROM alerts a
         LEFT JOIN measurements m ON a.measurement_id = m.id
         WHERE a.measurement_id IS NOT NULL AND m.id IS NULL`,
      )
      .get() as { n: number };
    expect(dangling.n).toBe(0);
  });

  it('rolls back both tables when a purge step fails', () => {
    const db = drizzle(sqlite, { schema });
    const now = new Date();
    const old = new Date(now.getTime() - 10 * 24 * 60 * 60 * 1000);

    db.insert(measurementsTable).values({ timestamp: old, status: 'success' }).run();
    db.insert(measurementsTable).values({ timestamp: now, status: 'success' }).run();
    db.insert(alerts).values({ kind: 'download_below', event: 'fired', timestamp: old }).run();

    // Fail the measurement delete after alerts have already been deleted.
    sqlite.exec(`
      CREATE TRIGGER block_measurement_delete
      BEFORE DELETE ON measurements
      BEGIN
        SELECT RAISE(ABORT, 'blocked');
      END;
    `);

    expect(() => purgeByRetention(5, now)).toThrow();

    sqlite.exec('DROP TRIGGER block_measurement_delete');

    expect(db.select().from(measurementsTable).all()).toHaveLength(2);
    const alertRows = db.select().from(alerts).all();
    expect(alertRows).toHaveLength(1);
    expect(alertRows[0].event).toBe('fired');
  });
});

describe('listMeasurementsPaged', () => {
  let sqlite: Database;
  beforeEach(() => {
    sqlite = new Database(':memory:');
    const db = drizzle(sqlite, { schema });
    sqlite.exec(`
      CREATE TABLE measurements (
        id INTEGER PRIMARY KEY AUTOINCREMENT, timestamp INTEGER NOT NULL,
        download_mbps REAL, upload_mbps REAL,
        latency_unloaded_ms REAL, latency_loaded_ms REAL, buffer_bloat_ms REAL,
        status TEXT NOT NULL, error TEXT, server_locations TEXT,
        user_location TEXT, user_ip TEXT, jitter_ms REAL,
        packet_loss_pct REAL, user_isp TEXT
      );
    `);
    globalThis.__speedtestDb = { sqlite, db };

    const base = Date.UTC(2026, 0, 1);
    const rows = [
      {
        timestamp: new Date(base + 1000),
        downloadMbps: 50,
        uploadMbps: 10,
        latencyLoadedMs: 30,
        status: 'success' as const,
        serverLocations: ['Paris'],
      },
      {
        timestamp: new Date(base + 2000),
        downloadMbps: 200,
        uploadMbps: 20,
        latencyLoadedMs: 15,
        status: 'success' as const,
        serverLocations: ['London'],
      },
      {
        timestamp: new Date(base + 3000),
        downloadMbps: 500,
        uploadMbps: 40,
        latencyLoadedMs: 80,
        status: 'timeout' as const,
        serverLocations: ['Berlin'],
      },
      {
        timestamp: new Date(base + 4000),
        downloadMbps: null,
        uploadMbps: null,
        latencyLoadedMs: null,
        status: 'error' as const,
        serverLocations: null,
      },
    ];
    for (const r of rows) {
      db.insert(measurementsTable).values(r).run();
    }
  });

  it('returns rows sorted desc by timestamp and totalCount by default', () => {
    const r = listMeasurementsPaged({
      page: 1,
      pageSize: 25,
      sort: 'timestamp',
      sortDir: 'desc',
      filters: {},
    });
    expect(r.totalCount).toBe(4);
    expect(r.rows).toHaveLength(4);
    expect(r.rows[0].status).toBe('error');
  });

  it('paginates correctly', () => {
    const p1 = listMeasurementsPaged({
      page: 1,
      pageSize: 2,
      sort: 'timestamp',
      sortDir: 'asc',
      filters: {},
    });
    const p2 = listMeasurementsPaged({
      page: 2,
      pageSize: 2,
      sort: 'timestamp',
      sortDir: 'asc',
      filters: {},
    });
    expect(p1.rows).toHaveLength(2);
    expect(p2.rows).toHaveLength(2);
    expect(p1.rows[0].downloadMbps).toBe(50);
    expect(p2.rows[0].downloadMbps).toBe(500);
  });

  it('sorts by downloadMbps asc with NULLs last', () => {
    const r = listMeasurementsPaged({
      page: 1,
      pageSize: 25,
      sort: 'downloadMbps',
      sortDir: 'asc',
      filters: {},
    });
    expect(r.rows.map((x) => x.downloadMbps)).toEqual([50, 200, 500, null]);
  });

  it('filters by numeric range', () => {
    const r = listMeasurementsPaged({
      page: 1,
      pageSize: 25,
      sort: 'timestamp',
      sortDir: 'desc',
      filters: { download: { min: 100, max: 400 } },
    });
    expect(r.totalCount).toBe(1);
    expect(r.rows[0].downloadMbps).toBe(200);
  });

  it('filters by time range', () => {
    const base = Date.UTC(2026, 0, 1);
    const r = listMeasurementsPaged({
      page: 1,
      pageSize: 25,
      sort: 'timestamp',
      sortDir: 'asc',
      filters: { time: { from: base + 1500, to: base + 3500 } },
    });
    expect(r.totalCount).toBe(2);
    expect(r.rows.map((x) => x.downloadMbps)).toEqual([200, 500]);
  });

  it('filters by status list', () => {
    const r = listMeasurementsPaged({
      page: 1,
      pageSize: 25,
      sort: 'timestamp',
      sortDir: 'desc',
      filters: { status: ['success'] },
    });
    expect(r.totalCount).toBe(2);
  });

  it('filters by server contains (case-insensitive)', () => {
    const r = listMeasurementsPaged({
      page: 1,
      pageSize: 25,
      sort: 'timestamp',
      sortDir: 'desc',
      filters: { server: 'par' },
    });
    expect(r.totalCount).toBe(1);
    expect(r.rows[0].serverLocations).toEqual(['Paris']);
  });

  function insertTiedRows(count: number): void {
    const db = drizzle(sqlite, { schema });
    const base = Date.UTC(2026, 0, 2);
    for (let i = 0; i < count; i++) {
      db.insert(measurementsTable)
        .values({
          timestamp: new Date(base + i * 1000),
          downloadMbps: 50,
          uploadMbps: 10,
          latencyLoadedMs: 30,
          status: 'success' as const,
          serverLocations: ['Paris'],
        })
        .run();
    }
  }

  function collectAllPages(sortDir: 'asc' | 'desc', pageSize: number): number[] {
    const ids: number[] = [];
    let page = 1;
    let totalCount = 0;
    for (;;) {
      const r = listMeasurementsPaged({
        page,
        pageSize,
        sort: 'downloadMbps',
        sortDir,
        filters: {},
      });
      totalCount = r.totalCount;
      ids.push(...r.rows.map((row) => row.id));
      if (r.rows.length < pageSize) {
        break;
      }
      page += 1;
    }
    expect(ids).toHaveLength(totalCount);
    return ids;
  }

  it('uses id as tie-breaker so paging over equal sort values is stable (asc)', () => {
    insertTiedRows(6);
    const ids = collectAllPages('asc', 3);
    // downloadMbps: ids 1/5-10 share 50, then 200 (id2), 500 (id3), NULL (id4 last).
    expect(ids).toEqual([1, 5, 6, 7, 8, 9, 10, 2, 3, 4]);
    expect(new Set(ids).size).toBe(ids.length);
  });

  it('uses id as tie-breaker so paging over equal sort values is stable (desc)', () => {
    insertTiedRows(6);
    const ids = collectAllPages('desc', 3);
    // desc: 500 (id3), 200 (id2), then 50s in descending id order, NULL pinned last.
    expect(ids).toEqual([3, 2, 10, 9, 8, 7, 6, 5, 1, 4]);
    expect(new Set(ids).size).toBe(ids.length);
  });

  it('keeps NULLs last in both directions', () => {
    insertTiedRows(6);
    const asc = listMeasurementsPaged({
      page: 1,
      pageSize: 25,
      sort: 'downloadMbps',
      sortDir: 'asc',
      filters: {},
    });
    const desc = listMeasurementsPaged({
      page: 1,
      pageSize: 25,
      sort: 'downloadMbps',
      sortDir: 'desc',
      filters: {},
    });
    expect(asc.rows[asc.rows.length - 1].downloadMbps).toBeNull();
    expect(desc.rows[desc.rows.length - 1].downloadMbps).toBeNull();
  });

  it('returns the same page for repeated identical requests', () => {
    insertTiedRows(6);
    const q = { page: 2, pageSize: 3, sort: 'downloadMbps', sortDir: 'asc', filters: {} } as const;
    const first = listMeasurementsPaged(q);
    const second = listMeasurementsPaged(q);
    expect(first.rows.map((r) => r.id)).toEqual(second.rows.map((r) => r.id));
    expect(first.totalCount).toBe(second.totalCount);
  });

  it('count and page rows reflect the same filtered result set', () => {
    insertTiedRows(6);
    const ids: number[] = [];
    let page = 1;
    let totalCount = 0;
    for (;;) {
      const r = listMeasurementsPaged({
        page,
        pageSize: 4,
        sort: 'timestamp',
        sortDir: 'asc',
        filters: { status: ['success'], server: 'paris' },
      });
      totalCount = r.totalCount;
      ids.push(...r.rows.map((row) => row.id));
      if (r.rows.length < 4) {
        break;
      }
      page += 1;
    }
    expect(ids).toHaveLength(totalCount);
    expect(totalCount).toBe(7);
  });
});
