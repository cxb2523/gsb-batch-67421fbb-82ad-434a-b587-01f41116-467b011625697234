import { and, asc, desc, gte, inArray, isNotNull, like, lt, lte, notInArray, or, sql } from 'drizzle-orm';

import { getDb } from './db/client';
import { alerts, type Measurement, measurements } from './db/schema';
import type { SortColumn, TableQuery } from './measurements-query';

export type Range = '6h' | '12h' | '24h' | '7d' | '30d';

const RANGE_MS: Record<Range, number> = {
  '6h': 6 * 60 * 60 * 1000,
  '12h': 12 * 60 * 60 * 1000,
  '24h': 24 * 60 * 60 * 1000,
  '7d': 7 * 24 * 60 * 60 * 1000,
  '30d': 30 * 24 * 60 * 60 * 1000,
};

export function isRange(value: string): value is Range {
  return value in RANGE_MS;
}

export function listMeasurements(range: Range): Measurement[] {
  const db = getDb();
  const since = new Date(Date.now() - RANGE_MS[range]);
  return db
    .select()
    .from(measurements)
    .where(gte(measurements.timestamp, since))
    .orderBy(desc(measurements.timestamp))
    .all();
}

export function cutoffForRetentionDays(retentionDays: number, now: Date = new Date()): Date {
  return new Date(now.getTime() - retentionDays * 24 * 60 * 60 * 1000);
}

function purgeMeasurementsOlderThan(cutoff: Date): number {
  const db = getDb();
  // Alerts are handled first, inside the same transaction as the measurement
  // delete. An alert is removed when either:
  //  - its own timestamp is older than the cutoff (existing retention rule), or
  //  - the measurement it points at will no longer exist after the purge.
  // Handling alerts first guarantees no alert keeps a measurement_id that
  // references a row deleted below. Any failure rolls the whole purge back,
  // leaving both tables in their pre-purge state.
  return db.transaction((tx) => {
    const survivingMeasurements = tx
      .select({ id: measurements.id })
      .from(measurements)
      .where(gte(measurements.timestamp, cutoff));

    tx.delete(alerts)
      .where(
        or(
          lt(alerts.timestamp, cutoff),
          and(isNotNull(alerts.measurementId), notInArray(alerts.measurementId, survivingMeasurements)),
        ),
      )
      .run();

    const m = tx.delete(measurements).where(lt(measurements.timestamp, cutoff)).run() as unknown as {
      changes: number;
    };
    return m.changes;
  });
}

export function purgeByRetention(retentionDays: number, now: Date = new Date()): number {
  return purgeMeasurementsOlderThan(cutoffForRetentionDays(retentionDays, now));
}

const SORT_MAP = {
  timestamp: measurements.timestamp,
  downloadMbps: measurements.downloadMbps,
  uploadMbps: measurements.uploadMbps,
  latencyLoadedMs: measurements.latencyLoadedMs,
  status: measurements.status,
} as const satisfies Record<SortColumn, unknown>;

export function listMeasurementsPaged(query: TableQuery): {
  rows: Measurement[];
  totalCount: number;
} {
  const db = getDb();
  const f = query.filters;
  const conds = [];

  if (f.time?.from != null) {
    conds.push(gte(measurements.timestamp, new Date(f.time.from)));
  }
  if (f.time?.to != null) {
    conds.push(lte(measurements.timestamp, new Date(f.time.to)));
  }

  if (f.download?.min != null) {
    conds.push(gte(measurements.downloadMbps, f.download.min));
  }
  if (f.download?.max != null) {
    conds.push(lte(measurements.downloadMbps, f.download.max));
  }
  if (f.upload?.min != null) {
    conds.push(gte(measurements.uploadMbps, f.upload.min));
  }
  if (f.upload?.max != null) {
    conds.push(lte(measurements.uploadMbps, f.upload.max));
  }
  if (f.latency?.min != null) {
    conds.push(gte(measurements.latencyLoadedMs, f.latency.min));
  }
  if (f.latency?.max != null) {
    conds.push(lte(measurements.latencyLoadedMs, f.latency.max));
  }

  if (f.status && f.status.length > 0) {
    conds.push(inArray(measurements.status, f.status));
  }
  if (f.server) {
    conds.push(like(sql`lower(${measurements.serverLocations})`, `%${f.server.toLowerCase()}%`));
  }

  const where = conds.length > 0 ? and(...conds) : undefined;

  // Deterministic ordering: order by the selected column (NULLs always last,
  // regardless of direction), then by id as a tie-breaker so rows sharing a
  // sort value keep the same relative position on every page request.
  const sortCol = SORT_MAP[query.sort];
  const nullsLast = sql`case when ${sortCol} is null then 1 else 0 end`;
  const direction = query.sortDir === 'asc' ? asc : desc;
  const orderClauses = [nullsLast, direction(sortCol), direction(measurements.id)];

  const countRow = db.select({ n: sql<number>`count(*)` }).from(measurements).where(where).get() as
    | { n: number }
    | undefined;
  const totalCount = countRow?.n ?? 0;

  const rows = db
    .select()
    .from(measurements)
    .where(where)
    .orderBy(...orderClauses)
    .limit(query.pageSize)
    .offset((query.page - 1) * query.pageSize)
    .all();

  return { rows, totalCount };
}
