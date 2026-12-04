import { DatabaseSync } from "node:sqlite";
import { mkdirSync, statSync } from "node:fs";
import path from "node:path";
import { reject } from "./errors.mjs";

const MAX_RESOURCES = 100;
// Every resource is one JSON document in SQLite, keyed by id and kind.
export function openStore(dataDirectory, maxRuns) {
  mkdirSync(dataDirectory, { recursive: true, mode: 0o700 });
  const file = path.join(dataDirectory, "leeds.sqlite");
  const db = new DatabaseSync(file);
  db.exec(
    "PRAGMA journal_mode=WAL; PRAGMA foreign_keys=ON; PRAGMA busy_timeout=3000;",
  );
  db.exec(`CREATE TABLE IF NOT EXISTS workspace(id INTEGER PRIMARY KEY CHECK(id=1),name TEXT NOT NULL);
 INSERT OR IGNORE INTO workspace(id,name) VALUES(1,'Local workspace');
 CREATE TABLE IF NOT EXISTS resources(id TEXT PRIMARY KEY,kind TEXT NOT NULL,data TEXT NOT NULL);
 CREATE INDEX IF NOT EXISTS resources_kind ON resources(kind);`);
  // Retention settings arrived after the first release; older files gain them.
  const columns = db
    .prepare("PRAGMA table_info(workspace)")
    .all()
    .map((c) => c.name);
  if (!columns.includes("retainDays"))
    db.exec("ALTER TABLE workspace ADD COLUMN retainDays INTEGER");
  if (!columns.includes("maxStorageMB"))
    db.exec(
      "ALTER TABLE workspace ADD COLUMN maxStorageMB INTEGER NOT NULL DEFAULT 1024",
    );
  const getWorkspace = () => ({
    ...db
      .prepare(
        "SELECT name, retainDays, maxStorageMB FROM workspace WHERE id=1",
      )
      .get(),
  });
  const pragma = (name) => Object.values(db.prepare(`PRAGMA ${name}`).get())[0];
  // Bytes held by live pages: deleting rows lowers it at once, while the file
  // itself only shrinks on VACUUM.
  const usedBytes = () =>
    (pragma("page_count") - pragma("freelist_count")) * pragma("page_size");
  const fileBytes = () => statSync(file).size;
  const list = (kind) =>
    db
      .prepare("SELECT data FROM resources WHERE kind=? ORDER BY rowid DESC")
      .all(kind)
      .map((v) => JSON.parse(v.data));
  // List views select only metadata inside SQLite; complete datasets stay on detail/export.
  const RUN_SUMMARY_FIELDS = `
    SELECT id,
      json_extract(data,'$.actorId') AS actorId,
      json_extract(data,'$.actorName') AS actorName,
      json_extract(data,'$.status') AS status,
      json_extract(data,'$.createdAt') AS createdAt,
      json_extract(data,'$.startedAt') AS startedAt,
      json_extract(data,'$.finishedAt') AS finishedAt,
      json_extract(data,'$.resultCount') AS resultCount,
      json_extract(data,'$.error') AS error
    FROM resources WHERE kind='run'`;
  const runSummaries = (limit = maxRuns) =>
    db.prepare(`${RUN_SUMMARY_FIELDS} ORDER BY rowid DESC LIMIT ?`).all(limit);
  // Retention walks creation time, oldest first, so a row's age decides deletion
  // even when rows were inserted in another order (imports, restarts, clock skew).
  // The row id breaks ties so the order is total and stable.
  const runSummariesByAge = () =>
    db
      .prepare(
        `${RUN_SUMMARY_FIELDS} ORDER BY json_extract(data,'$.createdAt') ASC, rowid ASC`,
      )
      .all();
  const countResources = (kind) =>
    db.prepare("SELECT COUNT(*) AS n FROM resources WHERE kind=?").get(kind).n;
  const find = (id, kind) => {
    const row = db
      .prepare("SELECT data FROM resources WHERE id=? AND kind=?")
      .get(id, kind);
    if (!row) reject(404, "Resource not found");
    return JSON.parse(row.data);
  };
  const save = (kind, data) =>
    db
      .prepare(
        "INSERT INTO resources(id,kind,data) VALUES(?,?,?) ON CONFLICT(id) DO UPDATE SET data=excluded.data",
      )
      .run(data.id, kind, JSON.stringify(data));
  // The single statement every deletion uses, including retention and cleanup,
  // so a row can only disappear through one path and its result is observable.
  const deleteRow = db.prepare("DELETE FROM resources WHERE id=? AND kind=?");
  const deleteRunRow = (id) => deleteRow.run(id, "run").changes;
  const remove = (id, kind) => {
    find(id, kind);
    deleteRow.run(id, kind);
  };
  const capacity = (kind) => {
    if (countResources(kind) >= MAX_RESOURCES)
      reject(409, `Limit of ${MAX_RESOURCES} ${kind} resources reached`);
  };
  return {
    db,
    getWorkspace,
    usedBytes,
    fileBytes,
    list,
    runSummaries,
    runSummariesByAge,
    countResources,
    find,
    save,
    remove,
    deleteRunRow,
    capacity,
  };
}
