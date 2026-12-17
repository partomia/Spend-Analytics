# Hue saved queries and Cloudera Data Visualization

## Hue import files
- When the Hue API is closed (Knox SSO), generate import files per warehouse Hue: a JSON list of `desktop.document2`
  records - one directory record plus one record per query, each in a folder.
- Match the target Hue's export exactly: ask the user to save and export one query in that Hue, then use it as the
  template. What mattered: `parent_directory` as `[uuid, version, is_history]` (not just the uuid), `last_modified`,
  no `tags` field, and the snippet's `connector`, `dialect` and `compute/namespace` copied from the export.
  Clear the template's `result` before storing it.
- Each saved query's description: the requirement it shows, expected rows/checksum, measured runtime with its
  conditions, evidence file. Test the SQL text of each saved query before shipping.
- Also generate plain `.sql` copies and an IMPORT_STEPS.md as a fallback.

## CDV
- Connections per user profile (a separate analyst connection logs in as the analyst so Ranger applies in dashboards).
- Views behind dashboards: SECURITY INVOKER (see governance).
- Pre-aggregates behind slow visuals are labelled (they cut first loads from 19-55 s to 1-4 s here); compare only the
  visuals they back; other visuals may come from CDV's result cache.
- When a warehouse is replaced: repoint both connections, re-verify every visual and the analyst view.

## Running the demo in Hue as a test user
- Sign in from a private window as that user and run `SELECT current_user` first; a reused SSO session runs as
  the admin (no masks, all rows).
- A non-admin user needs metadata grants before Hue can run anything (catalog `hive` + `hive.default`,
  `information_schema` select, cm_hive `read` for ShowSchemas/ShowTables): see `governance-ranger.md`.
- Hue sends the editor buffer as one statement unless statements end with `;` (Trino SYNTAX_ERROR); run one
  statement at a time.
- A statement that UNIONs a table the user is denied fails as a whole: keep deliberate denials in their own query.
- Hue on Trino opens every session with `USE "hive"."default"` and its database picker cannot set a catalog. SQL
  that relied on a JDBC default catalog (`catalog=iceberg`) then resolves lake tables in `hive` and fails with
  `UNSUPPORTED_TABLE_TYPE` (Iceberg tables). Name the catalog in every Trino saved query
  (`iceberg.<schema>.<table>`); validate cheaply with `EXPLAIN (TYPE VALIDATE)` after `USE "hive"."default"`.
