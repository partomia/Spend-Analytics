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
