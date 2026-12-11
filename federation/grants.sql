-- Federation demo grants (approved 2026-12-11; dummy demo databases only).
-- DEMO-ONLY AND BROAD: the Oracle *ANY TABLE privileges reach every schema in FREEPDB1, not just
-- FED_DEMO. Do not copy them to a database holding real data. Applied by
-- `federation/ec2.py` (passwords on stdin), see federation/README.md.

-- MySQL, as root: the Trino catalog's user `trino` on the demo database
-- [mysql]
GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, DROP, ALTER, INDEX ON fed_demo.* TO 'trino'@'%';

-- Oracle, as system in FREEPDB1: the Trino catalog's user TRINO_DEMO, and FED_DEMO's quota
-- [oracle]
GRANT SELECT ANY TABLE, INSERT ANY TABLE, UPDATE ANY TABLE, DELETE ANY TABLE,
      CREATE ANY TABLE, DROP ANY TABLE TO TRINO_DEMO;
ALTER USER FED_DEMO QUOTA UNLIMITED ON USERS;
