-- Keeps the Iceberg table studio.players equal to the game's players table.
-- quest runs this script as one job.

-- TODO(L11-2): the job reads, and nothing is ever committed.

-- Reads the whole table first, then its changes from the database's log.
CREATE TABLE players_source (
  player_id  STRING,
  level      INT,
  coins      BIGINT,
  PRIMARY KEY (player_id) NOT ENFORCED
) WITH (
  'connector' = 'postgres-cdc',
  'hostname' = 'postgres',
  'port' = '5432',
  'username' = 'studio',
  'password' = 'studio',
  'database-name' = 'studio',
  'schema-name' = 'public',
  'table-name' = 'players',
  'slot.name' = 'flink_players',
  'decoding.plugin.name' = 'pgoutput',
  'scan.incremental.snapshot.enabled' = 'true'
);

-- The lab's Iceberg catalog (Lakekeeper). It hands out storage locations and
-- signs requests, so no storage keys are needed here.
CREATE CATALOG lake WITH (
  'type' = 'iceberg',
  'catalog-type' = 'rest',
  'uri' = 'http://lakekeeper:8181/catalog',
  'warehouse' = 'lake'
);
CREATE DATABASE IF NOT EXISTS lake.studio;

CREATE TABLE IF NOT EXISTS lake.studio.players (
  player_id  STRING,
  level      INT,
  coins      BIGINT
  -- TODO(L11-2): an update of a player must replace a row. Which one?
) WITH (
  'format-version' = '2'
);

INSERT INTO lake.studio.players
SELECT player_id, level, coins FROM players_source;

-- TODO(L11-4): game design wants lake.studio.level_stats as well: level INT,
-- players BIGINT, coins BIGINT. When a player moves up a level, which rows of
-- that table change?
