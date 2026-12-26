-- Keeps the Iceberg table studio.players equal to the game's players table.
-- quest runs this script as one job.

SET 'execution.checkpointing.interval' = '5s';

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
  coins      BIGINT,
  PRIMARY KEY (player_id) NOT ENFORCED
) WITH (
  'format-version' = '2',
  'write.upsert.enabled' = 'true'
);

INSERT INTO lake.studio.players
SELECT player_id, level, coins FROM players_source;

CREATE TABLE IF NOT EXISTS lake.studio.level_stats (
  level    INT,
  players  BIGINT,
  coins    BIGINT,
  PRIMARY KEY (level) NOT ENFORCED
) WITH (
  'format-version' = '2',
  'write.upsert.enabled' = 'true'
);

-- Both INSERTs run in one job and share its reader, so there is one replication
-- slot, and one checkpoint commits both tables.
INSERT INTO lake.studio.level_stats
SELECT level, COUNT(*) AS players, SUM(coins) AS coins
FROM players_source
GROUP BY level;
