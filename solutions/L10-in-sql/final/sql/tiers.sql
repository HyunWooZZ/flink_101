-- Every purchase with the tier its player had at that moment, for marketing.
-- quest runs this script as one job.

SET 'execution.checkpointing.interval' = '5s';

CREATE TABLE game_events (
  event_id    STRING,
  event_type  STRING,
  player_id   STRING,
  amount      BIGINT,
  event_time  TIMESTAMP_LTZ(3),
  WATERMARK FOR event_time AS event_time - INTERVAL '1' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'game.events',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'tiers',
  'scan.startup.mode' = 'earliest-offset',
  'scan.watermark.idle-timeout' = '5s',
  'format' = 'json',
  'json.timestamp-format.standard' = 'ISO-8601',
  'json.ignore-parse-errors' = 'true'
);

-- One record per change of a player's tier; valid_from says since when. Silent
-- most of the time, which must not hold the purchases back.
CREATE TABLE profiles (
  player_id   STRING,
  tier        STRING,
  valid_from  TIMESTAMP_LTZ(3),
  WATERMARK FOR valid_from AS valid_from,
  PRIMARY KEY (player_id) NOT ENFORCED
) WITH (
  'connector' = 'upsert-kafka',
  'topic' = 'studio.profiles',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'tiers-profiles',
  'scan.watermark.idle-timeout' = '2s',
  'key.format' = 'raw',
  'value.format' = 'json',
  'value.json.timestamp-format.standard' = 'ISO-8601'
);

CREATE TABLE tier_purchases (
  event_id   STRING,
  player_id  STRING,
  amount     BIGINT,
  tier       STRING,
  PRIMARY KEY (event_id) NOT ENFORCED
) WITH (
  'connector' = 'upsert-kafka',
  'topic' = 'studio.tier_purchases',
  'properties.bootstrap.servers' = 'kafka:9092',
  'key.format' = 'json',
  'value.format' = 'json'
);

INSERT INTO tier_purchases
SELECT e.event_id, e.player_id, e.amount, p.tier
FROM (SELECT * FROM game_events WHERE event_type = 'purchase') AS e
LEFT JOIN profiles FOR SYSTEM_TIME AS OF e.event_time AS p
ON e.player_id = p.player_id;
