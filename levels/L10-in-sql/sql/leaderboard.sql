-- The three players who spent most in every 10 seconds, for live ops.
-- quest runs this script as one job.

SET 'execution.checkpointing.interval' = '5s';

CREATE TABLE game_events (
  event_type  STRING,
  player_id   STRING,
  amount      BIGINT,
  event_time  TIMESTAMP_LTZ(3),
  WATERMARK FOR event_time AS event_time - INTERVAL '3' SECOND
) WITH (
  'connector' = 'kafka',
  'topic' = 'game.events',
  'properties.bootstrap.servers' = 'kafka:9092',
  'properties.group.id' = 'leaderboard',
  'scan.startup.mode' = 'earliest-offset',
  'scan.watermark.idle-timeout' = '5s',
  'format' = 'json',
  'json.timestamp-format.standard' = 'ISO-8601',
  'json.ignore-parse-errors' = 'true'
);

CREATE TABLE leaderboard (
  window_start  TIMESTAMP(3),
  place         BIGINT,
  player_id     STRING,
  spend         BIGINT,
  PRIMARY KEY (window_start, place) NOT ENFORCED
) WITH (
  'connector' = 'upsert-kafka',
  'topic' = 'studio.leaderboard',
  'properties.bootstrap.servers' = 'kafka:9092',
  'key.format' = 'json',
  'value.format' = 'json'
);

INSERT INTO leaderboard
SELECT
  window_start,
  -- TODO(L10-2): everybody is first. Which rows of a window should get a
  -- place, and who comes first when two players spent the same?
  CAST(1 AS BIGINT) AS place,
  player_id,
  SUM(amount) AS spend
FROM TABLE(TUMBLE(TABLE game_events, DESCRIPTOR(event_time), INTERVAL '10' SECOND))
WHERE event_type = 'purchase'
GROUP BY window_start, window_end, player_id;
