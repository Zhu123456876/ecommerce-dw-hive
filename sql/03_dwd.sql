USE dw;

SET hive.exec.dynamic.partition=true;
SET hive.exec.dynamic.partition.mode=nonstrict;

CREATE EXTERNAL TABLE IF NOT EXISTS dwd_user_behavior_di (
  user_id BIGINT,
  item_id BIGINT,
  category_id BIGINT,
  behavior_type STRING,
  ts BIGINT
)
PARTITIONED BY (dt STRING)
STORED AS ORC
LOCATION '/warehouse/dwd/user_behavior_di';

INSERT OVERWRITE TABLE dwd_user_behavior_di PARTITION (dt)
SELECT DISTINCT
       user_id, item_id, category_id, behavior_type, ts,
       from_unixtime(ts + 28800, 'yyyy-MM-dd') AS dt
FROM ods_user_behavior_raw
WHERE ts BETWEEN 1511539200 AND 1512316799
  AND behavior_type IN ('pv', 'buy', 'cart', 'fav')
  AND user_id IS NOT NULL AND item_id IS NOT NULL AND category_id IS NOT NULL
  AND user_id > 0 AND item_id > 0 AND category_id > 0;
