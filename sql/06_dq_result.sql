USE dw;

CREATE EXTERNAL TABLE IF NOT EXISTS ads_dq_result (
  check_date STRING,
  rule_code STRING,
  rule_name STRING,
  bad_cnt BIGINT,
  status STRING
)
STORED AS ORC
LOCATION '/warehouse/ads/dq_result';

INSERT OVERWRITE TABLE ads_dq_result
SELECT current_date(), 'DQ01', '时间越界', COUNT(*),
       IF(COUNT(*) = 0, 'PASS', 'FAIL')
FROM ods_user_behavior_raw
WHERE ts < 1511539200 OR ts > 1512316799
UNION ALL
SELECT current_date(), 'DQ02', '行为类型非法', COUNT(*),
       IF(COUNT(*) = 0, 'PASS', 'FAIL')
FROM ods_user_behavior_raw
WHERE behavior_type NOT IN ('pv', 'buy', 'cart', 'fav')
UNION ALL
SELECT current_date(), 'DQ03', '主键异常', COUNT(*),
       IF(COUNT(*) = 0, 'PASS', 'FAIL')
FROM ods_user_behavior_raw
WHERE user_id <= 0 OR item_id <= 0 OR category_id <= 0
   OR user_id IS NULL OR item_id IS NULL OR category_id IS NULL
UNION ALL
SELECT current_date(), 'DQ04', '完全重复组', COUNT(*),
       IF(COUNT(*) = 0, 'PASS', 'FAIL')
FROM (
  SELECT user_id, item_id, behavior_type, ts
  FROM ods_user_behavior_raw
  GROUP BY user_id, item_id, behavior_type, ts
  HAVING COUNT(*) > 1
) t
UNION ALL
SELECT current_date(), 'DQ05', '空值字段', COUNT(*),
       IF(COUNT(*) = 0, 'PASS', 'FAIL')
FROM ods_user_behavior_raw
WHERE user_id IS NULL OR item_id IS NULL OR category_id IS NULL
   OR behavior_type IS NULL OR ts IS NULL;
