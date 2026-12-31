USE dw;

SELECT '1_time_out_of_range' AS rule, COUNT(*) AS bad_cnt
FROM ods_user_behavior_raw
WHERE ts < 1511539200 OR ts > 1512316799;

SELECT '2_invalid_behavior' AS rule, COUNT(*) AS bad_cnt
FROM ods_user_behavior_raw
WHERE behavior_type NOT IN ('pv', 'buy', 'cart', 'fav');

SELECT '3_bad_or_null_key' AS rule, COUNT(*) AS bad_cnt
FROM ods_user_behavior_raw
WHERE user_id <= 0 OR item_id <= 0 OR category_id <= 0
   OR user_id IS NULL OR item_id IS NULL OR category_id IS NULL;

SELECT '4_dup_row' AS rule, COUNT(*) AS bad_cnt
FROM (
  SELECT user_id, item_id, behavior_type, ts
  FROM ods_user_behavior_raw
  GROUP BY user_id, item_id, behavior_type, ts
  HAVING COUNT(*) > 1
) t;

SELECT '5_null_field' AS rule, COUNT(*) AS bad_cnt
FROM ods_user_behavior_raw
WHERE user_id IS NULL OR item_id IS NULL OR category_id IS NULL
   OR behavior_type IS NULL OR ts IS NULL;
