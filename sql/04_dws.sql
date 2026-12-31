USE dw;

SET hive.exec.dynamic.partition=true;
SET hive.exec.dynamic.partition.mode=nonstrict;

-- 1) 用户天粒度汇总（留存/复购的底表）
CREATE EXTERNAL TABLE IF NOT EXISTS dws_user_behavior_1d (
  user_id BIGINT,
  pv_cnt BIGINT,
  cart_cnt BIGINT,
  fav_cnt BIGINT,
  buy_cnt BIGINT
)
PARTITIONED BY (dt STRING)
STORED AS ORC
LOCATION '/warehouse/dws/user_behavior_1d';

INSERT OVERWRITE TABLE dws_user_behavior_1d PARTITION (dt)
SELECT user_id,
       SUM(IF(behavior_type = 'pv', 1, 0))   AS pv_cnt,
       SUM(IF(behavior_type = 'cart', 1, 0)) AS cart_cnt,
       SUM(IF(behavior_type = 'fav', 1, 0))  AS fav_cnt,
       SUM(IF(behavior_type = 'buy', 1, 0))  AS buy_cnt,
       dt
FROM dwd_user_behavior_di
GROUP BY user_id, dt;

-- 2) 全站天粒度总览（趋势图底表）
CREATE EXTERNAL TABLE IF NOT EXISTS dws_site_overview_1d (
  uv BIGINT,
  pv_cnt BIGINT,
  cart_cnt BIGINT,
  fav_cnt BIGINT,
  buy_cnt BIGINT,
  buy_uv BIGINT
)
PARTITIONED BY (dt STRING)
STORED AS ORC
LOCATION '/warehouse/dws/site_overview_1d';

INSERT OVERWRITE TABLE dws_site_overview_1d PARTITION (dt)
SELECT COUNT(*)                AS uv,
       SUM(pv_cnt)             AS pv_cnt,
       SUM(cart_cnt)           AS cart_cnt,
       SUM(fav_cnt)            AS fav_cnt,
       SUM(buy_cnt)            AS buy_cnt,
       SUM(IF(buy_cnt > 0, 1, 0)) AS buy_uv,
       dt
FROM dws_user_behavior_1d
GROUP BY dt;

-- 3) 类目天粒度汇总（Top 类目底表）
CREATE EXTERNAL TABLE IF NOT EXISTS dws_category_behavior_1d (
  category_id BIGINT,
  pv_cnt BIGINT,
  cart_cnt BIGINT,
  fav_cnt BIGINT,
  buy_cnt BIGINT,
  uv BIGINT,
  buy_uv BIGINT
)
PARTITIONED BY (dt STRING)
STORED AS ORC
LOCATION '/warehouse/dws/category_behavior_1d';

INSERT OVERWRITE TABLE dws_category_behavior_1d PARTITION (dt)
SELECT category_id,
       SUM(pv_cnt)               AS pv_cnt,
       SUM(cart_cnt)             AS cart_cnt,
       SUM(fav_cnt)              AS fav_cnt,
       SUM(buy_cnt)              AS buy_cnt,
       COUNT(*)                  AS uv,
       SUM(IF(buy_cnt > 0, 1, 0)) AS buy_uv,
       dt
FROM (
  SELECT category_id, user_id, dt,
         SUM(IF(behavior_type = 'pv', 1, 0))   AS pv_cnt,
         SUM(IF(behavior_type = 'cart', 1, 0)) AS cart_cnt,
         SUM(IF(behavior_type = 'fav', 1, 0))  AS fav_cnt,
         SUM(IF(behavior_type = 'buy', 1, 0))  AS buy_cnt
  FROM dwd_user_behavior_di
  GROUP BY category_id, user_id, dt
) t
GROUP BY category_id, dt;
