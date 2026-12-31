SET hive.auto.convert.join=false;
USE dw;

-- 1) 留存：次日 / 7日
CREATE EXTERNAL TABLE IF NOT EXISTS ads_retention_1d (
  dt STRING,
  uv BIGINT,
  next_day_uv BIGINT,
  next_day_rate DOUBLE,
  d7_uv BIGINT,
  d7_rate DOUBLE
)
STORED AS ORC
LOCATION '/warehouse/ads/retention_1d';

INSERT OVERWRITE TABLE ads_retention_1d
SELECT a.dt,
       COUNT(*) AS uv,
       COUNT(b.user_id) AS next_day_uv,
       ROUND(COUNT(b.user_id) / COUNT(*), 4) AS next_day_rate,
       COUNT(c.user_id) AS d7_uv,
       ROUND(COUNT(c.user_id) / COUNT(*), 4) AS d7_rate
FROM (SELECT DISTINCT dt, user_id FROM dws_user_behavior_1d) a
LEFT JOIN (SELECT DISTINCT dt, user_id FROM dws_user_behavior_1d) b
  ON a.user_id = b.user_id AND b.dt = date_add(a.dt, 1)
LEFT JOIN (SELECT DISTINCT dt, user_id FROM dws_user_behavior_1d) c
  ON a.user_id = c.user_id AND c.dt = date_add(a.dt, 7)
GROUP BY a.dt;

-- 2) 每日漏斗：浏览 -> 加购 / 收藏 -> 购买
CREATE EXTERNAL TABLE IF NOT EXISTS ads_funnel_1d (
  dt STRING,
  pv_uv BIGINT,
  cart_uv BIGINT,
  fav_uv BIGINT,
  buy_uv BIGINT,
  cart_rate DOUBLE,
  fav_rate DOUBLE,
  buy_rate DOUBLE
)
STORED AS ORC
LOCATION '/warehouse/ads/funnel_1d';

INSERT OVERWRITE TABLE ads_funnel_1d
SELECT dt, pv_uv, cart_uv, fav_uv, buy_uv,
       ROUND(cart_uv / pv_uv, 4),
       ROUND(fav_uv / pv_uv, 4),
       ROUND(buy_uv / pv_uv, 4)
FROM (
  SELECT dt,
    SUM(IF(pv_cnt   > 0, 1, 0)) AS pv_uv,
    SUM(IF(cart_cnt > 0, 1, 0)) AS cart_uv,
    SUM(IF(fav_cnt  > 0, 1, 0)) AS fav_uv,
    SUM(IF(buy_cnt  > 0, 1, 0)) AS buy_uv
  FROM dws_user_behavior_1d
  GROUP BY dt
) t;

-- 3) 复购（全周期）
CREATE EXTERNAL TABLE IF NOT EXISTS ads_user_repurchase (
  buy_users BIGINT,
  repeat_buy_users BIGINT,
  repeat_rate DOUBLE,
  avg_buy_days DOUBLE
)
STORED AS ORC
LOCATION '/warehouse/ads/user_repurchase';

INSERT OVERWRITE TABLE ads_user_repurchase
SELECT COUNT(*) AS buy_users,
       SUM(IF(buy_days >= 2, 1, 0)) AS repeat_buy_users,
       ROUND(SUM(IF(buy_days >= 2, 1, 0)) / COUNT(*), 4) AS repeat_rate,
       ROUND(AVG(buy_days), 2) AS avg_buy_days
FROM (
  SELECT user_id, COUNT(*) AS buy_days
  FROM dws_user_behavior_1d
  WHERE buy_cnt > 0
  GROUP BY user_id
) t;

-- 4) Top 10 类目（按 pv，全周期）
CREATE EXTERNAL TABLE IF NOT EXISTS ads_top_category (
  rank_no INT,
  category_id BIGINT,
  pv_cnt BIGINT,
  buy_cnt BIGINT,
  buy_rate DOUBLE
)
STORED AS ORC
LOCATION '/warehouse/ads/top_category';

INSERT OVERWRITE TABLE ads_top_category
SELECT ROW_NUMBER() OVER (ORDER BY pv_cnt DESC) AS rank_no,
       category_id, pv_cnt, buy_cnt,
       ROUND(buy_cnt / pv_cnt, 4) AS buy_rate
FROM (
  SELECT category_id, SUM(pv_cnt) AS pv_cnt, SUM(buy_cnt) AS buy_cnt
  FROM dws_category_behavior_1d
  GROUP BY category_id
) t
ORDER BY pv_cnt DESC
LIMIT 10;

-- 5) 活跃时段（按小时）
CREATE EXTERNAL TABLE IF NOT EXISTS ads_active_hour (
  hr INT,
  uv BIGINT,
  pv_cnt BIGINT
)
STORED AS ORC
LOCATION '/warehouse/ads/active_hour';

INSERT OVERWRITE TABLE ads_active_hour
SELECT hour(from_unixtime(ts + 28800)) AS hr,
       COUNT(DISTINCT user_id) AS uv,
       SUM(IF(behavior_type = 'pv', 1, 0)) AS pv_cnt
FROM dwd_user_behavior_di
GROUP BY hour(from_unixtime(ts + 28800))
ORDER BY hr;
