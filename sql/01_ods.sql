CREATE DATABASE IF NOT EXISTS dw;
USE dw;

CREATE EXTERNAL TABLE IF NOT EXISTS ods_user_behavior_raw (
  user_id BIGINT,
  item_id BIGINT,
  category_id BIGINT,
  behavior_type STRING,
  ts BIGINT
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/warehouse/ods/user_behavior';
