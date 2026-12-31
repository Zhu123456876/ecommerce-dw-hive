# 电商用户行为离线数仓（Hive / PySpark）

> 数据源：阿里云天池 UserBehavior（淘宝用户行为，2017-11-25 ~ 2017-12-03）
> 环境：Hadoop 3.3.6（伪分布式）+ Hive 3.1.2 + Spark 3.5.1 + MySQL 元数据
> 采样：取原始文件前 10,000,001 行（约 10%，原始全量 100,150,807 行）
> 输出：ODS → DWD → DWS → ADS 四层，9 天分区，5 张 ADS 指标表 + 1 张质量结果表

---

## 1. 分层与血缘

```mermaid
flowchart LR
  RAW[UserBehavior.csv<br/>10,000,001 行] --> ODS[ods_user_behavior_raw<br/>EXTERNAL / TEXTFILE]
  ODS --> DWD[dwd_user_behavior_di<br/>9,994,442 行 / ORC / 9 分区]
  DWD --> DWS1[dws_user_behavior_1d<br/>690,182 行]
  DWD --> DWS3[dws_category_behavior_1d<br/>53,855 行]
  DWS1 --> DWS2[dws_site_overview_1d<br/>9 行]
  DWS1 --> ADS1[ads_retention_1d<br/>次日/7日留存]
  DWS1 --> ADS2[ads_funnel_1d<br/>浏览→加购/收藏→购买]
  DWS1 --> ADS3[ads_user_repurchase<br/>复购率]
  DWS3 --> ADS4[ads_top_category<br/>Top10 类目]
  DWD --> ADS5[ads_active_hour<br/>24 小时活跃]
  ODS --> ADS6[ads_dq_result<br/>质量校验结果落表]
```

---

## 2. 表清单（数据字典）

### 2.1 ODS 原始层

| 表名 | 字段 | 分区 | 存储 | 行数 |
|---|---|---|---|---|
| `ods_user_behavior_raw` | user_id BIGINT, item_id BIGINT, category_id BIGINT, behavior_type STRING, ts BIGINT | 无 | TEXTFILE（逗号分隔，无表头） | 10,000,001 |

HDFS 路径：`/warehouse/ods/user_behavior`

### 2.2 DWD 明细清洗层

| 表名 | 字段 | 分区 | 存储 | 行数 |
|---|---|---|---|---|
| `dwd_user_behavior_di` | user_id, item_id, category_id, behavior_type, ts | `dt STRING`（9 个：2017-11-25 ~ 2017-12-03） | ORC | 9,994,442 |

HDFS 路径：`/warehouse/dwd/user_behavior_di`

清洗规则：
1. 时间戳越界过滤：`ts BETWEEN 1511539200 AND 1512316799`（= 北京时间 11-25 00:00:00 ~ 12-03 23:59:59）
2. 行为类型合法：`behavior_type IN ('pv','cart','fav','buy')`
3. 主键有效：user_id / item_id / category_id 非空且 > 0
4. 完全重复去重：`SELECT DISTINCT`（按全部 5 个字段）
5. 日期分区：`from_unixtime(ts + 28800, 'yyyy-MM-dd')`（Hive JVM 时区为 UTC，+8 小时转北京时间）

### 2.3 DWS 汇总层

| 表名 | 字段 | 分区 | 行数 |
|---|---|---|---|
| `dws_user_behavior_1d` | user_id, pv_cnt, cart_cnt, fav_cnt, buy_cnt | dt | 690,182 |
| `dws_site_overview_1d` | uv, pv_cnt, cart_cnt, fav_cnt, buy_cnt, buy_uv | dt | 9 |
| `dws_category_behavior_1d` | category_id, pv_cnt, cart_cnt, fav_cnt, buy_cnt, uv, buy_uv | dt | 53,855 |

全部 ORC 存储；HDFS 路径在 `/warehouse/dws/` 下。

### 2.4 ADS 应用层

| 表名 | 字段 | 行数 | 用途 |
|---|---|---|---|
| `ads_retention_1d` | dt, uv, next_day_uv, next_day_rate, d7_uv, d7_rate | 9 | 次日 / 7 日留存 |
| `ads_funnel_1d` | dt, pv_uv, cart_uv, fav_uv, buy_uv, cart_rate, fav_rate, buy_rate | 9 | 转化漏斗 |
| `ads_user_repurchase` | buy_users, repeat_buy_users, repeat_rate, avg_buy_days | 1 | 复购分析 |
| `ads_top_category` | rank_no, category_id, pv_cnt, buy_cnt, buy_rate | 10 | Top10 类目 |
| `ads_active_hour` | hr, uv, pv_cnt | 24 | 活跃时段 |
| `ads_dq_result` | check_date, rule_code, rule_name, bad_cnt, status | 5 | 质量校验结果落表 |

---

## 3. 指标口径

| 指标 | 口径 |
|---|---|
| 有效行为 | 时间在 11-25 00:00 ~ 12-03 23:59（北京时间）+ 行为合法 + 主键有效 + 去重 |
| dt（业务日） | `from_unixtime(ts + 28800, 'yyyy-MM-dd')` |
| UV | 当天 `distinct user_id`（在 `dws_user_behavior_1d` 中按 user 一行） |
| 次日留存率 | 当日活跃用户中，次日仍有行为的用户数 ÷ 当日活跃用户数 |
| 7 日留存率 | 当日活跃用户中，第 7 天后仍有行为的用户数 ÷ 当日活跃用户数（仅 11-25、11-26 可算） |
| 漏斗 UV | 当天有 pv / cart / fav / buy 行为的去重用户数 |
| 转化率 | 对应行为 UV ÷ pv_uv |
| 复购率 | 周期内购买天数 ≥ 2 的用户数 ÷ 周期内有购买的用户数 |
| 人均购买天数 | 购买 user-day 数 ÷ 购买用户数 |
| 类目 buy_rate | `buy_cnt / pv_cnt`（行为次数维度，非去重用户） |

---

## 4. 数据质量校验（ODS 层扫描，5 类）

| 规则 | 命中行数 | 处理动作 |
|---|---|---|
| 时间越界（ts 不在 11-25 ~ 12-03） | **5,554** | DWD 过滤 |
| 行为类型非法 | 0 | — |
| 主键异常（≤0 / NULL） | 0 | — |
| 完全重复记录（user_id+item_id+behavior_type+ts） | **5 组** | DWD `DISTINCT` |
| 空值字段 | 0 | — |

对账：`10,000,001 − 5,554 = 9,994,447`，再 `− 5 = 9,994,442` = DWD 实际行数 ✅

校验结果已落表 `ads_dq_result`（`check_date / rule_code / rule_name / bad_cnt / status`），每日调度自动重算：

| rule_code | rule_name | bad_cnt | status |
|---|---|---|---|
| DQ01 | 时间越界 | 5554 | FAIL |
| DQ02 | 行为类型非法 | 0 | PASS |
| DQ03 | 主键异常 | 0 | PASS |
| DQ04 | 完全重复组 | 5 | FAIL |
| DQ05 | 空值字段 | 0 | PASS |

---

## 5. 关键结果

| 指标 | 数值 |
|---|---|
| ODS 总行数 | 10,000,001 |
| DWD 行数 / 分区数 | 9,994,442 / 9 天 |
| DWS 用户日粒度行数 | 690,182 |
| DWS 类目日粒度行数 | 53,855 |
| 全周期 pv / cart / fav / buy | 8,944,511 / 559,132 / 291,657 / 199,142 |
| 次日留存（11-25 ~ 11-30） | 77.7% ~ 79.7% |
| 7 日留存（11-25 / 11-26） | 98.52% / 98.25% |
| 漏斗转化率（区间） | 加购 ~35%、收藏 ~17%、购买 ~19%-21% |
| 复购 | 购买用户 66,452，复购用户 36,674，复购率 **55.19%**，人均 1.99 天 |
| Top 类目 | #1 `4756105`：pv 483,732 / buy 2,944；转化最高 `4801426`：1.40% |
| 活跃时段 | 峰值 21 点 pv 753,741；低谷 4-5 点 4~5 万 |

> ⚠️ 说明：样本为文件前 1000 万行（非随机抽样），用户池高度重合，留存等相对指标绝对值偏高；口径以第 3 节定义为准。

---

## 6. 问题排查记录

| 现象 | 原因 | 解决 |
|---|---|---|
| `Unable to instantiate SessionHiveMetaStoreClient` | metastore 后端 MySQL 没启动 | `systemctl start mysqld` |
| 分区多出 `2017-11-24` | shell 是 CST 但 Hive JVM 是 UTC，日期切错 | `from_unixtime(ts + 28800, 'yyyy-MM-dd')` |
| `Map local work exhausted memory` | JOIN 被自动转 MapJoin，本地哈希表超内存 | `SET hive.auto.convert.join=false;` 改走 MR join |
| MapJoin OOM 后仍失败 | `hive.exec.mode.local.auto=false` 管的是本地模式，不是 MapJoin | 关 `auto.convert.join` 才生效 |
| 重启后 `SessionHiveMetaStoreClient` 报错，日志 `TSocket.open ... Connection refused` | 配了远程 metastore，9083 的 metastore 服务没起（不只是 MySQL） | `nohup hive --service metastore > ~/metastore.log 2>&1 &` |
| 原始数据 min_time = 1905 / max_time = 2037 | 源数据有时间戳越界脏行（5,554 条） | 质量校验 + DWD 过滤 |

---

## 7. 脚本清单

| 文件 | 作用 |
|---|---|
| `01_ods.sql` | 建库 dw、建 ODS 外部表 |
| `02_dq_check.sql` | 5 类质量校验 SQL |
| `03_dwd.sql` | 建 DWD 分区表 + 清洗写入 |
| `04_dws.sql` | 3 张 DWS 汇总表 |
| `05_ads.sql` | 5 张 ADS 指标表 |
| `06_dq_result.sql` | 质量校验结果落表 `ads_dq_result` |
| `07_dwd_pyspark.py` | **PySpark 重算 DWD**：读 ODS → 过滤/去重 → 写 ORC 按天分区 `/warehouse/dwd/user_behavior_di_pyspark`，行数与 Hive 版逐日一致（9,994,442） |
| `run_all.sh` | 一键调度：02 → 03 → 04 → 05 → 06（Spark 版为独立对照实验，不接入日常调度） |

**调度方式**

- 手动/重跑：`bash ~/dw/run_all.sh`，日志写 `~/dw/logs/run_YYYYMMDD_HHMMSS.log`
- crontab 定时（每天 02:00）：
  `0 2 * * * bash -lc 'source ~/.bashrc; /home/zjt/dw/run_all.sh >> /home/zjt/dw/logs/cron.log 2>&1'`
- 单条执行：`hive -S -f ~/dw/day1/0X_xxx.sql`

---

## 8. 项目成果摘要

**技术栈**：Hive / HDFS / MapReduce / PySpark / Power BI / SQL

- 基于天池 UserBehavior 1000 万条行为，按 **ODS→DWD→DWS→ADS** 四层建模，产出 9 天分区明细与 6 张 ADS 表（含质量结果表）
- 设计 5 类数据质量规则（时间越界 / 行为非法 / 主键异常 / 重复 / 空值），清洗 5,554 条越界数据与 5 组重复，ODS→DWD 行数对账一致，结果落表 `ads_dq_result`
- 实现次日/7 日留存、行为漏斗、复购率、Top 类目、小时活跃 5 类指标；定位并解决 Hive JVM 时区错位与 MapJoin 本地内存溢出问题
- 编写 `run_all.sh` + crontab 定时调度，串起 5 个脚本每日自动产出
- 另用 **PySpark** 重写 DWD 清洗逻辑（`spark-submit --master local[2]`），9 个分区行数与 Hive 版逐日对齐（9,994,442 行），验证 Spark SQL / DataFrame 与 Hive 结果一致性
