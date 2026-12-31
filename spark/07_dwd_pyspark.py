# -*- coding: utf-8 -*-
# 用 PySpark 重算 DWD 层：过滤 + 去重 + 按天分区，逻辑同 03_dwd.sql
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (SparkSession.builder
         .appName("dwd_pyspark")
         .config("spark.sql.session.timeZone", "UTC")  # 与 Hive 一致，ts+8h 算北京时间
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

SRC = "hdfs:///warehouse/ods/user_behavior/UserBehavior.csv"
DST = "hdfs:///warehouse/dwd/user_behavior_di_pyspark"

schema = "user_id bigint, item_id bigint, category_id bigint, behavior_type string, ts bigint"
df = spark.read.csv(SRC, header=False, schema=schema)

clean = (df
    .filter(F.col("ts").between(1511539200, 1512316799))
    .filter(F.col("behavior_type").isin("pv", "buy", "cart", "fav"))
    .filter((F.col("user_id") > 0) & (F.col("item_id") > 0) & (F.col("category_id") > 0))
    .filter(F.col("user_id").isNotNull() & F.col("item_id").isNotNull() &
            F.col("category_id").isNotNull() & F.col("behavior_type").isNotNull() &
            F.col("ts").isNotNull())
    .dropDuplicates(["user_id", "item_id", "category_id", "behavior_type", "ts"])
    .withColumn("dt", F.date_format(F.from_unixtime(F.col("ts") + 28800), "yyyy-MM-dd"))
    .cache()
)

print("DWD rows:", clean.count())
clean.groupBy("dt").count().orderBy("dt").show(20, False)

clean.write.mode("overwrite").partitionBy("dt").format("orc").save(DST)
print("write done ->", DST)
spark.stop()
