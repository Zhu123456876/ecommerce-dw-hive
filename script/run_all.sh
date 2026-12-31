#!/bin/bash
set -e
LOG_DIR=$HOME/dw/logs
mkdir -p "$LOG_DIR"
LOG="$LOG_DIR/run_$(date +%Y%m%d_%H%M%S).log"

echo "[$(date '+%F %T')] ===== 数仓任务开始 =====" | tee -a "$LOG"

for f in 02_dq_check 03_dwd 04_dws 05_ads 06_dq_result; do
  echo "[$(date '+%F %T')] >>> $f" | tee -a "$LOG"
  hive -S -f "$HOME/dw/day1/$f.sql" >> "$LOG" 2>&1
  echo "[$(date '+%F %T')] <<< $f done" | tee -a "$LOG"
done

echo "[$(date '+%F %T')] ===== 全部完成 =====" | tee -a "$LOG"
