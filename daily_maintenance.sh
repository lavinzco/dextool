#!/usr/bin/env bash
set -euo pipefail

REPO_DIR="/home/ubuntu/dextool"
DATA_DIR="${REPO_DIR}/data"
VENV_PY="${REPO_DIR}/.venv/bin/python"
KEEP_BOOK_DAYS=4

# 统计昨日（UTC）日期
YESTERDAY_UTC=$(date -u -d "yesterday" +%Y-%m-%d)
REPORT_DIR="${DATA_DIR}/reports/${YESTERDAY_UTC}"
mkdir -p "${REPORT_DIR}"

echo "[$(date -u +%FT%TZ)] 开始处理 ${YESTERDAY_UTC} 数据..."

# 1) DuckDB 1 分钟降采样（点差、深度、统一量纲资金费率）
"${VENV_PY}" "${REPO_DIR}/downsample_1m.py" \
  --data-dir "${DATA_DIR}" \
  --date "${YESTERDAY_UTC}" \
  --out-dir "${DATA_DIR}/rollup_1m"

# 2) 单标的流式 Lead-Lag 分析（仅主力高流动标的）
"${VENV_PY}" "${REPO_DIR}/analyze_lead_lag.py" \
  --data-dir "${DATA_DIR}" \
  --date "${YESTERDAY_UTC}" \
  --out "${REPORT_DIR}/lead_lag_${YESTERDAY_UTC}.csv"

# 3) 清理超期原始 book 碎片，保留 stats 与 rollup_1m
if [ -d "${DATA_DIR}/book" ]; then
  find "${DATA_DIR}/book" -type f -name "book_*.parquet" -mtime +"${KEEP_BOOK_DAYS}" -delete
  find "${DATA_DIR}/book" -type d -empty -delete
fi

echo "[$(date -u +%FT%TZ)] ${YESTERDAY_UTC} 维护完成，当前磁盘占用："
df -h "${DATA_DIR}"