#!/usr/bin/env bash
# 小时汇总与清理由录制器负责，本脚本仅生成可选的昨日分析报告。
set -euo pipefail
ROOT="$(cd "$(dirname "$0")" && pwd)"
DATA_DIR="${DATA_DIR:-$ROOT/data}"
PYTHON="${PYTHON:-$ROOT/.venv/bin/python}"
DAY=$(date -u -d yesterday +%F)
OUT="$DATA_DIR/reports/$DAY"
mkdir -p "$OUT"
"$PYTHON" "$ROOT/analyze_lead_lag.py" --data-dir "$DATA_DIR" --date "$DAY" \
  --out "$OUT/lead_lag_$DAY.csv"
df -h "$DATA_DIR"
