#!/bin/bash
# ============================================================
# bags_cron.sh — 百联电商数据每日全自动采集
#
# 链路：爬虫 → Kafka → HDFS（按日期分区）→ Hive 刷新
# 用法：/usr/local/bin/bags_cron.sh
# Crontab: 0 3 * * * /usr/local/bin/bags_cron.sh >> /tmp/bags_cron.log 2>&1
# ============================================================

set -eo pipefail

set +u; source /etc/profile; set -u

PROJECT_DIR="/opt/workspace/scrapy_bags"
VENV_PYTHON="$PROJECT_DIR/venv/bin/python"
VENV_SCRAPY="$PROJECT_DIR/venv/bin/scrapy"

echo "========================================"
echo "🚀 bags_cron.sh — 开始每日采集"
echo "   时间: $(date '+%Y-%m-%d %H:%M:%S')"
echo "========================================"

cd "$PROJECT_DIR"

TODAY=$(date +%F)
OUTPUT_FILE="bags_output_${TODAY}.jsonl"

# ---- 1. 清理旧输出 ----
echo ">>> 1/3 清理今日旧输出文件..."
rm -f "$OUTPUT_FILE"

# ---- 2. 运行爬虫 ----
echo ">>> 2/3 运行 Scrapy 爬虫..."
if ! "$VENV_SCRAPY" crawl bags; then
    echo "❌ 爬虫运行失败，退出"
    exit 1
fi

# 检查是否有数据产出
if [ ! -f "$OUTPUT_FILE" ]; then
    echo "❌ $OUTPUT_FILE 未生成，退出"
    exit 1
fi

LINE_COUNT=$(wc -l < "$OUTPUT_FILE")
if [ "$LINE_COUNT" -eq 0 ]; then
    echo "❌ 采集到 0 条数据，退出"
    exit 1
fi
echo "   ✅ 采集到 ${LINE_COUNT} 条数据"

# ---- 3. 推送到集群（Kafka + HDFS + Hive 刷新）----
echo ">>> 3/3 推送到集群..."
if ! "$VENV_PYTHON" push_to_cluster.py; then
    echo "❌ 集群推送失败"
    exit 1
fi

echo ""
echo "========================================"
echo "✅ 每日采集完成 ($(date '+%Y-%m-%d %H:%M:%S'))"
echo "   数据量: ${LINE_COUNT} 条"
echo "========================================"
