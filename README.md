# Scrapy Bags — 百联电商数据采集系统

基于 Scrapy 的百联集团电商平台（`search.bl.com`）商品数据采集系统，数据通过 Kafka 实时推入大数据集群，经 HDFS 归档后在 Hive 中做 OLAP 分析。

## 架构

```
www.bl.com (Cookie)
    │
    ▼
POST /js/mainGoodList.html  ← AJAX API, pageSize=50
    │
    ▼
Scrapy Spider (统一 XPath 解析)
    │
    ├──→ KafkaPipeline ──→ Kafka (bags_raw)
    └──→ JsonBackupPipeline ──→ bags_output_{date}.jsonl
                                    │
                                    ▼
                            push_to_cluster.py
                                    │
                    ┌───────────────┼───────────────┐
                    ▼               ▼               ▼
                  Kafka          HDFS (dt=)       Hive
               (实时流消费)    (分区归档)    (MSCK REPAIR)
```

## 使用方式

### 1. 环境安装

```bash
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt

# 复制配置文件，填入你的集群地址
cp config.example.py config.py
```

### 2. 运行采集

修改 `seed_keywords.json` 中的关键词和 `max_page`，然后：

```bash
source venv/bin/activate
scrapy crawl bags                    # 采集 → 生成 bags_output_{date}.jsonl
```

### 3. 推送到集群

爬虫跑完后，执行推送脚本（Kafka → HDFS 归档 → Hive 刷新分区一步完成）：

```bash
source venv/bin/activate
python3 push_to_cluster.py           # 也会清空 Kafka 旧数据重建 topic
```

以上可合并为一键脚本：

```bash
./bags_cron.sh                       # = 上面 2+3 的自动化版本
```

### 4. 定时执行（crontab）

把脚本装到系统路径，加入 crontab 每天凌晨自动跑：

```bash
sudo cp bags_cron.sh /usr/local/bin/
crontab -e
# 加入：
0 3 * * * /usr/local/bin/bags_cron.sh >> /tmp/bags_cron.log 2>&1
```

## 数据字段

| 字段 | 说明 |
|:---|:---|
| product_id | 商品唯一标识 (data-sku) |
| name | 商品名称 |
| price | 当前售价（float） |
| url | 商品详情页链接 |
| category_id | 平台分类 ID |
| shop_type | 自营 / 第三方 |
| crawl_time | 采集时间戳 (ISO 8601) |
| source | 固定 `bl.com` |

## Hive 分析

外表建好后（详见 `TODO_NEXT.md`），直接 SQL 分析：

```sql
USE bags_db;

-- 自营 vs 第三方价格对比
SELECT shop_type, COUNT(*) AS item_cnt, ROUND(AVG(price), 2) AS avg_price
FROM bags_products_daily
WHERE dt = '${hiveconf:dt}'           -- 指定日期（或用 CURRENT_DATE()）
GROUP BY shop_type;

-- 跨日期价格变化监控（不定时采集，对比上一次采集结果）
WITH dedup AS (
    -- 每个采集日同一商品只保留最新一条（不同关键词可能搜到同一商品）
    SELECT product_id, name, price, dt,
           ROW_NUMBER() OVER (PARTITION BY product_id, dt ORDER BY crawl_time DESC) AS rn
    FROM bags_products_daily
),
lagged AS (
    -- LAG 按 dt 排序找到上一次采集的价格，不关心中间隔了几天
    SELECT product_id, name, dt,
           price                                      AS new_price,
           LAG(price) OVER (PARTITION BY product_id ORDER BY dt) AS old_price,
           LAG(dt)    OVER (PARTITION BY product_id ORDER BY dt) AS prev_dt
    FROM dedup
    WHERE rn = 1
)
SELECT product_id, name, old_price, new_price,
       ROUND(new_price - old_price, 2) AS diff,
       prev_dt AS old_date, dt          AS new_date
FROM lagged
WHERE old_price IS NOT NULL
  AND ABS(new_price - old_price) > 0.01
ORDER BY ABS(new_price - old_price) DESC;
```

## 项目文件

```
├── bags/                      # Scrapy 模块
│   ├── spiders/bagspider.py   # 主爬虫（AJAX POST）
│   ├── items.py               # 8 字段 Item
│   ├── pipelines.py           # KafkaPipeline + JsonBackupPipeline
│   ├── settings.py            # 从 config.py 读取配置
│   └── middlewares.py         # CloudWafMiddleware（破 418）
├── seed_keywords.json         # 关键词种子
├── config.example.py          # 配置模板（可提交 Git）
├── config.py                  # 实际配置（含集群地址，已 gitignore）
├── push_to_cluster.py         # Kafka + HDFS + Hive 一键推送
├── bags_cron.sh               # 每日全链路自动化
├── requirements.txt           # Python 依赖
├── TODO_NEXT.md               # 后续优化计划
└── .gitignore                 # 隐私/安全文件排除
```

## 关键技术

- **CloudWAF 绕过**: Cookie 预热 + Referer 注入，破华为云 WAF 418 拦截
- **AJAX 全量采集**: 直接调用 `mainGoodList.html` 接口，每页稳定 50 条（比静态页多 30%~400%）
- **confluent-kafka**: librdkafka 原生客户端，兼容 Kafka 3.6+
- **惰性连接 + 优雅降级**: Kafka 不可用时自动降级为本地 JSONL，不丢数据
- **Hive 分区归档**: 按 `dt=YYYY-MM-DD` 分区存储，`MSCK REPAIR TABLE` 自动识别

## 配置

复制 `config.example.py` → `config.py`，修改集群地址：

```python
KAFKA_BOOTSTRAP_SERVERS = "broker1:9092,broker2:9092,broker3:9092"
KAFKA_TOPIC = "bags_raw"
HDFS_NAMENODE = "hdfs://namenode:9820"
```

支持环境变量覆盖（`LOG_LEVEL`、`CONCURRENT_REQUESTS`、`DOWNLOAD_DELAY`）。

## License

MIT
