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
SELECT shop_type, COUNT(*), ROUND(AVG(price), 2)
FROM bags_products_daily
GROUP BY shop_type;

-- 跨日期价格变化监控
SELECT a.product_id, a.name, a.price AS old_price,
       b.price AS new_price, b.price - a.price AS diff
FROM bags_products_daily a
JOIN bags_products_daily b
  ON a.product_id = b.product_id AND a.dt < b.dt
WHERE ABS(b.price - a.price) > 0;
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
