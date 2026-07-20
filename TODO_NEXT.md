# Scrapy Bags — 后续优化计划

> 当前状态：✅ 采集→Kafka→HDFS→Hive 已打通 | ⏳ Hive 外表待建 | ✅ 日期分区/Pipeline/定时脚本已完成

---

## ✅ 已完成的优化（2026-07-19）

| 优化项 | 改动文件 | 说明 |
|:---|:---|:---|
| 动态日期归档 | `push_to_cluster.py` | HDFS 路径改为 `/data/bags/dt={TODAY}/` |
| Hive 自动刷新分区 | `push_to_cluster.py` | 步骤 5/5: `MSCK REPAIR TABLE bags_products_daily` |
| 按日期命名输出 | `bags/pipelines.py` | `bags_output.jsonl` → `bags_output_{date}.jsonl` |
| 配置统一来源 | `bags/settings.py` | `CONCURRENT_REQUESTS/DOWNLOAD_DELAY/LOG_LEVEL` 从 `config.py` 导入 |
| 一键自动化脚本 | `bags_cron.sh` | 爬虫→Kafka→HDFS→Hive 全链路 |

---

## 一、Hive 建外表（立即可做）

直接挂 HDFS JSONL，不导数据，不占额外空间：

```sql
-- 1. 进入 Hive
hive

-- 2. 建库
CREATE DATABASE IF NOT EXISTS bags_db;
USE bags_db;

-- 3. 建外表
CREATE EXTERNAL TABLE bags_products (
    product_id   STRING,
    name         STRING,
    price        DOUBLE,
    url          STRING,
    category_id  STRING,
    shop_type    STRING,
    crawl_time   STRING,
    source       STRING
)
ROW FORMAT SERDE 'org.apache.hive.hcatalog.data.JsonSerDe'
STORED AS TEXTFILE
LOCATION '/data/bags/2026-07-17/';

-- 4. 验证
SELECT COUNT(*) FROM bags_products;
SELECT shop_type, AVG(price), COUNT(*) FROM bags_products GROUP BY shop_type;
```

---

## 二、JSONL → Parquet 转换（查询优化）

Parquet 列式存储，查询快 10x，空间小 5x：

```sql
-- 创建 Parquet 表
CREATE TABLE bags_products_parquet (
    product_id   STRING,
    name         STRING,
    price        DOUBLE,
    url          STRING,
    category_id  STRING,
    shop_type    STRING,
    crawl_time   STRING,
    source       STRING
)
STORED AS PARQUET;

-- 一次性灌入
INSERT INTO bags_products_parquet SELECT * FROM bags_products;

-- 之后分析都查这张表
SELECT category_id, AVG(price), COUNT(*)
FROM bags_products_parquet
GROUP BY category_id
ORDER BY AVG(price) DESC;
```

---

## 三、按日期分区（增量不乱）

改目录结构为按日期分层：

```
/data/bags/
├── dt=2026-07-17/
│   └── bags_output.jsonl
├── dt=2026-07-18/
│   └── bags_output.jsonl
└── dt=2026-07-19/
    └── bags_output.jsonl
```

**建分区表**：

```sql
CREATE EXTERNAL TABLE bags_products_daily (
    product_id   STRING,
    name         STRING,
    price        DOUBLE,
    url          STRING,
    category_id  STRING,
    shop_type    STRING,
    crawl_time   STRING,
    source       STRING
)
PARTITIONED BY (dt STRING)
ROW FORMAT SERDE 'org.apache.hive.hcatalog.data.JsonSerDe'
LOCATION '/data/bags/';
```

**每次爬完后新增分区**：

```bash
# 上传到日期目录
DT=$(date +%F)
hdfs dfs -mkdir -p /data/bags/dt=$DT
hdfs dfs -put -f bags_output.jsonl /data/bags/dt=$DT/
```

```sql
-- Hive 刷新识别新分区
MSCK REPAIR TABLE bags_products_daily;
-- 或手动添加
ALTER TABLE bags_products_daily ADD PARTITION (dt='2026-07-18');
```

---

## 四、定时增量采集 ✅ 已实现

`bags_cron.sh` 已创建，位于项目根目录。复制到 `/usr/local/bin/` 即可：

```bash
sudo cp /opt/workspace/scrapy_bags/bags_cron.sh /usr/local/bin/
```

```bash
#!/bin/bash
# /usr/local/bin/bags_cron.sh

source /etc/profile

cd /opt/workspace/scrapy_bags
source venv/bin/activate

# 爬虫
rm -f bags_output.jsonl
scrapy crawl bags

# Kafka（Scrapy 已自动推送，这里清旧 topic 重推干净版）
python3 push_to_cluster.py

# HDFS 按日期归档
DT=$(date +%F)
hdfs dfs -mkdir -p /data/bags/dt=$DT
hdfs dfs -put -f bags_output.jsonl /data/bags/dt=$DT/

# Hive 刷新分区
hive -e "USE bags_db; MSCK REPAIR TABLE bags_products_daily;"

echo "[$(date)] ✅ 每日采集完成，${DT} 数据已入库"
```

crontab（每天凌晨 3 点）：

```
0 3 * * * /usr/local/bin/bags_cron.sh >> /tmp/bags_cron.log 2>&1
```

---

## 五、价格变化监控（Parquet 分区表之上）

```sql
-- 查看同一商品在不同日期的价格
SELECT
    a.product_id,
    a.name,
    a.dt AS date_a,
    a.price AS price_a,
    b.dt AS date_b,
    b.price AS price_b,
    b.price - a.price AS diff
FROM bags_products_daily a
JOIN bags_products_daily b
    ON a.product_id = b.product_id AND a.dt < b.dt
WHERE ABS(b.price - a.price) > 0
ORDER BY ABS(b.price - a.price) DESC
LIMIT 50;
```

---

## 六、优先级建议

| 优先级 | 任务 | 耗时 | 效果 |
|:---:|:---|:---|:---|
| 1 | 建 Hive 外表 + 验证查询 | 5 分钟 | 立刻能 SQL 分析 |
| 2 | 改成日期分区 | 10 分钟 | 增量不乱，能看历史 |
| 3 | 定时 cron + 自动入库 | 20 分钟 | 不用手动跑，每天更新 |
| 4 | JSONL → Parquet | 一次性转换 | 查询加速，生产量级才需要 |
| 5 | 价格监控 HQL | 按需写 | 有业务价值 |
| 6 | Flink/HBase | 等到有实时需求 | 当前批量场景不需要 |
