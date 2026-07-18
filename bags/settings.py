BOT_NAME = "bags"

SPIDER_MODULES = ["bags.spiders"]
NEWSPIDER_MODULE = "bags.spiders"

# ============================================================
# 反爬 & 限速策略
# ============================================================
ROBOTSTXT_OBEY = False            # 百联 CloudWAF 拦截 robots.txt，关了

CONCURRENT_REQUESTS = 4            # 全局并发上限
CONCURRENT_REQUESTS_PER_DOMAIN = 2 # 同域名并发上限
DOWNLOAD_DELAY = 0.5               # 请求间隔（秒）
RANDOMIZE_DOWNLOAD_DELAY = True    # 随机化间隔 (0.25~0.75s)

# 自动限速（备用，与 DOWNLOAD_DELAY 二选一）
AUTOTHROTTLE_ENABLED = True
AUTOTHROTTLE_START_DELAY = 0.5
AUTOTHROTTLE_MAX_DELAY = 3.0
AUTOTHROTTLE_TARGET_CONCURRENCY = 2.0

# ============================================================
# 请求头
# ============================================================
DEFAULT_REQUEST_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/122.0.0.0 Safari/537.36"
    ),
    "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
    "Accept-Language": "zh-CN,zh;q=0.9",
}

# ============================================================
# Pipeline
# ============================================================
ITEM_PIPELINES = {
    "bags.pipelines.KafkaPipeline": 300,
    "bags.pipelines.JsonBackupPipeline": 301,
}

# ============================================================
# 中间件
# ============================================================
DOWNLOADER_MIDDLEWARES = {
    "bags.middlewares.CloudWafMiddleware": 543,
}

# ============================================================
# 其他
# ============================================================
FEED_EXPORT_ENCODING = "utf-8"
COOKIES_ENABLED = True
RETRY_TIMES = 3
RETRY_HTTP_CODES = [500, 502, 503, 504, 408, 418]
DOWNLOAD_TIMEOUT = 30
LOG_LEVEL = "INFO"
