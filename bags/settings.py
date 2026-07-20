import os
import sys

# 允许从项目根目录导入 config.py
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config import CONCURRENT_REQUESTS, DOWNLOAD_DELAY, LOG_LEVEL  # noqa: E402

BOT_NAME = "bags"

SPIDER_MODULES = ["bags.spiders"]
NEWSPIDER_MODULE = "bags.spiders"

ROBOTSTXT_OBEY = False

CONCURRENT_REQUESTS_PER_DOMAIN = 2 # 同域名并发上限
RANDOMIZE_DOWNLOAD_DELAY = True    # 随机化间隔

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
# LOG_LEVEL 从 config.py 读取（支持环境变量 LOG_LEVEL 覆盖）
