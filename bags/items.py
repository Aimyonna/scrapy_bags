import scrapy

class BagsItem(scrapy.Item):
    product_id = scrapy.Field()    # data-sku → 商品唯一标识
    name = scrapy.Field()          # goodsName → 商品名称
    price = scrapy.Field()         # goodsPrice → 当前售价
    url = scrapy.Field()           # goodsUrl → 详情页链接
    category_id = scrapy.Field()   # categoryid → 平台分类
    shop_type = scrapy.Field()     # 自营 / 第三方
    crawl_time = scrapy.Field()    # 采集时间戳
    source = scrapy.Field()        # 固定 bl.com
