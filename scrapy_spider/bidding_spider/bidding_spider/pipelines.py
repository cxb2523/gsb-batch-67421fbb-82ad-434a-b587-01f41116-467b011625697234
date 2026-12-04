import datetime
import pymysql
from itemadapter import ItemAdapter
import logging
import hashlib
from typing import Dict, Any
from pybloom_live import ScalableBloomFilter

logger = logging.getLogger(__name__)

# 尝试导入监控模块
try:
    from bidding_spider.monitor_db import get_monitor
except ImportError:
    get_monitor = None


# 默认目标表（山东各地市爬虫共用）
DEFAULT_TABLE = 'bidding_info'

# 允许写入的目标表白名单，避免表名拼接产生 SQL 注入
ALLOWED_TABLES = frozenset({
    'bidding_info',
    'jiangsu_bidding_info',
    'zhejiang_bidding_info',
})

# 各目标表结构一致，使用模板按表名创建，避免江苏/浙江表缺失时插入失败
TABLE_DDL_TEMPLATE = """
CREATE TABLE IF NOT EXISTS {table_name} (
    id INT UNSIGNED NOT NULL AUTO_INCREMENT,
    project_name VARCHAR(500) NOT NULL,
    publish_date DATE NOT NULL,
    detail_url VARCHAR(1000) DEFAULT NULL,
    project_source VARCHAR(100) NOT NULL,
    project_category VARCHAR(50) DEFAULT NULL,
    crawl_time DATETIME NOT NULL,
    created_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_time TIMESTAMP DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    PRIMARY KEY (id),
    UNIQUE KEY idx_unique_project (project_name(200), publish_date, project_source(50)),
    INDEX idx_publish_date (publish_date),
    INDEX idx_project_source (project_source),
    INDEX idx_project_category (project_category),
    INDEX idx_publish_date_url (publish_date, detail_url(100))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
"""


class MariaDBPipeline:
    def __init__(self, db_config: Dict[str, Any]):
        """
        初始化数据库管道

        Args:
            db_config: 数据库配置字典
        """
        self.db_config = db_config
        self.seen_keys = ScalableBloomFilter(initial_capacity=10000, error_rate=0.001)  # 使用布隆过滤器
        self.conn = None
        self.cursor = None
        self.monitor = None  # 监控实例
        self.monitor_run_id = None  # 当前运行记录ID

        # 不同爬虫的加载策略配置 - 更新版本
        self.spider_loading_strategies = {
            'sd_post': {
                'condition': """
                AND DATE(publish_date) = CURDATE()
                AND detail_url LIKE 'http://www.ccgp-shandong.gov.cn%'
                """,
                'description': "加载今日数据且域名符合'http://www.ccgp-shandong.gov.cn'"
            },
            'jining_get': {
                'condition': """
                AND detail_url LIKE 'https://www.jnsggzy.cn/JiNing/Posts/Detail?id=%'
                AND publish_date >= DATE_SUB(CURDATE(), INTERVAL 3 DAY)
                """,
                'description': "加载特定域名最近3天数据"
            },
            'taian_post': {
                'condition': """
                AND DATE(publish_date) = CURDATE()
                AND detail_url LIKE 'http://www.taggzyjy.com.cn%'
                """,
                'description': "加载今日数据且域名符合'http://www.taggzyjy.com.cn'"
            },
            'jinan_post': {
                'condition': """
                AND DATE(publish_date) = CURDATE()
                AND detail_url LIKE 'https://jnggzy.jinan.gov.cn%'
                """,
                'description': "加载今日数据且域名符合'https://jnggzy.jinan.gov.cn'"
            },
            'zibo_post': {
                'condition': """
                AND DATE(publish_date) = CURDATE()
                AND (detail_url LIKE 'http://ggzyjy.zibo.gov.cn%' OR detail_url LIKE 'https://ggzyjy.zibo.gov.cn%')
                """,
                'description': "加载今日数据且域名符合'ggzyjy.zibo.gov.cn'"
            },
            'jiangsu_post': {
                'condition': """
                AND DATE(publish_date) = CURDATE()
                AND detail_url LIKE 'http://jsggzy.jszwfw.gov.cn%'
                """,
                'description': "加载今日数据且域名符合'http://jsggzy.jszwfw.gov.cn'"
            },
            'zhejiang_post': {
                'condition': """
                AND DATE(publish_date) = CURDATE()
                AND detail_url LIKE 'https://ggzy.zj.gov.cn%'
                """,
                'description': "加载今日数据且域名符合'https://ggzy.zj.gov.cn'"
            }
        }

        # 爬虫与数据表的映射关系：去重键加载、数据库去重、插入都必须使用同一张目标表
        self.spider_table_mapping = {
            'jiangsu_post': 'jiangsu_bidding_info',
            'zhejiang_post': 'zhejiang_bidding_info',
            'sd_post': 'bidding_info',
            'jining_get': 'bidding_info',
            'taian_post': 'bidding_info',
            'jinan_post': 'bidding_info',
            'zibo_post': 'bidding_info'
        }

        # 各爬虫详情链接域名片段，用于内存键加载时的二次校验（保持原有按域名收窄的行为）
        self.spider_domain_mapping = {
            'sd_post': 'http://www.ccgp-shandong.gov.cn',
            'jining_get': 'https://www.jnsggzy.cn',
            'taian_post': 'http://www.taggzyjy.com.cn',
            'jinan_post': 'jnggzy.jinan.gov.cn',
            'zibo_post': 'ggzyjy.zibo.gov.cn',
            'jiangsu_post': 'jsggzy.jszwfw.gov.cn',
            'zhejiang_post': 'ggzy.zj.gov.cn',
        }

    def get_target_table(self, spider=None) -> str:
        """
        获取爬虫对应的目标数据表。

        江苏、浙江爬虫写入各自的独立表，山东各地市爬虫统一写入 bidding_info。
        未知爬虫使用默认表，保证向后兼容。
        """
        if spider is not None and getattr(spider, 'name', None):
            table_name = self.spider_table_mapping.get(spider.name, DEFAULT_TABLE)
            if table_name in ALLOWED_TABLES:
                return table_name
            logger.warning(f"[Pipeline] 未知目标表 {table_name}，回退到 {DEFAULT_TABLE}")
        return DEFAULT_TABLE

    @classmethod
    def from_crawler(cls, crawler):
        """
        从crawler获取数据库配置

        Args:
            crawler: Scrapy爬虫实例

        Returns:
            MariaDBPipeline实例
        """
        db_config = {
            'host': crawler.settings.get('DB_HOST', 'localhost'),
            'user': crawler.settings.get('DB_USER', 'bidding_user'),
            'password': crawler.settings.get('DB_PASSWORD', ''),
            'database': crawler.settings.get('DB_NAME', 'bidding_db'),
            'charset': 'utf8mb4',
            'port': crawler.settings.get('DB_PORT', 3306),
            'autocommit': crawler.settings.get('DB_AUTOCOMMIT', False),
        }

        # 验证密码是否已设置
        if not db_config['password']:
            raise ValueError("DB_PASSWORD must be set in settings or environment variables")
        return cls(db_config)

    def generate_item_key(self, project_name: str, publish_date, project_source: str) -> str:
        """
        生成项目的唯一组合键

        Args:
            project_name: 项目名称
            publish_date: 发布日期（字符串或datetime.date对象）
            project_source: 项目来源

        Returns:
            组合键字符串
        """
        # 对关键信息进行清洗和标准化
        clean_name = project_name.strip() if project_name else ""

        # 处理publish_date，可能是字符串或datetime.date对象
        if isinstance(publish_date, datetime.date):
            clean_date = publish_date.strftime('%Y-%m-%d')
        elif isinstance(publish_date, str):
            clean_date = publish_date.strip()
        else:
            clean_date = str(publish_date).strip() if publish_date else ""

        clean_source = project_source.strip() if project_source else ""

        # 使用MD5哈希生成固定长度的键（可选，可以减少内存占用）
        # 如果项目数量不多，可以直接使用字符串组合
        key_string = f"{clean_name}||{clean_date}||{clean_source}"

        # 方法1：直接返回字符串组合键（更易调试）
        # return key_string

        # 方法2：返回MD5哈希值（节省内存）
        return hashlib.md5(key_string.encode('utf-8')).hexdigest()

    def open_spider(self, spider):
        """
        爬虫开始时执行的初始化操作

        Args:
            spider: Scrapy爬虫实例
        """
        try:
            # 建立数据库连接
            self.conn = pymysql.connect(**self.db_config)
            self.cursor = self.conn.cursor()

            # 检查数据库表是否存在，如果不存在则创建（江苏/浙江创建各自的独立表）
            self.create_table_if_not_exists(spider)

            # 加载已存在的项目组合键到内存，传入spider参数
            self.load_existing_keys(spider)

            # 获取监控实例
            if get_monitor and hasattr(spider, 'monitor') and spider.monitor:
                self.monitor = spider.monitor
                # 注意：此时 spider.monitor_run_id 可能还是 None（因为 start_requests 还未执行）
                # 将在 process_item 中动态获取 run_id
                self.monitor_run_id = None
                logger.info(f"[Pipeline] 监控模块已连接，将在 process_item 中获取运行 ID")

            logger.info(f"数据库连接已建立: {self.db_config['database']}")
            logger.info(f"内存中加载了 {len(self.seen_keys)} 个已存在的项目键")

        except Exception as e:
            logger.error(f"数据库初始化失败: {e}")
            if self.cursor:
                try:
                    self.cursor.close()
                except Exception:
                    pass
            if self.conn:
                try:
                    self.conn.close()
                except Exception:
                    pass
            raise

    def create_table_if_not_exists(self, spider=None):
        """
        创建数据库表（如果不存在）

        Args:
            spider: Scrapy 爬虫实例，用于确定需要创建的目标表
        """
        table_name = self.get_target_table(spider)
        create_table_sql = TABLE_DDL_TEMPLATE.format(table_name=table_name)

        try:
            self.cursor.execute(create_table_sql)
            self.conn.commit()
            logger.info(f"数据库表 {table_name} 已确认存在")
        except Exception as e:
            logger.error(f"创建表 {table_name} 失败: {e}")
            self.conn.rollback()
            raise

    def load_existing_keys(self, spider=None):
        """
        从数据库加载已存在的项目组合键到内存。
        加载的目标表跟随爬虫（江苏/浙江读取各自的独立表，山东各地市读取 bidding_info），
        同时保留原有的按域名、按日期收窄的加载策略，避免全表加载拖慢启动。

        Args:
            spider: Scrapy爬虫实例，用于判断爬虫类型和目标表
        """
        try:
            spider_name = getattr(spider, 'name', None) if spider else None
            table_name = self.get_target_table(spider)

            # 构建基础查询SQL（表名来自白名单映射，不直接拼接外部输入）
            query_sql = f"""
            SELECT
                project_name,
                publish_date,
                project_source,
                detail_url
            FROM {table_name}
            WHERE project_name IS NOT NULL
            AND publish_date IS NOT NULL
            AND project_source IS NOT NULL
            """

            # 根据爬虫名称添加不同的过滤条件
            if spider_name:
                if spider_name in self.spider_loading_strategies:
                    strategy = self.spider_loading_strategies[spider_name]
                    query_sql += f" {strategy['condition']}"
                    logger.info(
                        f"加载策略: {spider_name}爬虫 - {strategy['description']} (表: {table_name})")
                else:
                    # 默认加载策略（例如最近7天数据，避免加载过多）
                    query_sql += " AND publish_date >= DATE_SUB(CURDATE(), INTERVAL 7 DAY)"
                    logger.info(
                        f"加载策略: {spider_name}爬虫 - 使用默认策略（最近7天数据） (表: {table_name})")
            else:
                logger.info(f"加载策略: 未指定爬虫 - 加载全部数据 (表: {table_name})")

            # 添加排序，确保查询结果一致
            query_sql += " ORDER BY publish_date DESC, project_name"

            self.cursor.execute(query_sql)
            existing_items = self.cursor.fetchall()

            # 生成组合键并添加到集合
            domain_fragment = self.spider_domain_mapping.get(spider_name) if spider_name else None
            loaded_count = 0
            for project_name, publish_date, project_source, detail_url in existing_items:
                # 对特定爬虫做域名二次校验，过滤掉 SQL 条件之外的历史噪声数据
                if domain_fragment and detail_url and domain_fragment not in detail_url:
                    continue  # 跳过非指定域名的记录

                item_key = self.generate_item_key(project_name, publish_date, project_source)
                self.seen_keys.add(item_key)
                loaded_count += 1

            logger.info(f"成功从 {table_name} 加载 {loaded_count} 个已存在的项目键到内存")

            # 记录详细统计信息
            if loaded_count > 0 and spider_name:
                logger.debug(f"{spider_name}爬虫内存键集合大小: {len(self.seen_keys)}")

        except Exception as e:
            logger.warning(f"加载现有项目键失败: {e}")
            import traceback
            logger.debug(traceback.format_exc())
            self.seen_keys = ScalableBloomFilter(initial_capacity=10000, error_rate=0.001)

    def close_spider(self, spider):
        """
        爬虫结束时执行的清理操作

        Args:
            spider: Scrapy爬虫实例
        """
        if self.cursor:
            self.cursor.close()
        if self.conn:
            self.conn.close()

        # 清空内存集合
        self.seen_keys = ScalableBloomFilter(initial_capacity=10000, error_rate=0.001)

        logger.info("数据库连接已关闭，内存已清理")

    def process_item(self, item, spider):
        """
        处理每个抓取到的项目

        Args:
            item: Scrapy Item对象
            spider: Scrapy爬虫实例

        Returns:
            处理后的Item对象
        """
        try:
            adapter = ItemAdapter(item)

            # 提取关键字段
            project_name = adapter.get('project_name', '')
            publish_date = adapter.get('publish_date', '')
            project_source = adapter.get('project_source', '')
            detail_url = adapter.get('detail_url', '')

            # 处理发布日期格式
            if publish_date and isinstance(publish_date, str):
                # 尝试转换带时间的日期格式为纯日期格式
                try:
                    dt = datetime.datetime.strptime(publish_date, '%Y-%m-%d %H:%M:%S')
                    publish_date = dt.strftime('%Y-%m-%d')
                    adapter['publish_date'] = publish_date
                except ValueError:
                    pass

            # 验证必要字段
            if not self.validate_required_fields(project_name, publish_date, project_source):
                logger.warning(f"必要字段缺失，跳过: {project_name[:50] if project_name else '无名项目'}...")
                return item

            # 根据爬虫类型进行域名验证（所有爬虫统一从映射中取域名，避免遗漏）
            spider_name = getattr(spider, 'name', None) if spider else None
            domain_fragment = self.spider_domain_mapping.get(spider_name) if spider_name else None
            if domain_fragment and detail_url and domain_fragment not in detail_url:
                logger.info(f"{spider_name}爬虫跳过非指定域名: {detail_url}")
                return item

            # 生成组合键
            item_key = self.generate_item_key(project_name, publish_date, project_source)

            # 步骤1：内存去重检查
            if item_key in self.seen_keys:
                logger.debug(f"项目已存在（内存去重）: {project_name[:50]}...")
                return item

            # 步骤2：数据库去重检查（双重验证）
            if self.check_database_duplicate(project_name, publish_date, project_source, spider):
                logger.info(f"项目已存在（数据库去重）: {project_name[:50]}...")
                self.seen_keys.add(item_key)
                return item

            # 步骤3：插入新数据
            inserted = self.insert_new_item(
                adapter, project_name, publish_date, project_source, detail_url, spider)

            # 步骤4：仅当本次确实插入了新行，才更新监控入库计数
            if inserted:
                # 动态获取 monitor_run_id（因为它可能在 open_spider 之后才被设置）
                if self.monitor:
                    try:
                        # 优先使用 spider 的 monitor_run_id（如果已设置）
                        run_id = getattr(spider, 'monitor_run_id', None) or self.monitor.get_current_run_id()
                        if run_id:
                            self.monitor.increment_items_stored(run_id, 1)
                    except Exception as e:
                        logger.warning(f"[Monitor] 更新入库数量失败：{e}")

                # 添加到内存集合
                self.seen_keys.add(item_key)
                logger.info(f"✅ 成功插入数据: {project_name[:50]}...")
            else:
                # 唯一键冲突说明该行已存在，记入内存键避免后续重复查询，但不计数
                self.seen_keys.add(item_key)
                logger.debug(f"项目未实际插入，跳过计数: {project_name[:50]}...")

        except pymysql.IntegrityError as e:
            # 数据库唯一约束冲突（虽然我们已经检查过，但并发情况下仍可能发生）
            logger.warning(
                f"数据库唯一约束冲突，项目已存在: {project_name[:50] if 'project_name' in locals() else '未知项目'}")
            self.conn.rollback()
            if 'item_key' in locals():
                self.seen_keys.add(item_key)

        except pymysql.Error as e:
            logger.error(f"数据库操作失败: {e}")
            self.conn.rollback()
            # 可以选择将错误项目记录到文件，以便后续重试
            self.log_failed_item(item, str(e))

        except Exception as e:
            logger.error(f"处理项目时发生未知错误: {e}")
            import traceback
            logger.error(traceback.format_exc())
            self.conn.rollback()

        return item

    def validate_required_fields(self, project_name: str, publish_date: str, project_source: str) -> bool:
        """
        验证必要字段是否完整

        Args:
            project_name: 项目名称
            publish_date: 发布日期
            project_source: 项目来源

        Returns:
            验证结果（True/False）
        """
        if not project_name or not project_name.strip():
            logger.warning("项目名称不能为空")
            return False

        if not publish_date or not str(publish_date).strip():
            logger.warning(f"发布日期不能为空: {project_name[:50]}...")
            return False

        if not project_source or not project_source.strip():
            logger.warning(f"项目来源不能为空: {project_name[:50]}...")
            return False

        # 验证日期格式
        try:
            # 如果是datetime.date对象，转换为字符串
            if isinstance(publish_date, datetime.date):
                publish_date_str = publish_date.strftime('%Y-%m-%d')
            else:
                publish_date_str = str(publish_date).strip()

            # 尝试解析多种日期格式
            try:
                # 尝试解析 YYYY-MM-DD 格式
                datetime.datetime.strptime(publish_date_str, '%Y-%m-%d')
            except ValueError:
                # 尝试解析 YYYY-MM-DD HH:MM:SS 格式
                dt = datetime.datetime.strptime(publish_date_str, '%Y-%m-%d %H:%M:%S')
                # 转换为日期格式
                publish_date_str = dt.strftime('%Y-%m-%d')
        except ValueError:
            logger.warning(f"发布日期格式不正确: {publish_date}")
            return False

        return True

    def check_database_duplicate(self, project_name: str, publish_date, project_source: str, spider=None) -> bool:
        """
        检查数据库中是否已存在相同项目

        Args:
            project_name: 项目名称
            publish_date: 发布日期（字符串或 datetime.date 对象）
            project_source: 项目来源
            spider: Scrapy 爬虫实例，用于选择目标表

        Returns:
            是否存在重复（True/False）
        """
        try:
            # 根据爬虫类型选择目标表（与加载键、插入使用同一张表）
            table_name = self.get_target_table(spider)

            check_sql = f"""
            SELECT COUNT(*) FROM {table_name}
            WHERE project_name = %s
            AND publish_date = %s
            AND project_source = %s
            """

            # 处理 publish_date，如果是 datetime.date 对象则转换为字符串
            if isinstance(publish_date, datetime.date):
                publish_date_str = publish_date.strftime('%Y-%m-%d')
            else:
                publish_date_str = str(publish_date).strip()

            self.cursor.execute(check_sql, (
                project_name.strip(),
                publish_date_str,
                project_source.strip()
            ))

            result = self.cursor.fetchone()
            return result and result[0] > 0

        except Exception as e:
            logger.error(f"数据库去重检查失败：{e}")
            # 发生错误时，保守起见返回 True（视为重复），避免插入重复数据
            return True

    def insert_new_item(self, adapter, project_name: str, publish_date: str, project_source: str, detail_url: str, spider=None) -> bool:
        """
        插入新项目到数据库

        Args:
            adapter: ItemAdapter 对象
            project_name: 项目名称
            publish_date: 发布日期
            project_source: 项目来源
            detail_url: 详情链接
            spider: Scrapy 爬虫实例，用于选择目标表

        Returns:
            bool: 是否真正插入了新行（唯一键冲突等未插入情况返回 False）
        """
        # 根据爬虫类型选择目标表（与加载键、数据库去重使用同一张表）
        table_name = self.get_target_table(spider)

        sql = f"""
        INSERT INTO {table_name} (
            project_name,
            publish_date,
            detail_url,
            project_source,
            project_category,
            crawl_time
        ) VALUES (%s, %s, %s, %s, %s, %s)
        """

        values = (
            project_name[:500],  # 限制长度
            publish_date,
            detail_url[:1000] if detail_url else None,  # 限制长度
            project_source[:100],  # 限制长度
            adapter.get('project_category', '')[:50] if adapter.get('project_category') else None,
            datetime.datetime.now()
        )

        try:
            self.cursor.execute(sql, values)
            self.conn.commit()
            return True
        except pymysql.IntegrityError as e:
            # 并发情况下仍可能命中唯一约束：视为未插入，不计入监控入库数量
            logger.warning(
                f"数据库唯一约束冲突，项目已存在（未入库）: {project_name[:50]} ({e.args[0] if e.args else e})")
            self.conn.rollback()
            return False

    def log_failed_item(self, item, error_msg: str):
        """
        记录处理失败的项目到日志文件

        Args:
            item: 失败的Item对象
            error_msg: 错误信息
        """
        try:
            adapter = ItemAdapter(item)
            failed_item_info = {
                'project_name': adapter.get('project_name', ''),
                'publish_date': adapter.get('publish_date', ''),
                'project_source': adapter.get('project_source', ''),
                'detail_url': adapter.get('detail_url', ''),
                'error': error_msg,
                'timestamp': datetime.datetime.now().isoformat()
            }

            # 记录到错误日志
            logger.error(f"失败项目详情: {failed_item_info}")

        except Exception as e:
            logger.error(f"记录失败项目时出错: {e}")