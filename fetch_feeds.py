# -*- coding: utf-8 -*-
"""GitHub Actions 采集器 v3：九领域全球实时情报流水线。

v3（2026-12-27）：
  * 覆盖 cyber / military / ai / tech / finance / resources / weather / trade / supply
  * 每个源独立 try/except + 15s 超时；单源失败只记 warning，脚本始终成功退出
  * 条目补齐稳定 id、领域、信号等级、留存策略、地理坐标与金融资产映射
  * 三层存储：latest.json（48h）、timeline.json（永久）、archive/YYYY-MM.json（180 天）
  * 可选增量 AI enrichment：复用已翻译缓存，每轮最多 6 批翻译 150 条未译条目，其中 20 条做完整分析
  * latest.json 输出 sources_meta，列出全部配置源的状态、条数与主页
  * 每轮生成 data/opportunities.json：VC 信号、社区项目与 AI 创业机会卡片

运行位置：GitHub Actions（海外网络），每 10 分钟由 workflow 提交回仓库。
"""
from __future__ import print_function

import datetime as dt
import hashlib
import json
import os
import re
import sys
import time
import traceback
import urllib.error
import urllib.request
import xml.etree.ElementTree as ET
from collections import Counter
from concurrent.futures import ThreadPoolExecutor, as_completed
from email.utils import parsedate_to_datetime
from urllib.parse import urlparse

UA = ('Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 '
      '(KHTML, like Gecko) Chrome/144.0 Safari/537.36')

DOMAINS = ('cyber', 'military', 'ai', 'tech', 'finance', 'resources',
           'weather', 'trade', 'supply')

# (key, 显示名, 主地址, 基础分, 领域, 解析类型, 备用地址列表)
# 解析类型: rss | kev | gdacs
FEEDS = [
    # ---- cyber 网络安全（优先）----
    ('gh_cisa_kev', 'CISA KEV',
     'https://www.cisa.gov/sites/default/files/feeds/known_exploited_vulnerabilities.json',
     82, 'cyber', 'kev', ()),
    ('gh_cisa_adv', 'CISA Advisories',
     'https://www.cisa.gov/cybersecurity-advisories/all.xml',
     78, 'cyber', 'rss',
     ('https://www.cisa.gov/cybersecurity-advisories/ics-advisories.xml',)),
    ('gh_thn', 'The Hacker News',
     'https://feeds.feedburner.com/TheHackersNews',
     70, 'cyber', 'rss', ()),
    ('gh_bleeping', 'BleepingComputer',
     'https://www.bleepingcomputer.com/feed/',
     70, 'cyber', 'rss', ()),
    ('gh_krebs', 'Krebs on Security',
     'https://krebsonsecurity.com/feed/',
     72, 'cyber', 'rss', ()),
    # ---- military 军事与地缘 ----
    ('gh_defenseone', 'Defense One',
     'https://www.defenseone.com/rss/all/', 56, 'military', 'rss', ()),
    ('gh_twz', 'The War Zone',
     'https://www.twz.com/feed', 56, 'military', 'rss', ()),
    ('gh_breakingdef', 'Breaking Defense',
     'https://breakingdefense.com/feed/', 54, 'military', 'rss', ()),
    ('gh_bbc', 'BBC World',
     'https://feeds.bbci.co.uk/news/world/rss.xml', 50, 'military', 'rss', ()),
    ('gh_aljazeera', 'Al Jazeera',
     'https://www.aljazeera.com/xml/rss/all.xml', 50, 'military', 'rss', ()),
    ('gh_nyt', 'NYT World',
     'https://rss.nytimes.com/services/xml/rss/nyt/World.xml', 50, 'military', 'rss', ()),
    # ---- ai 人工智能 ----
    ('gh_techreview', 'MIT Tech Review',
     'https://www.technologyreview.com/feed/', 50, 'ai', 'rss', ()),
    ('gh_verge', 'The Verge',
     'https://www.theverge.com/rss/index.xml', 46, 'ai', 'rss', ()),
    ('gh_vb_ai', 'VentureBeat AI',
     'https://venturebeat.com/category/ai/feed/', 50, 'ai', 'rss',
     ('https://feeds.feedburner.com/venturebeat/SZYF',
      'https://venturebeat.com/feed/')),
    # ---- tech 科技与半导体 ----
    ('gh_techcrunch', 'TechCrunch',
     'https://techcrunch.com/feed/', 46, 'tech', 'rss', ()),
    ('gh_ars', 'Ars Technica',
     'https://feeds.arstechnica.com/arstechnica/index', 46, 'tech', 'rss', ()),
    ('gh_semiwiki', 'SemiWiki',
     'https://semiwiki.com/feed/', 50, 'tech', 'rss', ()),
    ('gh_semieng', 'Semiconductor Engineering',
     'https://semiengineering.com/feed/', 50, 'tech', 'rss', ()),
    ('gh_ieee', 'IEEE Spectrum',
     'https://spectrum.ieee.org/feeds/feed.rss', 46, 'tech', 'rss', ()),
    # ---- finance 金融市场 ----
    ('gh_ft', 'Financial Times',
     'https://www.ft.com/rss/home', 54, 'finance', 'rss', ()),
    ('gh_yahoo', 'Yahoo Finance',
     'https://finance.yahoo.com/news/rssindex', 46, 'finance', 'rss',
     ('https://finance.yahoo.com/rss/headline?s=%5EGSPC',
      'https://feeds.finance.yahoo.com/rss/2.0/headline?s=%5EGSPC&region=US&lang=en-US')),
    ('gh_investing', 'Investing.com',
     'https://www.investing.com/rss/news.rss', 46, 'finance', 'rss', ()),
    ('gh_coindesk', 'CoinDesk',
     'https://www.coindesk.com/arc/outboundfeeds/rss/', 46, 'finance', 'rss',
     ('https://feeds.feedburner.com/CoinDesk',)),
    ('gh_wsj', 'WSJ World',
     'https://feeds.a.dj.com/rss/RSSWorldNews.xml', 52, 'finance', 'rss',
     ('https://feeds.content.dowjones.io/public/rss/RSSWorldNews',)),
    # ---- resources 能源与关键矿产 ----
    ('gh_oilprice', 'OilPrice',
     'https://oilprice.com/rss/main', 54, 'resources', 'rss', ()),
    ('gh_mining', 'Mining.com',
     'https://www.mining.com/feed/', 52, 'resources', 'rss', ()),
    # ---- weather 极端天气与灾害 ----
    ('gh_gdacs', 'GDACS',
     'https://www.gdacs.org/xml/rss.xml', 60, 'weather', 'gdacs',
     ('https://www.gdacs.org/gdacsapi/api/events/geteventlist/SEARCH?eventlist=EQ,TC,FL,VO,DR,WF',)),
    ('gh_reliefweb', 'ReliefWeb',
     'https://reliefweb.int/updates/rss.xml', 52, 'weather', 'rss',
     ('https://reliefweb.int/disasters/rss.xml',)),
    ('gh_unnews', 'UN News',
     'https://news.un.org/feed/subscribe/en/news/all/rss.xml',
     48, 'weather', 'rss', ()),
    ('gh_noaa', 'NOAA',
     'https://www.noaa.gov/rss.xml', 50, 'weather', 'rss',
     ('https://www.nhc.noaa.gov/index-at.xml',
      'https://www.nhc.noaa.gov/index-ep.xml')),
    ('gh_nhc', 'NHC Atlantic',
     'https://www.nhc.noaa.gov/index-at.xml', 54, 'weather', 'rss', ()),
    # ---- trade 外贸与政策 ----
    ('gh_scmp', 'SCMP',
     'https://www.scmp.com/rss/91/feed', 48, 'trade', 'rss', ()),
    ('gh_nikkei', 'Nikkei Asia',
     'https://asia.nikkei.com/rss/feed/nar', 52, 'trade', 'rss', ()),
    ('gh_politico', 'Politico',
     'https://www.politico.com/rss/politicopicks.xml', 46, 'trade', 'rss',
     ('https://rss.politico.com/politics-news.xml',
      'https://rss.politico.com/playbook.xml')),
    ('gh_guardian', 'Guardian World',
     'https://www.theguardian.com/world/rss', 48, 'trade', 'rss',
     ('https://www.theguardian.com/international/rss',)),
    ('gh_dw', 'DW World',
     'https://rss.dw.com/rdf/rss-en-world', 46, 'trade', 'rss', ()),
    # ---- supply 全球供应链与海运 ----
    ('gh_gcaptain', 'gCaptain',
     'https://gcaptain.com/feed/', 54, 'supply', 'rss', ()),
    ('gh_splash', 'Splash247',
     'https://splash247.com/feed/', 52, 'supply', 'rss', ()),
    ('gh_scdive', 'SupplyChainDive',
     'https://www.supplychaindive.com/feeds/news/', 50, 'supply', 'rss', ()),
]

# Clean site origins for dashboard source directory cards.
HOMEPAGES = {
    'gh_cisa_kev': 'https://www.cisa.gov',
    'gh_cisa_adv': 'https://www.cisa.gov',
    'gh_thn': 'https://thehackernews.com',
    'gh_bleeping': 'https://www.bleepingcomputer.com',
    'gh_krebs': 'https://krebsonsecurity.com',
    'gh_defenseone': 'https://www.defenseone.com',
    'gh_twz': 'https://www.twz.com',
    'gh_breakingdef': 'https://breakingdefense.com',
    'gh_bbc': 'https://www.bbc.com',
    'gh_aljazeera': 'https://www.aljazeera.com',
    'gh_nyt': 'https://www.nytimes.com',
    'gh_techreview': 'https://www.technologyreview.com',
    'gh_verge': 'https://www.theverge.com',
    'gh_vb_ai': 'https://venturebeat.com',
    'gh_techcrunch': 'https://techcrunch.com',
    'gh_ars': 'https://arstechnica.com',
    'gh_semiwiki': 'https://semiwiki.com',
    'gh_semieng': 'https://semiengineering.com',
    'gh_ieee': 'https://spectrum.ieee.org',
    'gh_ft': 'https://www.ft.com',
    'gh_yahoo': 'https://finance.yahoo.com',
    'gh_investing': 'https://www.investing.com',
    'gh_coindesk': 'https://www.coindesk.com',
    'gh_wsj': 'https://www.wsj.com',
    'gh_oilprice': 'https://oilprice.com',
    'gh_mining': 'https://www.mining.com',
    'gh_gdacs': 'https://www.gdacs.org',
    'gh_reliefweb': 'https://reliefweb.int',
    'gh_unnews': 'https://news.un.org',
    'gh_noaa': 'https://www.noaa.gov',
    'gh_nhc': 'https://www.nhc.noaa.gov',
    'gh_scmp': 'https://www.scmp.com',
    'gh_nikkei': 'https://asia.nikkei.com',
    'gh_politico': 'https://www.politico.com',
    'gh_guardian': 'https://www.theguardian.com',
    'gh_dw': 'https://www.dw.com',
    'gh_gcaptain': 'https://gcaptain.com',
    'gh_splash': 'https://splash247.com',
    'gh_scdive': 'https://www.supplychaindive.com',
}

DOMAIN_ZH = {
    'cyber': '网络安全', 'military': '军事与地缘', 'ai': '人工智能',
    'tech': '科技与半导体', 'finance': '金融市场', 'resources': '能源与关键矿产',
    'weather': '极端天气与灾害', 'trade': '外贸与政策', 'supply': '全球供应链与海运',
}

CYBER_WORDS = (
    'ransomware', 'zero-day', 'zero day', '0-day', 'cve-', 'kev', 'exploit',
    'exploited', 'vulnerability', 'malware', 'backdoor', 'botnet', 'phishing',
    'data breach', 'cyberattack', 'cyber attack', 'ddos', 'wiper', 'apt',
    'supply chain attack', 'critical infrastructure', 'ics', 'scada',
)
MIL_WORDS = (
    'strike', 'strikes', 'attack', 'killed', 'missile', 'drone', 'war', 'troops',
    'airstrike', 'shelling', 'casualt', 'offensive', 'ceasefire', 'military',
    'invasion', 'nuclear', 'warhead', 'artillery', 'navy', 'fighter jet',
)
ECO_WORDS = (
    'oil', 'brent', 'opec', 'gas', 'price', 'market', 'stocks', 'dollar', 'yield',
    'inflation', 'tariff', 'sanction', 'trade', 'economy', 'gdp', 'rate', 'earnings',
    'federal reserve', 'interest rate', 'bond', 'treasury',
)
TECH_WORDS = (
    'artificial intelligence', ' ai ', 'semiconductor', 'chip', 'data center',
    'nvidia', 'quantum', 'robot', 'openai', 'gpu', 'foundry', 'tsmc',
)
WEATHER_WORDS = (
    'hurricane', 'typhoon', 'cyclone', 'earthquake', 'flood', 'wildfire',
    'tsunami', 'drought', 'storm', 'landslide', 'volcano', 'disaster',
)
SUPPLY_WORDS = (
    'shipping', 'freight', 'container', 'port', 'vessel', 'tanker', 'red sea',
    'suez', 'panama canal', 'supply chain', 'logistics', 'hormuz',
)
PERM_CYBER = (
    'ransomware', 'zero-day', 'zero day', 'actively exploited', 'known exploited',
    'critical infrastructure', 'nationwide outage', 'wiper', 'supply chain attack',
    'cisa adds', 'emergency directive',
)
PERM_MIL = (
    'invasion', 'nuclear', 'declaration of war', 'missile strike', 'airstrike',
    'killed', 'ceasefire', 'martial law', 'no-fly',
)
PERM_MACRO = (
    'emergency rate', 'sovereign default', 'market crash', 'circuit breaker',
    'opec+', 'strait of hormuz', 'red sea', 'sanctions package', 'export ban',
    'chip ban', 'debt ceiling',
)

ASSET_CYBER = '网络安全与金融基础设施'
ASSET_OIL = '原油与能源'
ASSET_GOLD = '黄金与避险'
ASSET_FX = '外汇市场'
ASSET_RATES = '利率与债市'
ASSET_EQ = '全球主要股指'
ASSET_AI = 'AI 与半导体'
ASSET_FREIGHT = '海运运价'
ASSET_MINERALS = '关键矿产'

MAX_AGE_HOURS = 48
FETCH_LOOKBACK_HOURS = 168
KEV_AGE_DAYS = 14
LATEST_CAP = 1200
# Reserve a floor so high-volume domains cannot erase smaller ones, then cap any
# single domain while filling the remaining latest.json slots by recency.
DOMAIN_FLOOR = 48
DOMAIN_CEILING = 320
AI_TRANSLATE_CAP = 150
AI_ANALYSIS_CAP = 20
AI_BATCH_SIZE = 25
AI_MAX_TRANSLATE_BATCHES = 6
AI_TIMEOUT = 40
AI_BUDGET_SECONDS = 150
FETCH_TIMEOUT = 15
WORKERS = 8
ARCHIVE_DAYS = 180

# Longer / more specific needles first after sort.
PLACES = [
    (('strait of hormuz', 'hormuz'), 'Strait of Hormuz', 'Middle East', 26.5667, 56.2500),
    (('bab el-mandeb', 'bab al-mandab', 'bab-el-mandeb'), 'Bab el-Mandeb', 'Middle East', 12.5833, 43.3333),
    (('red sea',), 'Red Sea', 'Middle East', 20.0000, 38.0000),
    (('suez canal', 'suez'), 'Suez Canal', 'Middle East', 30.0000, 32.5500),
    (('strait of malacca', 'malacca'), 'Strait of Malacca', 'Southeast Asia', 2.5000, 101.0000),
    (('panama canal',), 'Panama Canal', 'Americas', 9.0800, -79.6800),
    (('taiwan strait',), 'Taiwan Strait', 'East Asia', 24.0000, 119.5000),
    (('south china sea',), 'South China Sea', 'East Asia', 12.0000, 114.0000),
    (('black sea',), 'Black Sea', 'Europe', 43.0000, 34.0000),
    (('bosphorus', 'bosporus'), 'Bosphorus', 'Europe', 41.1200, 29.0700),
    (('strait of gibraltar', 'gibraltar'), 'Gibraltar', 'Europe', 36.1400, -5.3500),
    (('cape of good hope',), 'Cape of Good Hope', 'Africa', -34.3500, 18.4700),
    (('wall street',), 'Wall Street', 'North America', 40.7074, -74.0113),
    (('silicon valley',), 'Silicon Valley', 'North America', 37.3875, -122.0575),
    (('washington', 'white house', 'pentagon', 'capitol hill'), 'Washington', 'North America', 38.9072, -77.0369),
    (('new york', 'manhattan'), 'New York', 'North America', 40.7128, -74.0060),
    (('kyiv', 'kiev'), 'Kyiv', 'Europe', 50.4501, 30.5234),
    (('moscow', 'kremlin'), 'Moscow', 'Europe', 55.7558, 37.6173),
    (('beijing', ' peking'), 'Beijing', 'East Asia', 39.9042, 116.4074),
    (('shanghai',), 'Shanghai', 'East Asia', 31.2304, 121.4737),
    (('taipei', 'taiwan'), 'Taiwan', 'East Asia', 25.0330, 121.5654),
    (('tokyo',), 'Tokyo', 'East Asia', 35.6762, 139.6503),
    (('seoul',), 'Seoul', 'East Asia', 37.5665, 126.9780),
    (('hong kong',), 'Hong Kong', 'East Asia', 22.3193, 114.1694),
    (('singapore',), 'Singapore', 'Southeast Asia', 1.3521, 103.8198),
    (('london',), 'London', 'Europe', 51.5074, -0.1278),
    (('brussels', 'european union', 'nato'), 'Brussels', 'Europe', 50.8503, 4.3517),
    (('paris',), 'Paris', 'Europe', 48.8566, 2.3522),
    (('berlin',), 'Berlin', 'Europe', 52.5200, 13.4050),
    (('sydney',), 'Sydney', 'Oceania', -33.8688, 151.2093),
    (('canberra',), 'Canberra', 'Oceania', -35.2809, 149.1300),
    (('tel aviv',), 'Tel Aviv', 'Middle East', 32.0853, 34.7818),
    (('jerusalem',), 'Jerusalem', 'Middle East', 31.7683, 35.2137),
    (('gaza',), 'Gaza', 'Middle East', 31.5000, 34.4667),
    (('tehran',), 'Tehran', 'Middle East', 35.6892, 51.3890),
    (('riyadh',), 'Riyadh', 'Middle East', 24.7136, 46.6753),
    (('dubai',), 'Dubai', 'Middle East', 25.2048, 55.2708),
    (('beirut',), 'Beirut', 'Middle East', 33.8938, 35.5018),
    (('cairo',), 'Cairo', 'Africa', 30.0444, 31.2357),
    (('delhi', 'new delhi'), 'New Delhi', 'South Asia', 28.6139, 77.2090),
    (('mumbai',), 'Mumbai', 'South Asia', 19.0760, 72.8777),
    (('islamabad',), 'Islamabad', 'South Asia', 33.6844, 73.0479),
    (('kabul',), 'Kabul', 'South Asia', 34.5553, 69.2075),
    (('pyongyang', 'north korea'), 'Pyongyang', 'East Asia', 39.0392, 125.7625),
    (('manila',), 'Manila', 'Southeast Asia', 14.5995, 120.9842),
    (('jakarta',), 'Jakarta', 'Southeast Asia', -6.2088, 106.8456),
    (('hanoi',), 'Hanoi', 'Southeast Asia', 21.0278, 105.8342),
    (('bangkok',), 'Bangkok', 'Southeast Asia', 13.7563, 100.5018),
    (('ankara',), 'Ankara', 'Europe', 39.9334, 32.8597),
    (('istanbul',), 'Istanbul', 'Europe', 41.0082, 28.9784),
    (('warsaw',), 'Warsaw', 'Europe', 52.2297, 21.0122),
    (('helsinki', 'finland'), 'Helsinki', 'Europe', 60.1699, 24.9384),
    (('stockholm',), 'Stockholm', 'Europe', 59.3293, 18.0686),
    (('oslo',), 'Oslo', 'Europe', 59.9139, 10.7522),
    (('ukraine',), 'Ukraine', 'Europe', 48.3794, 31.1656),
    (('russia',), 'Russia', 'Europe', 61.5240, 105.3188),
    (('israel',), 'Israel', 'Middle East', 31.0461, 34.8516),
    (('iran',), 'Iran', 'Middle East', 32.4279, 53.6880),
    (('iraq',), 'Iraq', 'Middle East', 33.2232, 43.6793),
    (('syria',), 'Syria', 'Middle East', 34.8021, 38.9968),
    (('yemen',), 'Yemen', 'Middle East', 15.5527, 48.5164),
    (('saudi',), 'Saudi Arabia', 'Middle East', 23.8859, 45.0792),
    (('china',), 'China', 'East Asia', 35.8617, 104.1954),
    (('japan',), 'Japan', 'East Asia', 36.2048, 138.2529),
    (('south korea', 'korea'), 'South Korea', 'East Asia', 35.9078, 127.7669),
    (('india',), 'India', 'South Asia', 20.5937, 78.9629),
    (('pakistan',), 'Pakistan', 'South Asia', 30.3753, 69.3451),
    (('united states', 'u.s.', ' usa', 'america'), 'United States', 'North America', 37.0902, -95.7129),
    (('united kingdom', 'britain', ' uk '), 'United Kingdom', 'Europe', 55.3781, -3.4360),
    (('germany',), 'Germany', 'Europe', 51.1657, 10.4515),
    (('france',), 'France', 'Europe', 46.2276, 2.2137),
    (('australia',), 'Australia', 'Oceania', -25.2744, 133.7751),
    (('canada',), 'Canada', 'North America', 56.1304, -106.3468),
    (('brazil',), 'Brazil', 'Americas', -14.2350, -51.9253),
    (('mexico',), 'Mexico', 'Americas', 23.6345, -102.5528),
    (('south africa',), 'South Africa', 'Africa', -30.5595, 22.9375),
    (('nigeria',), 'Nigeria', 'Africa', 9.0820, 8.6753),
    (('venezuela',), 'Venezuela', 'Americas', 6.4238, -66.5897),
    (('cuba',), 'Cuba', 'Americas', 21.5218, -77.7812),
    (('lebanon',), 'Lebanon', 'Middle East', 33.8547, 35.8623),
    (('hezbollah',), 'Lebanon', 'Middle East', 33.8547, 35.8623),
    (('odessa', 'odesa'), 'Odesa', 'Europe', 46.4825, 30.7233),
    (('zaporizhzhia',), 'Zaporizhzhia', 'Europe', 47.8388, 35.1396),
    (('crimea',), 'Crimea', 'Europe', 45.3453, 34.4997),
    (('donbas', 'donetsk'), 'Donetsk', 'Europe', 48.0159, 37.8028),
]


def utcnow():
    return dt.datetime.now(dt.timezone.utc).replace(tzinfo=None)


def iso_z(d):
    if not d:
        return ''
    if isinstance(d, str):
        return d
    return d.strftime('%Y-%m-%dT%H:%M:%SZ')


def _clean(s, limit=400):
    s = re.sub(r'<[^>]+>', ' ', str(s or ''))
    s = re.sub(r'&[a-z]+;', ' ', s)
    s = re.sub(r'\s+', ' ', s).strip()
    return s[:limit]


def _to_utc_naive(d):
    if not d:
        return None
    if d.tzinfo:
        return d.astimezone(dt.timezone.utc).replace(tzinfo=None)
    return d


def _parse_date(txt):
    """Parse a confirmed feed/publication timestamp. Never invents a value."""
    if not txt:
        return None
    txt = str(txt).strip()
    # RFC 2822 / RSS pubDate, including CISA 2-digit years and Politico EST/EDT.
    try:
        d = parsedate_to_datetime(txt)
        if d is not None:
            return _to_utc_naive(d)
    except Exception:
        pass
    txt_norm = txt.replace('Z', '+0000') if txt.endswith('Z') and 'T' in txt else txt
    for fmt in ('%a, %d %b %Y %H:%M:%S %z', '%a, %d %b %y %H:%M:%S %z',
                '%a, %d %b %Y %H:%M:%S %Z', '%a, %d %b %y %H:%M:%S %Z',
                '%Y-%m-%dT%H:%M:%S%z', '%Y-%m-%dT%H:%M:%S.%f%z',
                '%Y-%m-%dT%H:%M:%S%z', '%Y-%m-%dT%H:%M:%S',
                '%Y-%m-%d %H:%M:%S', '%Y-%m-%d'):
        try:
            d = dt.datetime.strptime(txt_norm.replace('+00:00', '+0000'), fmt)
            return _to_utc_naive(d)
        except Exception:
            continue
    # ISO fallback
    try:
        t = txt.replace('Z', '+00:00')
        d = dt.datetime.fromisoformat(t)
        return _to_utc_naive(d)
    except Exception:
        return None


# Timestamp data shape
# --------------------
# published_at  Confirmed publication time from the feed/parser. Empty when the
#               source provides no parseable date. Never copied from fetch time.
# first_seen_at Stable first observation time for this item id. Set once and
#               never bumped on later polls. Used only as a sort/window fallback
#               for undated items.
# fetched_at    Same instant as first_seen_at (first successful observation).
#               Not updated on repeated polls, so old undated items cannot be
#               refreshed as "new" every 10-30 minutes.


def confirmed_published_at(item):
    return _parse_date((item or {}).get('published_at') or '')


def first_seen_time(item):
    item = item or {}
    return _parse_date(item.get('first_seen_at') or '') or _parse_date(item.get('fetched_at') or '')


def effective_time(item):
    """Recency used for sort/window: confirmed published_at, else first_seen_at."""
    return confirmed_published_at(item) or first_seen_time(item)


def stamp_observation(item, prev, now, observed=False):
    """Attach stable first-seen recency without forging published_at."""
    item = item or {}
    prev = prev or {}
    published = (item.get('published_at') or '').strip()
    if not published:
        prev_published = (prev.get('published_at') or '').strip()
        if prev_published and _parse_date(prev_published):
            item['published_at'] = prev_published
        else:
            item['published_at'] = ''
    seen = (prev.get('first_seen_at') or item.get('first_seen_at')
            or prev.get('fetched_at') or item.get('fetched_at') or '')
    seen_dt = _parse_date(seen)
    if seen_dt:
        stamp = iso_z(seen_dt)
    elif observed:
        stamp = iso_z(now)
    else:
        stamp = ''
    item['first_seen_at'] = stamp
    item['fetched_at'] = stamp
    return item


def _text(el, names):
    for n in names:
        for child in el:
            tag = child.tag.split('}')[-1].lower()
            if tag == n and (child.text or '').strip():
                return (child.text or '').strip()
    return ''


def _link(el):
    fallback = ''
    for child in el:
        tag = child.tag.split('}')[-1].lower()
        if tag != 'link':
            continue
        href = (child.get('href') or '').strip()
        rel = (child.get('rel') or 'alternate').lower()
        text = (child.text or '').strip()
        candidate = href or text
        if not candidate:
            continue
        if rel in ('alternate', ''):
            return candidate
        if not fallback:
            fallback = candidate
    return fallback


def _http_get(url, timeout=FETCH_TIMEOUT, extra_headers=None):
    headers = {
        'User-Agent': UA,
        'Accept': 'application/rss+xml, application/atom+xml, application/xml, application/json, text/xml, */*',
        'Accept-Language': 'en-US,en;q=0.9',
        'Accept-Encoding': 'identity',
        'Cache-Control': 'no-cache',
    }
    if extra_headers:
        headers.update(extra_headers)
    req = urllib.request.Request(url, headers=headers)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read(), (r.headers.get('Content-Type') or ''), r.getcode()


def _looks_like_html(raw, ctype):
    head = (raw or b'')[:200].lstrip().lower()
    if b'<html' in head or b'<!doctype html' in head:
        return True
    if 'text/html' in (ctype or '').lower() and b'<rss' not in head and b'<feed' not in head and b'<rdf' not in head:
        return True
    return False


def _norm_url(url):
    url = (url or '').strip()
    if not url:
        return ''
    url = url.split('#')[0]
    url = re.sub(r'([?&])(utm_[^=&]+|at_medium|at_campaign|ocid|ncid)=[^&]*', r'\1', url, flags=re.I)
    url = re.sub(r'[?&]+$', '', url)
    url = url.replace('?&', '?')
    return url.rstrip('/').lower()


def make_id(url, title):
    key = _norm_url(url) or re.sub(r'\s+', ' ', (title or '').strip().lower())
    return hashlib.sha1(key.encode('utf-8')).hexdigest()[:12]


def _age_ok(d, now, hours):
    if not d:
        return True
    return (now - d).total_seconds() <= hours * 3600


SKIP_TITLE_SNIPPETS = (
    'hurricane season runs from',
    'the atlantic hurricane season',
)


def parse_rss(raw, key, name, base, domain, max_age_hours=FETCH_LOOKBACK_HOURS):
    root = ET.fromstring(raw)
    now = utcnow()
    out = []
    for el in root.iter():
        tag = el.tag.split('}')[-1].lower()
        if tag not in ('item', 'entry'):
            continue
        title = _clean(_text(el, ('title',)), 200)
        if not title or len(title) < 6:
            continue
        low_title = title.lower()
        if any(s in low_title for s in SKIP_TITLE_SNIPPETS):
            continue
        d = _parse_date(_text(el, ('pubdate', 'published', 'updated', 'date')))
        if d and not _age_ok(d, now, max_age_hours):
            continue
        summary = _clean(_text(el, ('description', 'summary', 'content', 'encoded')), 360)
        item = {
            'source': key,
            'source_name': name,
            'title': title,
            'url': _link(el),
            'summary': summary,
            'published_at': iso_z(d) if d else '',
            'category_hint': domain,
            'score_hint': base,
            'domain': domain,
        }
        out.append(score_item(item))
        if len(out) >= 40:
            break
    return out


def parse_kev(raw, key, name, base, domain):
    data = json.loads(raw.decode('utf-8', 'replace'))
    now = utcnow()
    vulns = list(data.get('vulnerabilities') or [])
    vulns.sort(key=lambda v: v.get('dateAdded') or '', reverse=True)
    out = []
    for v in vulns:
        added = _parse_date(v.get('dateAdded') or '')
        if added and (now - added).days > KEV_AGE_DAYS:
            continue
        cve = v.get('cveID') or ''
        vendor = v.get('vendorProject') or ''
        product = v.get('product') or ''
        title = _clean('%s: %s' % (cve, v.get('vulnerabilityName') or product or 'Known exploited vulnerability'), 200)
        summary = _clean(v.get('shortDescription') or v.get('requiredAction') or '', 360)
        url = 'https://nvd.nist.gov/vuln/detail/%s' % cve if cve else 'https://www.cisa.gov/known-exploited-vulnerabilities-catalog'
        item = {
            'source': key,
            'source_name': name,
            'title': title,
            'url': url,
            'summary': summary,
            'published_at': iso_z(added) if added else '',
            'category_hint': domain,
            'score_hint': min(95, base + 6),
            'domain': domain,
        }
        extra = ' '.join([vendor, product, v.get('knownRansomwareCampaignUse') or ''])
        out.append(score_item(item, extra_text=extra))
        if len(out) >= 40:
            break
    return out


def parse_gdacs(raw, key, name, base, domain):
    text = raw.decode('utf-8', 'replace').lstrip()
    if text.startswith('{') or text.startswith('['):
        data = json.loads(text)
        feats = data.get('features') or []
        out = []
        now = utcnow()
        for f in feats:
            p = f.get('properties') or {}
            geom = f.get('geometry') or {}
            coords = geom.get('coordinates') or [None, None]
            title = _clean(p.get('name') or p.get('description') or 'GDACS event', 200)
            if not title:
                continue
            modified = _parse_date(p.get('datemodified') or '')
            started = _parse_date(p.get('fromdate') or '')
            current = bool(p.get('iscurrent'))
            d = modified or started
            if not current and d and not _age_ok(d, now, FETCH_LOOKBACK_HOURS):
                continue
            if current and modified and not _age_ok(modified, now, ARCHIVE_DAYS * 24):
                continue
            urls = p.get('url') or {}
            url = ''
            if isinstance(urls, dict):
                url = urls.get('report') or urls.get('details') or ''
            elif isinstance(urls, str):
                url = urls
            alert = (p.get('alertlevel') or '').lower()
            score = base
            if alert == 'red':
                score += 20
            elif alert == 'orange':
                score += 12
            item = {
                'source': key,
                'source_name': name,
                'title': title,
                'url': url,
                'summary': _clean(p.get('htmldescription') or p.get('description') or '', 360),
                'published_at': iso_z(modified or started) if (modified or started) else '',
                'category_hint': domain,
                'score_hint': min(95, score),
                'domain': domain,
                'place': p.get('country') or '',
                'lat': coords[1] if len(coords) > 1 else None,
                'lng': coords[0] if coords else None,
            }
            out.append(score_item(item, extra_text=p.get('country') or ''))
            if len(out) >= 40:
                break
        return out
    return parse_rss(raw, key, name, base, domain, max_age_hours=24 * 7)


def score_item(item, extra_text=''):
    title = item.get('title') or ''
    summary = item.get('summary') or ''
    blob = (' %s %s %s ' % (title, summary, extra_text)).lower()
    score = int(item.get('score_hint') or 40)
    domain = item.get('domain') or 'trade'
    if any(w in blob for w in CYBER_WORDS):
        score += 10
        if domain not in ('cyber',):
            # keep source domain; cyber keywords still raise score
            pass
    if any(w in blob for w in MIL_WORDS):
        score += 10
    if any(w in blob for w in ECO_WORDS):
        score += 5
    if any(w in blob for w in TECH_WORDS):
        score += 4
    if any(w in blob for w in WEATHER_WORDS):
        score += 6
    if any(w in blob for w in SUPPLY_WORDS):
        score += 5
    item['score_hint'] = min(95, score)
    item['category_hint'] = item.get('category_hint') or domain
    return item


def extract_geo(item):
    if item.get('lat') is not None and item.get('lng') is not None and item.get('place'):
        if not item.get('region'):
            item['region'] = _region_for_place(item.get('place'))
        return item
    blob = ' %s %s %s ' % (item.get('title') or '', item.get('summary') or '', item.get('place') or '')
    low = blob.lower()
    best = None
    best_len = 0
    for needles, place, region, lat, lng in PLACES:
        for n in needles:
            needle = n.lower()
            if ' ' in needle or needle.startswith(' ') or needle.endswith(' '):
                hit = needle in low
            else:
                hit = re.search(r'(?<![a-z])' + re.escape(needle.strip()) + r'(?![a-z])', low) is not None
            if hit and len(needle) > best_len:
                best = (place, region, lat, lng)
                best_len = len(needle)
    if best:
        item['place'], item['region'], item['lat'], item['lng'] = best
    else:
        item.setdefault('place', None)
        item.setdefault('region', None)
        item.setdefault('lat', None)
        item.setdefault('lng', None)
    return item


def _region_for_place(place):
    if not place:
        return None
    low = place.lower()
    for needles, p, region, lat, lng in PLACES:
        if p.lower() == low or any(n.strip() == low for n in needles):
            return region
    return None


def financial_map(item):
    domain = item.get('domain') or ''
    blob = (' %s %s ' % (item.get('title') or '', item.get('summary') or '')).lower()
    assets = []

    def add(a):
        if a not in assets:
            assets.append(a)

    if domain == 'cyber' or any(w in blob for w in CYBER_WORDS):
        add(ASSET_CYBER)
        add(ASSET_EQ)
    if domain == 'resources' or any(w in blob for w in ('oil', 'brent', 'opec', 'gas', 'lng', 'pipeline')):
        add(ASSET_OIL)
    if any(w in blob for w in ('gold', 'safe haven', 'risk-off', 'war', 'sanction')):
        add(ASSET_GOLD)
    if domain == 'finance' or any(w in blob for w in ('dollar', 'yen', 'euro', 'fx', 'currency', 'forex')):
        add(ASSET_FX)
        add(ASSET_EQ)
    if any(w in blob for w in ('yield', 'treasury', 'bond', 'fed', 'rate', 'inflation')):
        add(ASSET_RATES)
    if domain in ('ai', 'tech') or any(w in blob for w in TECH_WORDS):
        add(ASSET_AI)
        add(ASSET_EQ)
    if domain == 'supply' or any(w in blob for w in SUPPLY_WORDS):
        add(ASSET_FREIGHT)
        add(ASSET_OIL)
    if domain == 'resources' or any(w in blob for w in ('copper', 'lithium', 'nickel', 'cobalt', 'rare earth', 'mining')):
        add(ASSET_MINERALS)
    if domain == 'military':
        add(ASSET_GOLD)
        add(ASSET_OIL)
        add(ASSET_EQ)
    if domain == 'weather':
        add(ASSET_OIL)
        add(ASSET_FREIGHT)
    if domain == 'trade':
        add(ASSET_FX)
        add(ASSET_EQ)
    if not assets:
        add(ASSET_EQ)
    item['financial_assets'] = assets
    item['financial_impact'] = _impact_summary(item, assets)
    return item


def _impact_summary(item, assets):
    domain = item.get('domain') or 'trade'
    place = item.get('place') or item.get('region') or '全球'
    lead = {
        'cyber': '网络事件可能冲击关键基础设施与风险偏好',
        'military': '军事与地缘冲突可能推升避险并扰动能源与航运',
        'ai': '人工智能进展可能重定价科技与半导体资产',
        'tech': '科技与半导体动态可能影响成长股与供应链预期',
        'finance': '金融市场信号可能传导至股指、利率与外汇',
        'resources': '能源与矿产变化可能影响原油、工业金属与通胀预期',
        'weather': '极端天气与灾害可能扰动能源、农业与航运',
        'trade': '外贸与政策变动可能影响关税预期与跨境资本流动',
        'supply': '航运与供应链中断可能推升运价并影响交付周期',
    }.get(domain, '事件可能通过风险偏好传导至主要资产')
    return '%s；关注%s（%s）。' % (lead, '、'.join(assets[:3]), place)


def retention_for(item):
    score = int(item.get('score_hint') or 0)
    blob = (' %s %s ' % (item.get('title') or '', item.get('summary') or '')).lower()
    domain = item.get('domain') or ''
    major = False
    if domain == 'cyber' and any(w in blob for w in PERM_CYBER):
        major = True
    if domain == 'military' and any(w in blob for w in PERM_MIL):
        major = True
    if any(w in blob for w in PERM_MACRO):
        major = True
    if item.get('source') == 'gh_cisa_kev':
        major = True
    if score >= 72 or major:
        return 'permanent'
    return '180d'


def signal_for(item):
    score = int(item.get('score_hint') or 0)
    if item.get('retention') == 'permanent' or score >= 72:
        return 'high'
    if score >= 58 or item.get('domain') in ('cyber', 'military'):
        return 'medium'
    return 'normal'


def is_fallback_zh(item):
    title_zh = (item.get('title_zh') or '').strip()
    title = (item.get('title') or '').strip()
    if not title_zh:
        return True
    if title and title_zh == title:
        return True
    if title_zh.startswith('[') and title and title in title_zh:
        return True
    return False


def is_translated(item):
    return not is_fallback_zh(item)


def fallback_zh(item):
    domain_zh = DOMAIN_ZH.get(item.get('domain'), '全球情报')
    title = item.get('title') or ''
    summary = item.get('summary') or title
    item['title_zh'] = item.get('title_zh') or ('[%s] %s' % (domain_zh, title))
    item['summary_zh'] = item.get('summary_zh') or summary
    if not item.get('ai_analysis'):
        direction = 'risk-up' if item.get('signal_level') in ('high', 'medium') else 'watch'
        cross = [item.get('domain')] if item.get('domain') else []
        if ASSET_OIL in (item.get('financial_assets') or []) and 'resources' not in cross:
            cross.append('resources')
        if ASSET_EQ in (item.get('financial_assets') or []) and 'finance' not in cross:
            cross.append('finance')
        item['ai_analysis'] = {
            'impact': item.get('financial_impact') or '',
            'direction': direction,
            'cross_domain': cross,
            'action': '持续跟踪官方通报与市场价格反应，核验是否升级为跨领域冲击。',
        }
    item['ai_enriched'] = bool(item.get('ai_enriched'))
    return item


def enrich_item(item, prev=None):
    prev = prev or {}
    # Preserve prior translation / analysis cache so already-billed items stay reused.
    if is_translated(prev):
        for k in ('title_zh', 'summary_zh', 'ai_analysis', 'financial_impact'):
            if prev.get(k) not in (None, '', {}):
                item[k] = prev.get(k)
        if prev.get('ai_enriched'):
            item['ai_enriched'] = True
    else:
        for k in ('title_zh', 'summary_zh', 'ai_analysis', 'ai_enriched'):
            if prev.get(k) not in (None, '', {}, False) and not item.get(k):
                item[k] = prev.get(k)
        if prev.get('ai_enriched'):
            item['ai_enriched'] = True
            for k in ('title_zh', 'summary_zh', 'ai_analysis', 'financial_impact'):
                if prev.get(k):
                    item[k] = prev.get(k)

    item['id'] = item.get('id') or make_id(item.get('url'), item.get('title'))
    base, src_domain = _feed_meta(item.get('source'))
    domain = item.get('domain') or src_domain or 'trade'
    if domain not in DOMAINS:
        domain = src_domain or 'trade'
    item['domain'] = domain
    item['category_hint'] = domain
    # Recompute from the source base so repeated merges never inflate scores.
    item['score_hint'] = int(base if base is not None else (item.get('score_hint') or 40))
    extra = ''
    if item.get('source') == 'gh_cisa_kev':
        item['score_hint'] = min(95, item['score_hint'] + 6)
        extra = 'known exploited vulnerability cisa kev'
    blob = (' %s %s ' % (item.get('title') or '', item.get('summary') or '')).lower()
    if item.get('source') == 'gh_gdacs':
        if 'red' in blob:
            item['score_hint'] = min(95, item['score_hint'] + 20)
        elif 'orange' in blob:
            item['score_hint'] = min(95, item['score_hint'] + 12)
    item = score_item(item, extra_text=extra)
    item = extract_geo(item)
    cached_impact = item.get('financial_impact') if (item.get('ai_enriched') or is_translated(item) or is_translated(prev)) else None
    item = financial_map(item)
    if cached_impact:
        item['financial_impact'] = cached_impact
    item['retention'] = retention_for(item)
    item['signal_level'] = signal_for(item)
    if prev.get('first_seen_at') and not item.get('first_seen_at'):
        item['first_seen_at'] = prev.get('first_seen_at')
    if prev.get('fetched_at') and not item.get('fetched_at'):
        item['fetched_at'] = prev.get('fetched_at')
    if not (item.get('published_at') or '').strip() and (prev.get('published_at') or '').strip():
        if _parse_date(prev.get('published_at')):
            item['published_at'] = prev.get('published_at')
    published = confirmed_published_at(item) or first_seen_time(item)
    if item['retention'] == 'permanent':
        item['expires_at'] = None
    elif published:
        item['expires_at'] = iso_z(published + dt.timedelta(days=ARCHIVE_DAYS))
    else:
        # Legacy undated rows keep a previously stored expiry instead of sliding
        # the 180-day window forward on every poll.
        item['expires_at'] = item.get('expires_at') or prev.get('expires_at') or iso_z(
            utcnow() + dt.timedelta(days=ARCHIVE_DAYS))
    item = fallback_zh(item)
    # Keep original keys present
    for k, default in (
        ('source', ''), ('source_name', ''), ('title', ''), ('url', ''),
        ('summary', ''), ('published_at', ''), ('first_seen_at', ''),
        ('fetched_at', ''),
    ):
        item.setdefault(k, default)
    return item


def _feed_meta(source):
    for key, name, url, base, domain, kind, fallbacks in FEEDS:
        if key == source:
            return base, domain
    return None, None


def _domain_from_source(source):
    return _feed_meta(source)[1]


def fetch_one(feed):
    key, name, url, base, domain, kind, fallbacks = feed
    urls = (url,) + tuple(fallbacks or ())
    last_err = None
    t0 = time.time()
    for i, candidate in enumerate(urls):
        try:
            raw, ctype, code = _http_get(candidate, timeout=FETCH_TIMEOUT)
            if not raw:
                raise RuntimeError('empty body HTTP %s' % code)
            if kind == 'kev':
                items = parse_kev(raw, key, name, base, domain)
            elif kind == 'gdacs':
                if _looks_like_html(raw, ctype) and i < len(urls) - 1:
                    raise RuntimeError('HTML/bot-wall, trying fallback')
                items = parse_gdacs(raw, key, name, base, domain)
            else:
                if _looks_like_html(raw, ctype):
                    raise RuntimeError('HTML response instead of feed')
                items = parse_rss(raw, key, name, base, domain)
            # Stale mirrors can still return HTTP 200 with no usable items.
            if not items and i < len(urls) - 1:
                raise RuntimeError('no usable items, trying fallback')
            return {
                'ok': True,
                'id': key,
                'name': name,
                'domain': domain,
                'url': url,
                'items': items,
                'elapsed': time.time() - t0,
                'error': None,
                'via': candidate,
            }
        except Exception as e:
            last_err = e
            continue
    return {
        'ok': False,
        'id': key,
        'name': name,
        'domain': domain,
        'url': url,
        'items': [],
        'elapsed': time.time() - t0,
        'error': '%s: %s' % (name, str(last_err)[:100] if last_err else 'unknown'),
        'via': url,
    }


def homepage_for(source_id, feed_url):
    if source_id in HOMEPAGES:
        return HOMEPAGES[source_id]
    parsed = urlparse(feed_url or '')
    if parsed.scheme and parsed.netloc:
        return '%s://%s' % (parsed.scheme, parsed.netloc)
    return feed_url or ''


def build_sources_meta(results, extra_meta=None):
    by_id = {r.get('id'): r for r in results}
    meta = []
    for key, name, url, base, domain, kind, fallbacks in FEEDS:
        r = by_id.get(key) or {}
        ok = bool(r.get('ok'))
        err = ''
        if not ok:
            raw_err = r.get('error') or 'unknown error'
            # Keep the short cause, without repeating the source name prefix.
            err = raw_err.split(': ', 1)[-1][:120]
        meta.append({
            'id': key,
            'name': name,
            'domain': domain,
            'url': url,
            'homepage': homepage_for(key, url),
            'status': 'ok' if ok else 'error',
            'count': len(r.get('items') or []) if ok else 0,
            'error': err,
        })
    for row in extra_meta or []:
        meta.append(row)
    return meta


def _load_json(path, default):
    try:
        with open(path, encoding='utf-8') as f:
            return json.load(f)
    except Exception:
        return default


def _dump_json(path, payload):
    tmp = path + '.tmp'
    with open(tmp, 'w', encoding='utf-8') as f:
        json.dump(payload, f, ensure_ascii=False, indent=1)
        f.write('\n')
    os.replace(tmp, path)


def _item_time(item):
    return effective_time(item) or dt.datetime(1970, 1, 1)


def _within_hours(item, now, hours):
    t = effective_time(item)
    if not t:
        # Undated items with no stable first-seen stamp are legacy/unknown
        # recency and must not enter the rolling latest window as "now".
        return False
    return (now - t).total_seconds() <= hours * 3600


def _older_than_days(item, now, days):
    t = effective_time(item)
    if not t:
        exp = _parse_date(item.get('expires_at') or '')
        if exp:
            return now > exp
        return False
    return (now - t).days > days


def select_latest_items(items, now, cap=None, hours=None, floor=None, ceiling=None):
    """Pick a bounded, domain-balanced latest window.

    Items stay eligible for MAX_AGE_HOURS using confirmed published_at, or
    first_seen_at when the feed is genuinely undated. Finance-scale volume
    cannot consume the whole cap: each domain keeps a floor, then a ceiling
    applies while remaining slots fill by recency.
    """
    cap = LATEST_CAP if cap is None else cap
    hours = MAX_AGE_HOURS if hours is None else hours
    floor = DOMAIN_FLOOR if floor is None else floor
    ceiling = DOMAIN_CEILING if ceiling is None else ceiling
    window = [it for it in items if _within_hours(it, now, hours)]
    window = sort_items(window)
    if cap <= 0:
        return []

    by_domain = {}
    for it in window:
        by_domain.setdefault(it.get('domain') or 'trade', []).append(it)

    selected = []
    selected_ids = set()
    domain_counts = Counter()

    def take(it):
        iid = it.get('id')
        if not iid or iid in selected_ids or len(selected) >= cap:
            return False
        selected.append(it)
        selected_ids.add(iid)
        domain_counts[it.get('domain') or 'trade'] += 1
        return True

    for domain in DOMAINS:
        for it in by_domain.get(domain, [])[:max(0, floor)]:
            take(it)
            if len(selected) >= cap:
                return sort_items(selected)

    for it in window:
        if len(selected) >= cap:
            break
        domain = it.get('domain') or 'trade'
        if domain_counts[domain] >= ceiling:
            continue
        take(it)

    if len(selected) < cap:
        for it in window:
            if len(selected) >= cap:
                break
            take(it)
    return sort_items(selected)


def load_archive(archive_dir):
    items = []
    if not os.path.isdir(archive_dir):
        return items
    for fn in sorted(os.listdir(archive_dir)):
        if not fn.endswith('.json'):
            continue
        data = _load_json(os.path.join(archive_dir, fn), {})
        items.extend(data.get('items') or [])
    return items


def index_by_id(items):
    out = {}
    for it in items:
        iid = it.get('id') or make_id(it.get('url'), it.get('title'))
        it['id'] = iid
        prev = out.get(iid)
        if not prev:
            out[iid] = it
            continue
        # Prefer enriched / higher score / newer
        if (it.get('ai_enriched') and not prev.get('ai_enriched')) or (is_translated(it) and not is_translated(prev)):
            merged = dict(prev)
            merged.update(it)
            out[iid] = merged
        elif int(it.get('score_hint') or 0) > int(prev.get('score_hint') or 0):
            merged = dict(prev)
            merged.update(it)
            if prev.get('ai_enriched') or is_translated(prev):
                merged['ai_enriched'] = bool(prev.get('ai_enriched') or merged.get('ai_enriched'))
                for k in ('title_zh', 'summary_zh', 'ai_analysis', 'financial_impact'):
                    if prev.get(k):
                        merged[k] = prev[k]
            out[iid] = merged
        kept = out[iid]
        seen_candidates = [
            _parse_date(prev.get('first_seen_at') or ''),
            _parse_date(it.get('first_seen_at') or ''),
            _parse_date(prev.get('fetched_at') or ''),
            _parse_date(it.get('fetched_at') or ''),
            _parse_date(kept.get('first_seen_at') or ''),
        ]
        seen_candidates = [d for d in seen_candidates if d]
        if seen_candidates:
            stamp = iso_z(min(seen_candidates))
            kept['first_seen_at'] = stamp
            kept['fetched_at'] = stamp
        if not (kept.get('published_at') or '').strip():
            for src in (it, prev):
                if (src.get('published_at') or '').strip() and _parse_date(src.get('published_at')):
                    kept['published_at'] = src.get('published_at')
                    break
        elif not (prev.get('published_at') or '').strip() and (it.get('published_at') or '').strip():
            kept['published_at'] = it.get('published_at')
    return out


def merge_collected(fresh, prev_items, now, prev_index=None):
    """Merge fresh feed items with stored cache, preserving translations and first_seen_at."""
    prev_items = list(prev_items or [])
    prev_index = prev_index or index_by_id(prev_items)
    merged_map = {}

    def ingest(raw, is_fresh=False):
        raw = dict(raw or {})
        iid_guess = raw.get('id') or make_id(raw.get('url'), raw.get('title'))
        prev = prev_index.get(iid_guess) or {}
        title_low = (raw.get('title') or '').lower()
        if any(s in title_low for s in SKIP_TITLE_SNIPPETS):
            return
        existing = merged_map.get(iid_guess)
        basis = dict(prev)
        if existing:
            if existing.get('first_seen_at') and not basis.get('first_seen_at'):
                basis['first_seen_at'] = existing.get('first_seen_at')
            if existing.get('fetched_at') and not basis.get('fetched_at'):
                basis['fetched_at'] = existing.get('fetched_at')
            if existing.get('published_at') and not basis.get('published_at'):
                basis['published_at'] = existing.get('published_at')
        stamp_observation(raw, basis, now, observed=bool(is_fresh))
        item = enrich_item(raw, prev=prev or existing)
        iid = item['id']
        existing = merged_map.get(iid)
        if existing:
            # keep AI cache
            if (existing.get('ai_enriched') or is_translated(existing)) and not (item.get('ai_enriched') or is_translated(item)):
                item['ai_enriched'] = bool(existing.get('ai_enriched'))
                for k in ('title_zh', 'summary_zh', 'ai_analysis', 'financial_impact'):
                    if existing.get(k):
                        item[k] = existing[k]
            seen_candidates = [
                _parse_date(existing.get('first_seen_at') or ''),
                _parse_date(item.get('first_seen_at') or ''),
            ]
            seen_candidates = [d for d in seen_candidates if d]
            if seen_candidates:
                stamp = iso_z(min(seen_candidates))
                item['first_seen_at'] = stamp
                item['fetched_at'] = stamp
            if not (item.get('published_at') or '').strip() and (existing.get('published_at') or '').strip():
                item['published_at'] = existing.get('published_at')
            if is_fresh:
                merged_map[iid] = item
            return
        merged_map[iid] = item

    for it in fresh or []:
        ingest(it, is_fresh=True)
    for it in prev_items:
        ingest(it, is_fresh=False)

    alive = []
    for it in merged_map.values():
        if it.get('retention') != 'permanent' and _older_than_days(it, now, ARCHIVE_DAYS):
            continue
        alive.append(it)
    return alive


def sort_items(items):
    def key(it):
        t = _item_time(it)
        score = int(it.get('score_hint') or 0)
        sig = {'high': 2, 'medium': 1, 'normal': 0}.get(it.get('signal_level'), 0)
        return (t, score, sig)
    return sorted(items, key=key, reverse=True)


def _parse_llm_json(content):
    text = (content or '').strip()
    if text.startswith('```'):
        text = re.sub(r'^```(?:json)?\s*', '', text)
        text = re.sub(r'\s*```$', '', text)
    parsed = json.loads(text or '{}')
    rows = parsed.get('items') if isinstance(parsed, dict) else parsed
    return rows if isinstance(rows, list) else []


def call_llm(batch, mode='full'):
    api_key = os.environ.get('OPENAI_API_KEY') or ''
    if not api_key or not batch:
        return {}
    base = (os.environ.get('OPENAI_BASE_URL') or 'https://api.openai.com/v1').rstrip('/')
    model = os.environ.get('AI_MODEL') or 'gpt-4o-mini'
    payload_items = [{
        'id': it['id'],
        'domain': it.get('domain'),
        'title': it.get('title'),
        'summary': it.get('summary'),
        'place': it.get('place'),
        'financial_assets': it.get('financial_assets'),
        'financial_impact': it.get('financial_impact'),
    } for it in batch]
    if mode == 'translate':
        system = (
            'You are a translator. Return a JSON object {"items":[...]} with one object per input id. '
            'Each object must have: id, title_zh, summary_zh. '
            'title_zh and summary_zh must be clean Simplified Chinese. Do not add analysis fields.'
        )
    else:
        system = (
            'You are an intelligence analyst. Return a JSON object {"items":[...]} '
            'with one object per input id. Each object must have: id, title_zh, summary_zh, '
            'financial_impact, impact, direction (risk-up|risk-down|watch), '
            'cross_domain (array of domain ids), action. '
            'title_zh, summary_zh, financial_impact, impact and action must be Simplified Chinese. '
            'Keep impact, financial_impact and action concise.'
        )
    body = {
        'model': model,
        'temperature': 0.2,
        'response_format': {'type': 'json_object'},
        'messages': [
            {'role': 'system', 'content': system},
            {'role': 'user', 'content': json.dumps({'items': payload_items}, ensure_ascii=False)},
        ],
    }

    def _post(payload):
        req = urllib.request.Request(
            base + '/chat/completions',
            data=json.dumps(payload).encode('utf-8'),
            headers={
                'Authorization': 'Bearer ' + api_key,
                'Content-Type': 'application/json',
                'User-Agent': UA,
            },
            method='POST',
        )
        with urllib.request.urlopen(req, timeout=AI_TIMEOUT) as r:
            return json.loads(r.read().decode('utf-8', 'replace'))

    try:
        try:
            raw = _post(body)
        except Exception:
            # Some OpenAI-compatible providers reject response_format.
            body.pop('response_format', None)
            raw = _post(body)
        content = (((raw.get('choices') or [{}])[0].get('message') or {}).get('content')) or '{}'
        rows = _parse_llm_json(content)
        out = {}
        for idx, row in enumerate(rows):
            if not isinstance(row, dict):
                continue
            rid = row.get('id') or (batch[idx]['id'] if idx < len(batch) else None)
            if rid:
                out[rid] = row
        return out
    except Exception as e:
        print('AI enrichment skipped this batch: %s' % str(e)[:160])
        return {}


def _apply_llm_row(target, row, full=False):
    if row.get('title_zh'):
        target['title_zh'] = _clean(row.get('title_zh'), 220)
    if row.get('summary_zh'):
        target['summary_zh'] = _clean(row.get('summary_zh'), 420)
    if not full:
        return is_translated(target)
    if row.get('financial_impact'):
        target['financial_impact'] = _clean(row.get('financial_impact'), 280)
    target['ai_analysis'] = {
        'impact': _clean(row.get('impact') or (target.get('ai_analysis') or {}).get('impact'), 280),
        'direction': row.get('direction') or (target.get('ai_analysis') or {}).get('direction') or 'watch',
        'cross_domain': row.get('cross_domain') or (target.get('ai_analysis') or {}).get('cross_domain') or [],
        'action': _clean(row.get('action') or (target.get('ai_analysis') or {}).get('action'), 220),
    }
    if row.get('financial_impact') or row.get('impact'):
        target['ai_enriched'] = True
    return is_translated(target)


def apply_ai(translate_items, analysis_items):
    api_key = os.environ.get('OPENAI_API_KEY') or ''
    if not api_key:
        print('OPENAI_API_KEY 未配置，跳过 LLM，使用确定性回退字段')
        return
    analysis_ids = {it['id'] for it in analysis_items}
    translate_only = [it for it in translate_items if it['id'] not in analysis_ids]
    if not analysis_items and not translate_only:
        print('AI enrichment: 无待翻译新条目（已翻译缓存全部复用）')
        return
    print('AI enrichment: 完整分析 %d 条，仅翻译 %d 条（上限 %d/%d）' % (
        len(analysis_items), len(translate_only), AI_ANALYSIS_CAP, AI_TRANSLATE_CAP))

    deadline = time.time() + AI_BUDGET_SECONDS

    def run_batches(batch_items, mode, max_batches=None):
        done = 0
        batches = 0
        for i in range(0, len(batch_items), AI_BATCH_SIZE):
            if time.time() >= deadline:
                print('AI enrichment: 达到本轮时间预算，停止后续批次')
                break
            if max_batches is not None and batches >= max_batches:
                break
            chunk = batch_items[i:i + AI_BATCH_SIZE]
            result = call_llm(chunk, mode=mode)
            batches += 1
            by_id = {it['id']: it for it in chunk}
            for it in chunk:
                row = result.get(it['id'])
                if not row:
                    continue
                if _apply_llm_row(by_id[it['id']], row, full=(mode == 'full')):
                    done += 1
        return done

    analyzed = run_batches(analysis_items, 'full', max_batches=1) if analysis_items else 0
    translated = run_batches(translate_only, 'translate', max_batches=AI_MAX_TRANSLATE_BATCHES) if translate_only else 0
    print('AI enrichment: 完整分析成功 %d 条，翻译成功 %d 条' % (analyzed, translated))


def write_archive(archive_dir, items, now):
    os.makedirs(archive_dir, exist_ok=True)
    buckets = {}
    for it in items:
        if it.get('retention') == 'permanent':
            continue
        t = effective_time(it) or now
        month = t.strftime('%Y-%m')
        buckets.setdefault(month, []).append(it)
    written = []
    for month, rows in buckets.items():
        path = os.path.join(archive_dir, '%s.json' % month)
        payload = {
            'generated_at': iso_z(now),
            'month': month,
            'count': len(rows),
            'items': sort_items(rows),
        }
        _dump_json(path, payload)
        written.append(path)
    # prune empty archive files older than 180 days; also drop expired months' empty files
    cutoff = now - dt.timedelta(days=ARCHIVE_DAYS)
    if os.path.isdir(archive_dir):
        for fn in list(os.listdir(archive_dir)):
            if not fn.endswith('.json'):
                continue
            path = os.path.join(archive_dir, fn)
            month = fn[:-5]
            data = _load_json(path, {})
            rows = data.get('items') or []
            # prune expired non-permanent inside file
            kept = [it for it in rows if it.get('retention') == 'permanent' or not _older_than_days(it, now, ARCHIVE_DAYS)]
            if len(kept) != len(rows):
                data['items'] = sort_items(kept)
                data['count'] = len(kept)
                data['generated_at'] = iso_z(now)
                _dump_json(path, data)
                rows = kept
            empty = len(rows) == 0
            old = False
            try:
                month_dt = dt.datetime.strptime(month + '-01', '%Y-%m-%d')
                # file older than 180 days if month start is before cutoff
                old = month_dt < cutoff.replace(day=1)
            except Exception:
                old = False
            if empty and old:
                try:
                    os.remove(path)
                    print('删除过期空归档 %s' % fn)
                except Exception:
                    pass
    return written


def main():
    base_dir = os.path.dirname(os.path.abspath(__file__))
    out_dir = os.path.join(base_dir, 'data')
    archive_dir = os.path.join(out_dir, 'archive')
    os.makedirs(archive_dir, exist_ok=True)
    latest_path = os.path.join(out_dir, 'latest.json')
    timeline_path = os.path.join(out_dir, 'timeline.json')

    prev_latest = _load_json(latest_path, {})
    prev_timeline = _load_json(timeline_path, {})
    prev_items = []
    # latest.json is the primary translation cache, then timeline/archive fill gaps.
    prev_items.extend(prev_latest.get('items') or [])
    prev_items.extend(prev_timeline.get('items') or [])
    prev_items.extend(load_archive(archive_dir))
    prev_index = index_by_id(prev_items)
    previous_ids = set(prev_index.keys())

    fresh, errors, ok_sources = [], [], []
    print('开始抓取 %d 个源（每源 %ds 超时，失败隔离）' % (len(FEEDS), FETCH_TIMEOUT))
    with ThreadPoolExecutor(max_workers=WORKERS) as pool:
        futs = {pool.submit(fetch_one, feed): feed for feed in FEEDS}
        results = []
        for fut in as_completed(futs):
            try:
                results.append(fut.result())
            except Exception as e:
                feed = futs[fut]
                results.append({
                    'ok': False, 'id': feed[0], 'name': feed[1], 'domain': feed[4],
                    'url': feed[2], 'items': [], 'elapsed': 0,
                    'error': '%s: %s' % (feed[1], str(e)[:100]), 'via': feed[2],
                })
    # stable log order
    order = {feed[0]: i for i, feed in enumerate(FEEDS)}
    results.sort(key=lambda r: order.get(r.get('id'), 999))
    sources_meta = build_sources_meta(results)
    for r in results:
        if r['ok']:
            fresh.extend(r['items'])
            ok_sources.append((r['name'], len(r['items'])))
            print('%-24s %3d 条  %.1fs' % (r['name'], len(r['items']), r['elapsed']))
        else:
            errors.append(r['error'])
            print('%-24s 失败      %.1fs  %s' % (r['name'], r['elapsed'], (r['error'] or '')[:80]))

    now = utcnow()
    alive = merge_collected(fresh, prev_items, now, prev_index=prev_index)
    latest_items = select_latest_items(alive, now)

    # Translate displayed items first: newest/highest-priority untranslated, never re-bill cache.
    pending = []
    for it in latest_items:
        prev = prev_index.get(it['id']) or {}
        if is_translated(it) or is_translated(prev) or it.get('ai_enriched') or prev.get('ai_enriched'):
            if is_translated(prev) and not is_translated(it):
                for k in ('title_zh', 'summary_zh', 'ai_analysis', 'financial_impact'):
                    if prev.get(k):
                        it[k] = prev[k]
            if prev.get('ai_enriched'):
                it['ai_enriched'] = True
            continue
        pending.append(it)
        if len(pending) >= AI_TRANSLATE_CAP:
            break
    apply_ai(pending, pending[:AI_ANALYSIS_CAP])

    # permanent timeline: never auto-delete
    timeline_map = {}
    for it in (prev_timeline.get('items') or []):
        raw = dict(it)
        prev = prev_index.get(it.get('id')) or it
        stamp_observation(raw, prev, now, observed=False)
        enriched = enrich_item(raw, prev=prev)
        if enriched.get('retention') == 'permanent' or it.get('retention') == 'permanent':
            enriched['retention'] = 'permanent'
            enriched['expires_at'] = None
            timeline_map[enriched['id']] = enriched
    for it in alive:
        if it.get('retention') == 'permanent':
            timeline_map[it['id']] = it
    timeline_items = sort_items(list(timeline_map.values()))

    archive_items = [it for it in alive if it.get('retention') != 'permanent']

    latest_payload = {
        'generated_at': iso_z(now),
        'count': len(latest_items),
        'fresh': len(fresh),
        'ok_sources': len(ok_sources),
        'errors': errors,
        'sources_meta': sources_meta,
        'items': latest_items,
    }
    timeline_payload = {
        'generated_at': iso_z(now),
        'count': len(timeline_items),
        'items': timeline_items,
    }
    _dump_json(latest_path, latest_payload)
    _dump_json(timeline_path, timeline_payload)
    write_archive(archive_dir, archive_items, now)

    try:
        import opportunities
        opp_payload, opp_status = opportunities.generate_opportunities(out_dir)
        sources_meta = build_sources_meta(results, extra_meta=opp_status)
        latest_payload['sources_meta'] = sources_meta
        _dump_json(latest_path, latest_payload)
    except Exception as e:
        print('Opportunities pipeline isolated failure: %s' % str(e)[:160])
        traceback.print_exc()

    print('=' * 56)
    print('本次抓取 %d 条，48h 窗口 %d 条；永久时间线 %d 条；成功源 %d/%d，失败 %d；sources_meta %d' % (
        len(fresh), len(latest_items), len(timeline_items),
        len(ok_sources), len(FEEDS), len(errors), len(sources_meta)))
    print('写入 %s' % latest_path)
    print('写入 %s' % timeline_path)
    print('写入 %s' % archive_dir)
    print('写入 %s' % os.path.join(out_dir, 'opportunities.json'))
    return 0


if __name__ == '__main__':
    try:
        sys.exit(main())
    except Exception:
        traceback.print_exc()
        sys.exit(1)
