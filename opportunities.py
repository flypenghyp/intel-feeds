# -*- coding: utf-8 -*-
"""AI 创业机会流水线：VC 信号 + 社区项目 + 机会卡片。"""
from __future__ import print_function

import datetime as dt
import json
import os
import re
import time
import urllib.request
import xml.etree.ElementTree as ET
from concurrent.futures import ThreadPoolExecutor, as_completed

import fetch_feeds as ff

OPP_LOOKBACK_HOURS = 24 * 90
VC_CAP = 40
PROJECT_CAP = 60

# Working feeds only after live checks. Failed candidates stay listed so
# sources_meta / sources_status can record the error.
VC_SOURCES = [
    ('opp_tc_ai', 'TechCrunch AI',
     'https://techcrunch.com/category/artificial-intelligence/feed/',
     'https://techcrunch.com', ()),
    ('opp_tc_venture', 'TechCrunch Venture',
     'https://techcrunch.com/category/venture/feed/',
     'https://techcrunch.com', ()),
    ('opp_crunchbase', 'Crunchbase News',
     'https://news.crunchbase.com/feed/',
     'https://news.crunchbase.com', ()),
    ('opp_vb_ai', 'VentureBeat AI',
     'https://venturebeat.com/category/ai/feed/',
     'https://venturebeat.com',
     ('https://feeds.feedburner.com/venturebeat/SZYF',
      'https://venturebeat.com/feed/')),
    ('opp_a16z', 'a16z',
     'https://a16z.com/feed/',
     'https://a16z.com',
     ('https://a16z.com/feed.xml',)),
    ('opp_yc', 'Y Combinator',
     'https://www.ycombinator.com/blog/rss/',
     'https://www.ycombinator.com', ()),
    ('opp_sequoia', 'Sequoia Capital',
     'https://www.sequoiacap.com/feed/',
     'https://www.sequoiacap.com',
     ('https://medium.com/feed/sequoia-capital',)),
]

COMMUNITY_SOURCES = [
    ('opp_hn', 'Hacker News Show HN',
     'https://hn.algolia.com/api/v1/search_by_date?tags=show_hn&query=AI&hitsPerPage=25',
     'https://news.ycombinator.com'),
    ('opp_github', 'GitHub Rising AI Repos',
     'https://api.github.com/search/repositories',
     'https://github.com'),
    ('opp_hf', 'Hugging Face Daily Papers',
     'https://huggingface.co/api/daily_papers',
     'https://huggingface.co'),
    ('opp_ph', 'Product Hunt',
     'https://www.producthunt.com/feed',
     'https://www.producthunt.com'),
]

INVESTORS = (
    ('a16z', ('a16z', 'andreessen', 'horowitz')),
    ('Sequoia', ('sequoia',)),
    ('Y Combinator', ('y combinator', 'ycombinator', ' yc ')),
    ('Accel', ('accel',)),
    ('Lightspeed', ('lightspeed',)),
    ('Benchmark', ('benchmark',)),
    ('Founders Fund', ('founders fund',)),
    ('Greylock', ('greylock',)),
    ('Index Ventures', ('index ventures',)),
    ('General Catalyst', ('general catalyst',)),
    ('Kleiner Perkins', ('kleiner',)),
    ('Thrive', ('thrive capital', 'thrive')),
    ('SoftBank', ('softbank',)),
    ('Tiger Global', ('tiger global',)),
    ('Coatue', ('coatue',)),
    ('Insight Partners', ('insight partners',)),
)

TRACKS = (
    ('AI Security', ('security', 'cyber', 'fraud', 'safety', 'red team', 'jailbreak')),
    ('Agent Infra', ('agent', 'mcp', 'workflow', 'orchestr', 'autonomous')),
    ('DevTools', ('developer', 'devtools', 'sdk', 'api', 'coding', 'github', 'open source')),
    ('Vertical SaaS', ('health', 'legal', 'finance', 'sales', 'customer', 'enterprise', 'saas')),
    ('Multimodal Hardware', ('robot', 'hardware', 'chip', 'gpu', 'device', 'vision', 'multimodal')),
    ('Foundation Models', ('model', 'llm', 'foundation', 'inference', 'training')),
)

AMOUNT_RE = re.compile(
    r'(\$\s?\d+(?:\.\d+)?\s?(?:billion|million|bn|m|b)\b|\d+(?:\.\d+)?\s?(?:billion|million)\s+dollars)',
    re.I,
)
STAGE_RE = re.compile(
    r'\b(pre-seed|seed|series\s+[a-f]|growth|late[- ]stage|ipo)\b',
    re.I,
)


def quarter_label(now=None):
    now = now or ff.utcnow()
    return '%d Q%d' % (now.year, (now.month - 1) // 3 + 1)


def _status_row(source_id, name, url, homepage, ok, count, error):
    return {
        'id': source_id,
        'name': name,
        'domain': 'ai',
        'url': url,
        'homepage': homepage,
        'status': 'ok' if ok else 'error',
        'count': count if ok else 0,
        'error': '' if ok else (error or 'unknown error')[:120],
    }


def _parse_rss_items(raw, lookback_hours=OPP_LOOKBACK_HOURS, cap=20):
    root = ET.fromstring(raw)
    now = ff.utcnow()
    out = []
    for el in root.iter():
        tag = el.tag.split('}')[-1].lower()
        if tag not in ('item', 'entry'):
            continue
        title = ff._clean(ff._text(el, ('title',)), 220)
        if not title or len(title) < 6:
            continue
        d = ff._parse_date(ff._text(el, ('pubdate', 'published', 'updated', 'date')))
        if d and not ff._age_ok(d, now, lookback_hours):
            continue
        out.append({
            'title': title,
            'url': ff._link(el),
            'summary': ff._clean(ff._text(el, ('description', 'summary', 'content', 'encoded')), 420),
            'published_at': ff.iso_z(d) if d else '',
        })
        if len(out) >= cap:
            break
    return out


def fetch_vc_source(spec):
    key, name, url, homepage, fallbacks = spec
    urls = (url,) + tuple(fallbacks or ())
    last_err = None
    t0 = time.time()
    for i, candidate in enumerate(urls):
        try:
            raw, ctype, code = ff._http_get(candidate, timeout=ff.FETCH_TIMEOUT)
            if not raw:
                raise RuntimeError('empty body HTTP %s' % code)
            if ff._looks_like_html(raw, ctype):
                raise RuntimeError('HTML response instead of feed')
            items = _parse_rss_items(raw)
            if not items and i < len(urls) - 1:
                raise RuntimeError('no usable items, trying fallback')
            return {
                'ok': True, 'id': key, 'name': name, 'url': url, 'homepage': homepage,
                'items': items, 'elapsed': time.time() - t0, 'error': None, 'via': candidate,
            }
        except Exception as e:
            last_err = e
            continue
    return {
        'ok': False, 'id': key, 'name': name, 'url': url, 'homepage': homepage,
        'items': [], 'elapsed': time.time() - t0,
        'error': str(last_err)[:120] if last_err else 'unknown',
        'via': url,
    }


def _investor_tags(text):
    low = ' %s ' % (text or '').lower()
    tags = []
    for label, needles in INVESTORS:
        if any(n in low for n in needles):
            tags.append(label)
    return tags


def _track_for(text):
    low = ' %s ' % (text or '').lower()
    for track, needles in TRACKS:
        if any(n in low for n in needles):
            return track
    return 'Vertical SaaS'


def _funding_bits(text):
    amount = ''
    stage = ''
    m = AMOUNT_RE.search(text or '')
    if m:
        amount = re.sub(r'\s+', ' ', m.group(1)).strip()
    s = STAGE_RE.search(text or '')
    if s:
        stage = s.group(1).title().replace('  ', ' ')
    return stage, amount


def build_vc_signals(results, prev_signals):
    prev = { (it.get('url') or it.get('title')): it for it in (prev_signals or []) }
    signals = []
    for r in results:
        if not r.get('ok'):
            continue
        for it in r.get('items') or []:
            blob = '%s %s' % (it.get('title') or '', it.get('summary') or '')
            stage, amount = _funding_bits(blob)
            cached = prev.get(it.get('url') or it.get('title')) or {}
            row = {
                'investor_tags': _investor_tags(blob + ' ' + (r.get('name') or '')),
                'title': it.get('title') or '',
                'title_zh': cached.get('title_zh') or '',
                'summary': it.get('summary') or '',
                'summary_zh': cached.get('summary_zh') or '',
                'track': _track_for(blob),
                'funding_stage': stage,
                'funding_amount': amount,
                'source': r.get('name'),
                'url': it.get('url') or '',
                'published_at': it.get('published_at') or '',
            }
            if not row['investor_tags'] and r.get('id') in ('opp_sequoia', 'opp_a16z', 'opp_yc'):
                row['investor_tags'] = [{
                    'opp_sequoia': 'Sequoia',
                    'opp_a16z': 'a16z',
                    'opp_yc': 'Y Combinator',
                }[r.get('id')]]
            signals.append(row)
    signals.sort(key=lambda x: x.get('published_at') or '', reverse=True)
    # Prefer funding / investor-tagged items, then recency.
    signals.sort(key=lambda x: (
        1 if x.get('funding_amount') or x.get('funding_stage') else 0,
        1 if x.get('investor_tags') else 0,
        x.get('published_at') or '',
    ), reverse=True)
    return signals[:VC_CAP]


def fetch_hn():
    key, name, url, homepage = COMMUNITY_SOURCES[0]
    t0 = time.time()
    try:
        raw, ctype, code = ff._http_get(url, timeout=ff.FETCH_TIMEOUT)
        data = json.loads(raw.decode('utf-8', 'replace'))
        hits = list(data.get('hits') or [])
        # Fill with higher-point recent Show HN posts when the AI query is thin.
        try:
            raw2, _, _ = ff._http_get(
                'https://hn.algolia.com/api/v1/search?tags=show_hn&numericFilters=points>=15&hitsPerPage=25',
                timeout=ff.FETCH_TIMEOUT,
            )
            hits.extend((json.loads(raw2.decode('utf-8', 'replace')).get('hits') or []))
        except Exception:
            pass
        seen = set()
        items = []
        for hit in hits:
            oid = hit.get('objectID') or hit.get('story_id')
            if not oid or oid in seen:
                continue
            seen.add(oid)
            title = ff._clean(hit.get('title') or '', 220)
            url = hit.get('url') or ('https://news.ycombinator.com/item?id=%s' % oid)
            tags = hit.get('_tags') or []
            if not title or '/vote?' in url:
                continue
            if tags and 'show_hn' not in tags and 'story' not in tags:
                continue
            points = int(hit.get('points') or 0)
            items.append({
                'name': title.replace('Show HN:', '').replace('Show HN', '').strip() or title,
                'platform': 'Hacker News',
                'description': ff._clean(hit.get('story_text') or title, 420),
                'metric': points,
                'metric_label': 'points',
                'url': url,
                'published_at': ((hit.get('created_at') or '')[:19] + 'Z') if hit.get('created_at') else '',
                'tags': ['show_hn', 'ai'],
            })
        # Keep recent Show HN AI posts first, then fill with higher-point Show HN.
        items = items[:25]
        return {
            'ok': True, 'id': key, 'name': name, 'url': url, 'homepage': homepage,
            'items': items, 'elapsed': time.time() - t0, 'error': None,
        }
    except Exception as e:
        return {
            'ok': False, 'id': key, 'name': name, 'url': url, 'homepage': homepage,
            'items': [], 'elapsed': time.time() - t0, 'error': str(e)[:120],
        }


def fetch_github():
    key, name, url, homepage = COMMUNITY_SOURCES[1]
    t0 = time.time()
    since = (ff.utcnow() - dt.timedelta(days=30)).strftime('%Y-%m-%d')
    query = 'https://api.github.com/search/repositories?q=topic:ai+created:>%s&sort=stars&order=desc&per_page=20' % since
    try:
        raw, ctype, code = ff._http_get(query, timeout=ff.FETCH_TIMEOUT, extra_headers={
            'Accept': 'application/vnd.github+json',
            'User-Agent': 'intel-feeds-bot',
        })
        data = json.loads(raw.decode('utf-8', 'replace'))
        items = []
        for repo in data.get('items') or []:
            items.append({
                'name': repo.get('full_name') or repo.get('name'),
                'platform': 'GitHub',
                'description': ff._clean(repo.get('description') or '', 420),
                'metric': int(repo.get('stargazers_count') or 0),
                'metric_label': 'stars',
                'url': repo.get('html_url') or '',
                'published_at': (repo.get('created_at') or '').replace('.000Z', 'Z'),
                'tags': list(repo.get('topics') or [])[:8],
            })
        return {
            'ok': True, 'id': key, 'name': name, 'url': query, 'homepage': homepage,
            'items': items, 'elapsed': time.time() - t0, 'error': None,
        }
    except Exception as e:
        return {
            'ok': False, 'id': key, 'name': name, 'url': query, 'homepage': homepage,
            'items': [], 'elapsed': time.time() - t0, 'error': str(e)[:120],
        }


def fetch_hf():
    key, name, url, homepage = COMMUNITY_SOURCES[2]
    t0 = time.time()
    try:
        raw, ctype, code = ff._http_get(url, timeout=ff.FETCH_TIMEOUT)
        data = json.loads(raw.decode('utf-8', 'replace'))
        items = []
        for row in data[:15]:
            paper = row.get('paper') or {}
            pid = paper.get('id') or ''
            title = row.get('title') or paper.get('title') or pid
            items.append({
                'name': title,
                'platform': 'Hugging Face',
                'description': ff._clean(row.get('summary') or paper.get('summary') or '', 420),
                'metric': int(paper.get('upvotes') or 0),
                'metric_label': 'upvotes',
                'url': 'https://huggingface.co/papers/%s' % pid if pid else 'https://huggingface.co/papers',
                'published_at': (row.get('publishedAt') or paper.get('publishedAt') or '')[:19] + 'Z',
                'tags': ['paper', 'ai'],
            })
        return {
            'ok': True, 'id': key, 'name': name, 'url': url, 'homepage': homepage,
            'items': items, 'elapsed': time.time() - t0, 'error': None,
        }
    except Exception as e:
        return {
            'ok': False, 'id': key, 'name': name, 'url': url, 'homepage': homepage,
            'items': [], 'elapsed': time.time() - t0, 'error': str(e)[:120],
        }


def fetch_ph():
    key, name, url, homepage = COMMUNITY_SOURCES[3]
    t0 = time.time()
    try:
        raw, ctype, code = ff._http_get(url, timeout=ff.FETCH_TIMEOUT)
        if ff._looks_like_html(raw, ctype):
            raise RuntimeError('HTML response instead of feed')
        parsed = _parse_rss_items(raw, lookback_hours=24 * 14, cap=20)
        items = []
        for it in parsed:
            items.append({
                'name': it.get('title'),
                'platform': 'Product Hunt',
                'description': it.get('summary') or it.get('title'),
                'metric': 0,
                'metric_label': 'featured',
                'url': it.get('url') or '',
                'published_at': it.get('published_at') or '',
                'tags': ['producthunt'],
            })
        return {
            'ok': True, 'id': key, 'name': name, 'url': url, 'homepage': homepage,
            'items': items, 'elapsed': time.time() - t0, 'error': None,
        }
    except Exception as e:
        return {
            'ok': False, 'id': key, 'name': name, 'url': url, 'homepage': homepage,
            'items': [], 'elapsed': time.time() - t0, 'error': str(e)[:120],
        }


def fetch_community():
    jobs = (fetch_hn, fetch_github, fetch_hf, fetch_ph)
    results = []
    with ThreadPoolExecutor(max_workers=4) as pool:
        futs = [pool.submit(fn) for fn in jobs]
        for fut in as_completed(futs):
            try:
                results.append(fut.result())
            except Exception as e:
                results.append({
                    'ok': False, 'id': 'opp_unknown', 'name': 'community',
                    'url': '', 'homepage': '', 'items': [], 'elapsed': 0,
                    'error': str(e)[:120],
                })
    order = {spec[0]: i for i, spec in enumerate(COMMUNITY_SOURCES)}
    results.sort(key=lambda r: order.get(r.get('id'), 99))
    return results


def fetch_vc():
    results = []
    with ThreadPoolExecutor(max_workers=6) as pool:
        futs = {pool.submit(fetch_vc_source, spec): spec for spec in VC_SOURCES}
        for fut in as_completed(futs):
            spec = futs[fut]
            try:
                results.append(fut.result())
            except Exception as e:
                results.append({
                    'ok': False, 'id': spec[0], 'name': spec[1], 'url': spec[2],
                    'homepage': spec[3], 'items': [], 'elapsed': 0, 'error': str(e)[:120],
                })
    order = {spec[0]: i for i, spec in enumerate(VC_SOURCES)}
    results.sort(key=lambda r: order.get(r.get('id'), 99))
    return results


def build_community_projects(results, prev_projects):
    prev = {(it.get('url') or it.get('name')): it for it in (prev_projects or [])}
    projects = []
    per_platform = {
        'Hacker News': 15,
        'GitHub': 15,
        'Hugging Face': 15,
        'Product Hunt': 15,
    }
    for r in results:
        if not r.get('ok'):
            continue
        rows = []
        for it in r.get('items') or []:
            cached = prev.get(it.get('url') or it.get('name')) or {}
            row = dict(it)
            row['description_zh'] = cached.get('description_zh') or ''
            rows.append(row)
        rows.sort(key=lambda x: (x.get('metric') or 0, x.get('published_at') or ''), reverse=True)
        platform = (rows[0].get('platform') if rows else '')
        cap = per_platform.get(platform, 15)
        projects.extend(rows[:cap])
    return projects[:PROJECT_CAP]


def _related_urls(vc_signals, projects, track, limit=4):
    urls = []
    for it in vc_signals:
        if it.get('track') == track and it.get('url'):
            urls.append({'label': it.get('title') or it.get('source'), 'url': it['url']})
        if len(urls) >= 2:
            break
    for it in projects:
        blob = '%s %s %s' % (it.get('name') or '', it.get('description') or '', ' '.join(it.get('tags') or []))
        if _track_for(blob) == track and it.get('url'):
            urls.append({'label': it.get('name') or it.get('platform'), 'url': it['url']})
        if len(urls) >= limit:
            break
    if len(urls) < 2:
        for it in (vc_signals + projects):
            url = it.get('url')
            if url and url not in [u['url'] for u in urls]:
                urls.append({'label': it.get('title') or it.get('name') or 'source', 'url': url})
            if len(urls) >= limit:
                break
    return urls[:limit]


def fallback_opportunities(vc_signals, projects):
    tracks = []
    for track, _needles in TRACKS:
        tracks.append(track)
    cards = []
    for idx, track in enumerate(tracks[:8]):
        related_vc = [v for v in vc_signals if v.get('track') == track][:3]
        related_proj = [p for p in projects if _track_for('%s %s' % (p.get('name'), p.get('description'))) == track][:3]
        if not related_vc and not related_proj:
            related_vc = vc_signals[idx:idx + 1]
            related_proj = projects[idx:idx + 1]
        vc_backing = []
        for v in related_vc:
            tags = ', '.join(v.get('investor_tags') or []) or v.get('source')
            bit = v.get('title') or ''
            if v.get('funding_amount'):
                bit += ' (%s)' % v['funding_amount']
            vc_backing.append('%s: %s' % (tags, bit))
        community_signal = []
        for p in related_proj:
            community_signal.append('%s · %s %s' % (
                p.get('platform'), p.get('name'),
                ('%s %s' % (p.get('metric'), p.get('metric_label'))) if p.get('metric') else '',
            ))
        title_en = '%s opportunity from live VC and community signals' % track
        cards.append({
            'id': 'opp-%s-%d' % (re.sub(r'[^a-z0-9]+', '-', track.lower()).strip('-'), idx + 1),
            'title_zh': '%s：基于本轮真实融资与社区项目的创业切口' % track,
            'title_en': title_en,
            'track': track,
            'confidence': 'high' if related_vc and related_proj else 'medium',
            'vc_backing': '；'.join(vc_backing) or '本轮公开 VC 源尚未给出该赛道的明确融资标题，先跟踪相邻交易。',
            'community_signal': '；'.join(community_signal) or '本轮社区源尚未给出该赛道的高热项目，先跟踪相邻仓库与论文。',
            'target_users_zh': '正在评估 %s 方向的独立开发者、早期团队与产业客户。' % track,
            'mvp_idea_zh': '用 2–4 周做出可演示的 %s 最小产品，先服务一个垂直场景并接入现有模型/数据接口。' % track,
            'risk_zh': '赛道拥挤、模型成本波动与大厂功能覆盖是主要风险，需用真实付费或留存验证需求。',
            'related_urls': _related_urls(related_vc or vc_signals, related_proj or projects, track),
        })
    return cards[:8]


def synthesize_opportunities(vc_signals, projects):
    api_key = os.environ.get('OPENAI_API_KEY') or ''
    fallback = fallback_opportunities(vc_signals, projects)
    if not api_key:
        print('Opportunities: 无 API key，使用规则合成卡片')
        return fallback
    allowed = {}
    for it in vc_signals:
        if it.get('url'):
            allowed[it['url']] = it.get('title') or it.get('source')
    for it in projects:
        if it.get('url'):
            allowed[it['url']] = it.get('name') or it.get('platform')
    payload = {
        'vc_signals': [{
            'title': v.get('title'), 'summary': v.get('summary'), 'track': v.get('track'),
            'investor_tags': v.get('investor_tags'), 'funding_stage': v.get('funding_stage'),
            'funding_amount': v.get('funding_amount'), 'url': v.get('url'),
        } for v in vc_signals[:20]],
        'community_projects': [{
            'name': p.get('name'), 'platform': p.get('platform'),
            'description': p.get('description'), 'metric': p.get('metric'),
            'url': p.get('url'), 'tags': p.get('tags'),
        } for p in projects[:25]],
    }
    body = {
        'model': os.environ.get('AI_MODEL') or 'deepseek-chat',
        'temperature': 0.3,
        'response_format': {'type': 'json_object'},
        'messages': [
            {'role': 'system', 'content': (
                'You are an AI startup analyst. Return JSON {"opportunities":[...]} with 6 to 8 cards. '
                'Each card must have id, title_zh, title_en, track, confidence (high|medium), '
                'vc_backing, community_signal, target_users_zh, mvp_idea_zh, risk_zh, '
                'related_urls (array of {label,url}). related_urls MUST use only URLs from the input. '
                'title_zh, vc_backing, community_signal, target_users_zh, mvp_idea_zh, risk_zh must be Simplified Chinese.'
            )},
            {'role': 'user', 'content': json.dumps(payload, ensure_ascii=False)},
        ],
    }
    base = (os.environ.get('OPENAI_BASE_URL') or 'https://api.openai.com/v1').rstrip('/')
    req = urllib.request.Request(
        base + '/chat/completions',
        data=json.dumps(body).encode('utf-8'),
        headers={
            'Authorization': 'Bearer ' + api_key,
            'Content-Type': 'application/json',
            'User-Agent': ff.UA,
        },
        method='POST',
    )
    try:
        with urllib.request.urlopen(req, timeout=ff.AI_TIMEOUT) as r:
            raw = json.loads(r.read().decode('utf-8', 'replace'))
        content = (((raw.get('choices') or [{}])[0].get('message') or {}).get('content')) or '{}'
        text = content.strip()
        if text.startswith('```'):
            text = re.sub(r'^```(?:json)?\s*', '', text)
            text = re.sub(r'\s*```$', '', text)
        obj = json.loads(text or '{}')
        rows = obj.get('opportunities') if isinstance(obj, dict) else obj
        cards = []
        if isinstance(rows, list):
            for i, row in enumerate(rows):
                if not isinstance(row, dict):
                    continue
                related = []
                for rel in row.get('related_urls') or []:
                    url = (rel or {}).get('url') if isinstance(rel, dict) else None
                    if url in allowed:
                        related.append({'label': (rel.get('label') or allowed[url]), 'url': url})
                if not related:
                    related = fallback[i]['related_urls'] if i < len(fallback) else []
                cards.append({
                    'id': row.get('id') or ('opp-%d' % (i + 1)),
                    'title_zh': ff._clean(row.get('title_zh') or fallback[min(i, len(fallback) - 1)]['title_zh'], 80),
                    'title_en': ff._clean(row.get('title_en') or '', 120),
                    'track': row.get('track') or 'DevTools',
                    'confidence': row.get('confidence') if row.get('confidence') in ('high', 'medium') else 'medium',
                    'vc_backing': ff._clean(row.get('vc_backing') or '', 280),
                    'community_signal': ff._clean(row.get('community_signal') or '', 280),
                    'target_users_zh': ff._clean(row.get('target_users_zh') or '', 180),
                    'mvp_idea_zh': ff._clean(row.get('mvp_idea_zh') or '', 220),
                    'risk_zh': ff._clean(row.get('risk_zh') or '', 180),
                    'related_urls': related,
                })
        if 6 <= len(cards) <= 8:
            print('Opportunities: DeepSeek 合成 %d 张卡片' % len(cards))
            return cards
        print('Opportunities: DeepSeek 返回卡片数不足，改用规则合成')
        return fallback
    except Exception as e:
        print('Opportunities: DeepSeek 合成失败，改用规则合成: %s' % str(e)[:160])
        return fallback


def translate_opportunity_fields(vc_signals, projects):
    api_key = os.environ.get('OPENAI_API_KEY') or ''
    if not api_key:
        for v in vc_signals:
            v['title_zh'] = v.get('title_zh') or v.get('title') or ''
            v['summary_zh'] = v.get('summary_zh') or v.get('summary') or ''
        for p in projects:
            p['description_zh'] = p.get('description_zh') or p.get('description') or ''
        return
    pending = []
    for v in vc_signals:
        if not v.get('title_zh') or v.get('title_zh') == v.get('title'):
            pending.append(('vc', v))
    for p in projects:
        if not p.get('description_zh') or p.get('description_zh') == p.get('description'):
            pending.append(('proj', p))
    pending = pending[:50]
    if not pending:
        return
    batch = []
    for kind, item in pending:
        if kind == 'vc':
            batch.append({
                'id': item.get('url') or item.get('title'),
                'title': item.get('title'),
                'summary': item.get('summary'),
            })
        else:
            batch.append({
                'id': item.get('url') or item.get('name'),
                'title': item.get('name'),
                'summary': item.get('description'),
            })
    # Reuse the collector translator in chunks of 25.
    translated = {}
    for i in range(0, len(batch), 25):
        translated.update(ff.call_llm(batch[i:i + 25], mode='translate'))
    for kind, item in pending:
        key = item.get('url') or item.get('title') or item.get('name')
        row = translated.get(key) or {}
        if kind == 'vc':
            if row.get('title_zh'):
                item['title_zh'] = ff._clean(row.get('title_zh'), 220)
            if row.get('summary_zh'):
                item['summary_zh'] = ff._clean(row.get('summary_zh'), 420)
            item['title_zh'] = item.get('title_zh') or item.get('title') or ''
            item['summary_zh'] = item.get('summary_zh') or item.get('summary') or ''
        else:
            if row.get('summary_zh') or row.get('title_zh'):
                item['description_zh'] = ff._clean(row.get('summary_zh') or row.get('title_zh'), 420)
            item['description_zh'] = item.get('description_zh') or item.get('description') or ''


def generate_opportunities(out_dir):
    path = os.path.join(out_dir, 'opportunities.json')
    prev = ff._load_json(path, {})
    print('开始抓取 AI 创业机会源')
    vc_results = fetch_vc()
    community_results = fetch_community()
    for r in vc_results + community_results:
        if r.get('ok'):
            print('%-24s %3d 条  %.1fs' % (r.get('name'), len(r.get('items') or []), r.get('elapsed') or 0))
        else:
            print('%-24s 失败      %.1fs  %s' % (r.get('name'), r.get('elapsed') or 0, (r.get('error') or '')[:80]))

    vc_signals = build_vc_signals(vc_results, prev.get('vc_signals') or [])
    projects = build_community_projects(community_results, prev.get('community_projects') or [])
    translate_opportunity_fields(vc_signals, projects)
    cards = synthesize_opportunities(vc_signals, projects)

    sources_status = []
    for r in vc_results + community_results:
        sources_status.append(_status_row(
            r.get('id'), r.get('name'), r.get('url'), r.get('homepage'),
            r.get('ok'), len(r.get('items') or []), r.get('error'),
        ))

    payload = {
        'generated_at': ff.iso_z(ff.utcnow()),
        'quarter': quarter_label(),
        'sources_status': sources_status,
        'vc_signals': vc_signals,
        'community_projects': projects,
        'opportunities': cards,
    }
    ff._dump_json(path, payload)
    print('写入 %s  vc=%d projects=%d cards=%d' % (path, len(vc_signals), len(projects), len(cards)))
    return payload, sources_status
