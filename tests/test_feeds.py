# -*- coding: utf-8 -*-
"""Offline behavioral tests for feed dates, undated recency, and latest.json balance.

These tests never open a network socket or call the DeepSeek/OpenAI APIs.
"""
from __future__ import print_function

import datetime as dt
import json
import os
import sys
import tempfile
import unittest
from collections import Counter

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

import fetch_feeds as ff


NOW = dt.datetime(2026, 12, 31, 2, 1, 15)


def _rss(items_xml):
    return (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<rss version="2.0"><channel><title>fixture</title>'
        + items_xml +
        '</channel></rss>'
    ).encode('utf-8')


def _item(title, url, date_xml='', desc='summary text for fixture item'):
    return (
        '<item><title>%s</title><link>%s</link>'
        '<description>%s</description>%s</item>'
        % (title, url, desc, date_xml)
    )


NIKKEI_RDF = b'''<?xml version="1.0" encoding="UTF-8"?>
<rdf:RDF xmlns="http://purl.org/rss/1.0/" xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#">
  <channel rdf:about="https://asia.nikkei.com/rss/feed/nar">
    <title>Nikkei Asia</title>
    <link>https://asia.nikkei.com/</link>
  </channel>
  <item rdf:about="https://asia.nikkei.com/politics/example-undated-story">
    <title>Japan holds up approval of new Chinese envoy</title>
    <link>https://asia.nikkei.com/politics/example-undated-story</link>
  </item>
</rdf:RDF>
'''

CISA_RSS = _rss(_item(
    'CISA Adds Two Known Exploited Vulnerabilities to Catalog',
    'https://www.cisa.gov/news-events/alerts/2026/12/30/cisa-adds-two-known-exploited-vulnerabilities-catalog',
    '<pubDate>Wed, 30 Dec 26 12:00:00 +0000</pubDate>',
))

POLITICO_RSS = _rss(_item(
    'Poll: Democratic voters have a long list of deal-breakers',
    'https://www.politico.com/news/2026/12/31/poll-democratic-voters-dealbreakers',
    '<pubDate>Thu, 31 Dec 2026 09:00:09 EST</pubDate>',
))

ATOM_UPDATED = b'''<?xml version="1.0" encoding="UTF-8"?>
<feed xmlns="http://www.w3.org/2005/Atom">
  <entry>
    <title>Atom headline with updated timestamp</title>
    <link href="https://example.com/atom-updated"/>
    <updated>2026-12-30T18:43:15Z</updated>
    <summary>atom summary</summary>
  </entry>
</feed>
'''

DC_DATE_RDF = b'''<?xml version="1.0" encoding="UTF-8"?>
<rdf:RDF xmlns="http://purl.org/rss/1.0/"
         xmlns:rdf="http://www.w3.org/1999/02/22-rdf-syntax-ns#"
         xmlns:dc="http://purl.org/dc/elements/1.1/">
  <item>
    <title>DW style item with dc:date</title>
    <link>https://example.com/dw-dc-date</link>
    <dc:date>2026-12-30T16:04:00Z</dc:date>
    <description>dc date summary</description>
  </item>
</rdf:RDF>
'''


def _raw_item(source, title, url, domain, published_at='', score=50):
    return {
        'source': source,
        'source_name': source,
        'title': title,
        'url': url,
        'summary': title,
        'published_at': published_at,
        'category_hint': domain,
        'score_hint': score,
        'domain': domain,
    }


class DateParsingTests(unittest.TestCase):
    def test_cisa_two_digit_year_pubdate(self):
        parsed = ff._parse_date('Wed, 30 Dec 26 12:00:00 +0000')
        self.assertEqual(parsed, dt.datetime(2026, 12, 30, 12, 0, 0))
        items = ff.parse_rss(CISA_RSS, 'gh_cisa_adv', 'CISA Advisories', 78, 'cyber')
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0]['published_at'], '2026-12-30T12:00:00Z')

    def test_politico_named_timezone_pubdate(self):
        parsed = ff._parse_date('Thu, 31 Dec 2026 09:00:09 EST')
        self.assertEqual(parsed, dt.datetime(2026, 12, 31, 14, 0, 9))
        items = ff.parse_rss(POLITICO_RSS, 'gh_politico', 'Politico', 46, 'trade')
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0]['published_at'], '2026-12-31T14:00:09Z')

    def test_atom_updated_and_dc_date(self):
        atom = ff.parse_rss(ATOM_UPDATED, 'gh_verge', 'The Verge', 46, 'ai')
        self.assertEqual(atom[0]['published_at'], '2026-12-30T18:43:15Z')
        rdf = ff.parse_rss(DC_DATE_RDF, 'gh_dw', 'DW World', 46, 'trade')
        self.assertEqual(rdf[0]['published_at'], '2026-12-30T16:04:00Z')

    def test_nikkei_rdf_is_genuinely_undated(self):
        items = ff.parse_rss(NIKKEI_RDF, 'gh_nikkei', 'Nikkei Asia', 52, 'trade')
        self.assertEqual(len(items), 1)
        self.assertEqual(items[0]['published_at'], '')
        self.assertNotIn('first_seen_at', items[0])


class UndatedFallbackTests(unittest.TestCase):
    def test_fresh_undated_item_gets_first_seen_not_published_at(self):
        fresh = ff.parse_rss(NIKKEI_RDF, 'gh_nikkei', 'Nikkei Asia', 52, 'trade')
        alive = ff.merge_collected(fresh, [], NOW)
        self.assertEqual(len(alive), 1)
        item = alive[0]
        self.assertEqual(item['published_at'], '')
        self.assertEqual(item['first_seen_at'], '2026-12-31T02:01:15Z')
        self.assertEqual(item['fetched_at'], item['first_seen_at'])
        latest = ff.select_latest_items(alive, NOW)
        self.assertEqual(len(latest), 1)
        self.assertEqual(latest[0]['source'], 'gh_nikkei')
        self.assertEqual(latest[0]['published_at'], '')

    def test_already_stored_undated_item_reobserved_appears_without_forged_published_at(self):
        stored = ff.enrich_item(_raw_item(
            'gh_nikkei',
            'Japan holds up approval of new Chinese envoy',
            'https://asia.nikkei.com/politics/example-undated-story',
            'trade',
            published_at='',
        ))
        stored['published_at'] = ''
        stored.pop('first_seen_at', None)
        stored.pop('fetched_at', None)
        fresh = ff.parse_rss(NIKKEI_RDF, 'gh_nikkei', 'Nikkei Asia', 52, 'trade')
        alive = ff.merge_collected(fresh, [stored], NOW)
        item = alive[0]
        self.assertEqual(item['id'], stored['id'])
        self.assertEqual(item['published_at'], '')
        self.assertEqual(item['first_seen_at'], ff.iso_z(NOW))
        latest = ff.select_latest_items(alive, NOW)
        self.assertEqual([it['id'] for it in latest], [stored['id']])

    def test_already_stored_recent_undated_with_first_seen_stays_in_window(self):
        stored = ff.enrich_item(_raw_item(
            'gh_cisa_adv',
            'CISA Adds Two Known Exploited Vulnerabilities to Catalog',
            'https://www.cisa.gov/news-events/alerts/2026/12/30/example',
            'cyber',
        ))
        stored['published_at'] = ''
        stored['first_seen_at'] = '2026-12-30T12:00:00Z'
        stored['fetched_at'] = stored['first_seen_at']
        stored['retention'] = '180d'
        alive = ff.merge_collected([], [stored], NOW)
        latest = ff.select_latest_items(alive, NOW)
        self.assertEqual(len(latest), 1)
        self.assertEqual(latest[0]['published_at'], '')
        self.assertEqual(latest[0]['first_seen_at'], '2026-12-30T12:00:00Z')

    def test_legacy_stored_undated_not_reobserved_is_not_promoted_as_new(self):
        stored = ff.enrich_item(_raw_item(
            'gh_politico',
            'Old politico analysis piece from earlier archive',
            'https://www.politico.com/news/2026/12/01/old-piece',
            'trade',
        ))
        stored['published_at'] = ''
        stored['first_seen_at'] = ''
        stored['fetched_at'] = ''
        alive = ff.merge_collected([], [stored], NOW)
        self.assertEqual(alive[0]['published_at'], '')
        self.assertEqual(alive[0].get('first_seen_at') or '', '')
        latest = ff.select_latest_items(alive, NOW)
        self.assertEqual(latest, [])

    def test_confirmed_published_at_is_never_forged_from_fetch_time(self):
        fresh = ff.parse_rss(NIKKEI_RDF, 'gh_nikkei', 'Nikkei Asia', 52, 'trade')
        alive = ff.merge_collected(fresh, [], NOW)
        item = alive[0]
        self.assertEqual(item['published_at'], '')
        self.assertTrue(item['first_seen_at'])
        self.assertNotEqual(item['published_at'], item['first_seen_at'])
        self.assertNotEqual(item['published_at'], item['fetched_at'])
        self.assertIsNone(ff.confirmed_published_at(item))
        self.assertEqual(ff.effective_time(item), NOW)


class StabilityTests(unittest.TestCase):
    def test_repeated_poll_does_not_refresh_old_undated_item(self):
        fresh = ff.parse_rss(NIKKEI_RDF, 'gh_nikkei', 'Nikkei Asia', 52, 'trade')
        first = ff.merge_collected(fresh, [], NOW)
        seen = first[0]['first_seen_at']
        later = NOW + dt.timedelta(minutes=30)
        second = ff.merge_collected(fresh, first, later)
        self.assertEqual(second[0]['first_seen_at'], seen)
        self.assertEqual(second[0]['fetched_at'], seen)
        self.assertEqual(second[0]['published_at'], '')
        aged = NOW + dt.timedelta(hours=49)
        third = ff.merge_collected(fresh, second, aged)
        self.assertEqual(third[0]['first_seen_at'], seen)
        latest = ff.select_latest_items(third, aged)
        self.assertEqual(latest, [])

    def test_old_undated_item_ages_out_of_latest_but_parsed_dates_still_win(self):
        undated = ff.merge_collected(
            ff.parse_rss(NIKKEI_RDF, 'gh_nikkei', 'Nikkei Asia', 52, 'trade'),
            [],
            NOW - dt.timedelta(hours=50),
        )
        dated = ff.merge_collected(
            ff.parse_rss(CISA_RSS, 'gh_cisa_adv', 'CISA Advisories', 78, 'cyber'),
            [],
            NOW,
        )
        latest = ff.select_latest_items(undated + dated, NOW)
        sources = {it['source'] for it in latest}
        self.assertIn('gh_cisa_adv', sources)
        self.assertNotIn('gh_nikkei', sources)
        self.assertEqual(dated[0]['published_at'], '2026-12-30T12:00:00Z')


class DomainBalanceTests(unittest.TestCase):
    def _bulk(self, domain, source, n, published_at, prefix):
        rows = []
        for i in range(n):
            item = ff.enrich_item(_raw_item(
                source,
                '%s headline number %d about markets' % (prefix, i),
                'https://example.com/%s/%d' % (prefix, i),
                domain,
                published_at=published_at,
            ))
            item['first_seen_at'] = published_at
            item['fetched_at'] = published_at
            rows.append(item)
        return rows

    def test_finance_cannot_starve_smaller_domains_and_cap_holds(self):
        now = NOW
        recent = '2026-12-31T01:00:00Z'
        items = []
        items.extend(self._bulk('finance', 'gh_investing', 800, recent, 'finance'))
        items.extend(self._bulk('ai', 'gh_verge', 15, recent, 'ai'))
        items.extend(self._bulk('tech', 'gh_ars', 15, recent, 'tech'))
        items.extend(self._bulk('supply', 'gh_gcaptain', 15, recent, 'supply'))
        items.extend(self._bulk('cyber', 'gh_cisa_adv', 15, recent, 'cyber'))
        selected = ff.select_latest_items(
            items, now, cap=200, hours=48, floor=12, ceiling=60)
        counts = Counter(it['domain'] for it in selected)
        self.assertLessEqual(len(selected), 200)
        self.assertEqual(len(selected), 200)
        self.assertGreaterEqual(counts['ai'], 12)
        self.assertGreaterEqual(counts['tech'], 12)
        self.assertGreaterEqual(counts['supply'], 12)
        self.assertGreaterEqual(counts['cyber'], 12)
        # Floor is reserved first; leftover slots may still go to finance, but
        # finance cannot consume the entire cap.
        self.assertLess(counts['finance'], 200)
        self.assertEqual(sum(counts[d] for d in ('ai', 'tech', 'supply', 'cyber')), 60)

    def test_default_cap_keeps_latest_payload_bounded(self):
        recent = '2026-12-31T01:00:00Z'
        items = self._bulk('finance', 'gh_yahoo', 1500, recent, 'yahoo')
        items.extend(self._bulk('ai', 'gh_techreview', 20, recent, 'airev'))
        selected = ff.select_latest_items(items, NOW)
        self.assertLessEqual(len(selected), ff.LATEST_CAP)
        self.assertEqual(len(selected), ff.LATEST_CAP)
        counts = Counter(it['domain'] for it in selected)
        self.assertGreaterEqual(counts['ai'], 20)
        self.assertLessEqual(counts['finance'], ff.LATEST_CAP - 20)


class RetentionAndCacheTests(unittest.TestCase):
    def test_translation_cache_is_preserved_by_item_id(self):
        fresh = ff.parse_rss(POLITICO_RSS, 'gh_politico', 'Politico', 46, 'trade')
        prev = ff.enrich_item(dict(fresh[0]))
        prev['title_zh'] = '民调显示民主党选民有一长串否决条件'
        prev['summary_zh'] = '已缓存的中文摘要'
        prev['ai_enriched'] = True
        prev['financial_impact'] = '缓存的金融影响说明'
        prev['first_seen_at'] = '2026-12-31T01:00:00Z'
        prev['fetched_at'] = prev['first_seen_at']
        alive = ff.merge_collected(fresh, [prev], NOW)
        item = alive[0]
        self.assertEqual(item['id'], prev['id'])
        self.assertEqual(item['title_zh'], prev['title_zh'])
        self.assertEqual(item['summary_zh'], prev['summary_zh'])
        self.assertEqual(item['financial_impact'], prev['financial_impact'])
        self.assertTrue(item['ai_enriched'])
        self.assertEqual(item['first_seen_at'], '2026-12-31T01:00:00Z')
        self.assertEqual(item['published_at'], '2026-12-31T14:00:09Z')

    def test_permanent_timeline_items_are_never_dropped(self):
        permanent = ff.enrich_item(_raw_item(
            'gh_cisa_kev',
            'CVE-2026-13403: Trellix HX Console SSRF actively exploited',
            'https://nvd.nist.gov/vuln/detail/CVE-2026-13403',
            'cyber',
            published_at='2026-06-01T00:00:00Z',
            score=90,
        ))
        permanent['retention'] = 'permanent'
        permanent['expires_at'] = None
        alive = ff.merge_collected([], [permanent], NOW)
        self.assertEqual(len(alive), 1)
        self.assertEqual(alive[0]['id'], permanent['id'])
        self.assertEqual(alive[0]['retention'], 'permanent')
        latest = ff.select_latest_items(alive, NOW)
        self.assertEqual(latest, [])

    def test_archive_keeps_180_day_items_and_drops_older_non_permanent(self):
        keep = ff.enrich_item(_raw_item(
            'gh_bbc',
            'Regional election briefing from the world desk',
            'https://www.bbc.com/news/world-keep',
            'military',
            published_at='2026-08-01T00:00:00Z',
        ))
        drop = ff.enrich_item(_raw_item(
            'gh_bbc',
            'Older world briefing that should expire from the archive',
            'https://www.bbc.com/news/world-drop',
            'military',
            published_at='2026-06-01T00:00:00Z',
        ))
        keep['retention'] = '180d'
        drop['retention'] = '180d'
        alive = ff.merge_collected([], [keep, drop], NOW)
        ids = {it['id'] for it in alive}
        self.assertIn(keep['id'], ids)
        self.assertNotIn(drop['id'], ids)
        with tempfile.TemporaryDirectory() as tmp:
            ff.write_archive(tmp, [it for it in alive if it.get('retention') != 'permanent'], NOW)
            written = []
            for fn in os.listdir(tmp):
                if fn.endswith('.json'):
                    with open(os.path.join(tmp, fn), encoding='utf-8') as f:
                        written.extend(json.load(f).get('items') or [])
            written_ids = {it['id'] for it in written}
            self.assertIn(keep['id'], written_ids)
            self.assertNotIn(drop['id'], written_ids)

    def test_undated_archive_expiry_uses_stable_first_seen_not_poll_time(self):
        item = ff.enrich_item(_raw_item(
            'gh_nikkei',
            'Archived Nikkei headline that should expire after 180 days',
            'https://asia.nikkei.com/politics/expired-undated',
            'trade',
        ))
        item['published_at'] = ''
        item['first_seen_at'] = '2026-06-01T00:00:00Z'
        item['fetched_at'] = item['first_seen_at']
        item['retention'] = '180d'
        alive = ff.merge_collected([], [item], NOW)
        self.assertEqual(alive, [])


if __name__ == '__main__':
    unittest.main()
