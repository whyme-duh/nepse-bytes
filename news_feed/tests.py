import json
from datetime import datetime, timedelta, timezone as dt_timezone
from unittest import mock
from django.core.cache import cache
from django.test import TestCase, override_settings
from google.genai.errors import APIError
import httpx
from rest_framework.test import APIClient
from django.utils import timezone
from .companies import fetch_sector, sync_companies
from .models import Company, NewsArticle
from . import tasks
from .tasks import (
    CRAWL_INTERVAL_MINUTES,
    CRAWL_LOCK_PREFIX,
    TARGET_SOURCES,
    ArticleCard,
    calculate_token_overlap,
    clean_text_tokens,
    crawl_source,
    extract_article_content,
    dispatch_news_crawls,
    fetch_source_news,
    find_existing_duplicate_story,
    normalize_publish_date,
)

LOCMEM_CACHE = {
    "default": {"BACKEND": "django.core.cache.backends.locmem.LocMemCache"}
}

def pause_all_models():
    for model in tasks.GEMINI_MODELS:
        tasks.pause_model(model, "test", 60)


class NepseBytesCoreTests(TestCase):
    def setUp(self):
        self.client = APIClient()
        self.article = NewsArticle.objects.create(
            original_url="https://example.com/news/1",
            publisher_name="ShareSansar",
            headline="Nepal Rastra Bank reduces interest rates by 1%",
            article_summary="The central bank has cut rates to boost the economy...",
            category="MACRO",
            key_takeaway="Rates drop 1%",
            impact_level="HIGH",
            published_date=timezone.now(),
        )

    # --- 1. Endpoint Tests ---
    def test_feed_endpoint_returns_200(self):
        response = self.client.get('/api/v1/news/feed/')
        self.assertEqual(response.status_code, 200)
        self.assertEqual(len(response.data['results']), 1)

    def test_featured_endpoint_returns_high_impact(self):
        response = self.client.get('/api/v1/news/featured/')
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.data[0]['impact_level'], 'HIGH')

    # --- 2. Deduplication Engine Tests ---
    def test_token_cleaning_and_overlap(self):
        tokens_a = clean_text_tokens("NRB reduces interest rates today!")
        tokens_b = clean_text_tokens("NRB interest rates reduced")
        overlap = calculate_token_overlap(tokens_a, tokens_b)
        self.assertAlmostEqual(overlap, 0.5) # Should share 'nrb', 'interest', 'rates'

    def test_duplicate_story_detection(self):
        # Slightly altered headline that means the same thing
        new_headline = "Nepal Rastra Bank cuts interest rates by 1 percent"
        self.assertEqual(find_existing_duplicate_story(new_headline), self.article)

    # --- 3. Serializer Contract Tests ---
    def test_related_sources_is_always_a_list(self):
        # Clients map over this directly, so null would crash them.
        response = self.client.get('/api/v1/news/feed/')
        self.assertEqual(response.data['results'][0]['related_sources'], [])

    def test_related_sources_exposes_merged_publishers(self):
        self.article.related_sources = [
            {"publisher": "Bizmandu", "url": "https://bizmandu.com/content/123.html"}
        ]
        self.article.save(update_fields=["related_sources"])

        response = self.client.get('/api/v1/news/feed/')
        sources = response.data['results'][0]['related_sources']
        self.assertEqual(len(sources), 1)
        self.assertEqual(sources[0]['publisher'], "Bizmandu")

    # --- 4. Publish Date Normalization Tests ---
    def test_naive_publish_date_becomes_aware(self):
        parsed = normalize_publish_date(datetime(2026, 10, 1, 9, 30))
        self.assertIsNotNone(parsed)
        self.assertTrue(timezone.is_aware(parsed))

    def test_iso_string_publish_date_is_parsed(self):
        parsed = normalize_publish_date("2026-10-01T09:30:00+05:45")
        self.assertIsNotNone(parsed)
        self.assertEqual(parsed.year, 2026)

    def test_implausible_publish_dates_are_rejected(self):
        # A far-future date would otherwise pin a story to the top of the feed.
        self.assertIsNone(normalize_publish_date(timezone.now() + timedelta(days=30)))
        self.assertIsNone(normalize_publish_date(datetime(1995, 1, 1)))
        self.assertIsNone(normalize_publish_date("not a date"))
        self.assertIsNone(normalize_publish_date(""))

    def test_feed_orders_by_publisher_date_not_scrape_time(self):
        # Scraped after self.article, but published earlier -> must sort below it.
        NewsArticle.objects.create(
            original_url="https://example.com/news/2",
            publisher_name="Bizmandu",
            headline="Older story scraped later",
            article_summary="An older story picked up in a later crawl...",
            category="NEPSE",
            key_takeaway="Older story",
            impact_level="LOW",
            published_date=timezone.now() - timedelta(days=3),
        )
        response = self.client.get('/api/v1/news/feed/')
        headlines = [item['headline'] for item in response.data['results']]
        self.assertEqual(headlines[0], self.article.headline)
        self.assertEqual(headlines[1], "Older story scraped later")


@override_settings(CACHES=LOCMEM_CACHE)
class CrawlRotationTests(TestCase):
    """The staggered ingest: one source per tick, no overlap, quota respected."""

    def setUp(self):
        cache.clear()

    def _dispatch_at(self, slot):
        """Runs the dispatcher with the clock parked inside a given slot."""
        moment = datetime.fromtimestamp(
            slot * CRAWL_INTERVAL_MINUTES * 60, tz=dt_timezone.utc
        )
        with mock.patch.object(tasks.timezone, "now", return_value=moment):
            with mock.patch.object(fetch_source_news, "delay") as delay:
                dispatch_news_crawls()
        return delay

    def test_rotation_covers_every_source(self):
        # One full cycle of slots must hand out all seven portals, once each.
        dispatched = []
        for slot in range(len(TARGET_SOURCES)):
            delay = self._dispatch_at(slot)
            delay.assert_called_once()
            dispatched.append(delay.call_args.args[0])

        self.assertEqual(sorted(dispatched), sorted(s["name"] for s in TARGET_SOURCES))

    def test_consecutive_slots_pick_different_sources(self):
        first = self._dispatch_at(100).call_args.args[0]
        second = self._dispatch_at(101).call_args.args[0]
        self.assertNotEqual(first, second)

    def test_same_slot_is_deterministic(self):
        # Beat firing twice inside one slot must not jump the rotation.
        self.assertEqual(
            self._dispatch_at(42).call_args.args[0],
            self._dispatch_at(42).call_args.args[0],
        )

    def test_dispatch_skipped_while_every_model_is_paused(self):
        pause_all_models()
        with mock.patch.object(fetch_source_news, "delay") as delay:
            result = dispatch_news_crawls()
        delay.assert_not_called()
        self.assertIn("skipped", result.lower())

    def test_overlapping_crawl_of_one_source_is_skipped(self):
        source_name = TARGET_SOURCES[0]["name"]
        # Simulate a crawl already in flight for this portal.
        cache.add(f"{CRAWL_LOCK_PREFIX}{source_name}", "1", timeout=60)

        with mock.patch.object(tasks, "crawl_source") as crawl:
            result = fetch_source_news(source_name)

        crawl.assert_not_called()
        self.assertIn("already running", result)

    def test_lock_is_released_after_a_crawl(self):
        source_name = TARGET_SOURCES[1]["name"]
        lock_key = f"{CRAWL_LOCK_PREFIX}{source_name}"

        with mock.patch.object(tasks, "crawl_source", return_value=(2, 1, False)):
            result = fetch_source_news(source_name)

        self.assertIsNone(cache.get(lock_key))
        self.assertIn("2 saved, 1 merged", result)

    def test_lock_is_released_even_when_a_crawl_raises(self):
        source_name = TARGET_SOURCES[2]["name"]
        lock_key = f"{CRAWL_LOCK_PREFIX}{source_name}"

        with mock.patch.object(tasks, "crawl_source", side_effect=RuntimeError("boom")):
            with self.assertRaises(RuntimeError):
                fetch_source_news(source_name)

        # A stuck lock would freeze this portal out of the rotation for good.
        self.assertIsNone(cache.get(lock_key))

    def test_unknown_source_is_rejected(self):
        with mock.patch.object(tasks, "crawl_source") as crawl:
            result = fetch_source_news("NotAPortal")
        crawl.assert_not_called()
        self.assertIn("Unknown source", result)

    def test_per_source_task_skipped_while_every_model_is_paused(self):
        pause_all_models()
        with mock.patch.object(tasks, "crawl_source") as crawl:
            result = fetch_source_news(TARGET_SOURCES[0]["name"])
        crawl.assert_not_called()
        self.assertIn("limit reached", result)


def make_article(headline, event_type="OTHER", companies=(), **extra):
    fields = {
        "original_url": f"https://example.com/{NewsArticle.objects.count()}",
        "publisher_name": "ShareSansar",
        "headline": headline,
        "article_summary": "Summary",
        "category": "NEPSE",
        "key_takeaway": "Takeaway",
        "impact_level": "LOW",
        "event_type": event_type,
        "published_date": timezone.now(),
        **extra,
    }
    article = NewsArticle.objects.create(**fields)
    article.companies.set(companies)
    return article


class DuplicateStoryTests(TestCase):
    def setUp(self):
        self.nabil = Company.objects.create(symbol="NABIL", name="Nabil Bank Limited", sector="Commercial Bank")
        self.sanima = Company.objects.create(symbol="SANIMA", name="Sanima Bank Limited", sector="Commercial Bank")

    def test_same_wording_about_different_companies_is_not_a_duplicate(self):
        make_article("Nabil Bank publishes Q1 report; net profit rises 12%", "EARNINGS", [self.nabil])
        self.assertIsNone(find_existing_duplicate_story(
            "Sanima Bank publishes Q1 report; net profit rises 12%", "EARNINGS", {"SANIMA"}
        ))

    def test_same_company_and_event_is_a_duplicate_however_worded(self):
        article = make_article("Nabil Bank publishes Q1 report; net profit rises 12%", "EARNINGS", [self.nabil])
        self.assertEqual(find_existing_duplicate_story(
            "Nabil earns Rs 2.1 billion in first quarter", "EARNINGS", {"NABIL"}
        ), article)

    def test_different_events_at_one_company_are_not_duplicates(self):
        make_article("Nabil Bank publishes Q1 report", "EARNINGS", [self.nabil])
        self.assertIsNone(find_existing_duplicate_story("Nabil Bank proposes 10% dividend", "DIVIDEND", {"NABIL"}))

    def test_roundup_does_not_swallow_a_single_company_story(self):
        make_article("Banks propose dividends", "DIVIDEND", [self.nabil, self.sanima])
        self.assertIsNone(find_existing_duplicate_story("Nabil proposes dividend", "DIVIDEND", {"NABIL"}))

    def test_daily_market_reports_with_different_figures_are_not_duplicates(self):
        make_article("NEPSE gains 15.2 points to close at 2,711.5", "MARKET")
        self.assertIsNone(find_existing_duplicate_story("NEPSE gains 20.1 points to close at 2,731.6", "MARKET"))

    def test_stories_outside_the_lookback_window_are_ignored(self):
        article = make_article("Nabil Bank publishes Q1 report", "EARNINGS", [self.nabil])
        NewsArticle.objects.filter(pk=article.pk).update(scraped_at=timezone.now() - timedelta(hours=37))
        self.assertIsNone(find_existing_duplicate_story("Nabil Bank publishes Q1 report", "EARNINGS", {"NABIL"}))


@override_settings(CACHES=LOCMEM_CACHE)
class CrawlSourceTests(TestCase):
    def setUp(self):
        cache.clear()
        self.nabil = Company.objects.create(symbol="NABIL", name="Nabil Bank Limited", sector="Commercial Bank")

    def crawl(self, url, source_name="ShareSansar", **card):
        fields = {
            "headline_en": "Nabil Bank publishes Q1 report",
            "summary_60_words": "Summary",
            "category": "BANKING",
            "key_takeaway": "Takeaway",
            "headline_ne": "नबिल बैंकको नाफा १२.५% बढ्यो",
            "summary_ne": "सारांश २०८३",
            "key_takeaway_ne": "नाफा १२.५%",
            "impact_level": "HIGH",
            "event_type": "EARNINGS",
            "symbols": ["NABIL"],
            **card,
        }
        response = mock.Mock(text=json.dumps(fields))
        with (
            mock.patch.object(tasks, "extract_target_urls", return_value=[url]),
            mock.patch.object(tasks, "extract_article_content", return_value=("शीर्षक", "x" * 200, None)),
            mock.patch.object(tasks, "client") as client,
        ):
            client.models.generate_content.return_value = response
            result = crawl_source({"name": source_name, "url": "https://example.com"})
        return result, client.models.generate_content.call_count

    def test_saves_english_headline_and_known_symbols_only(self):
        self.crawl("https://a.com/1", symbols=["nabil", "MADEUP"])
        article = NewsArticle.objects.get()
        self.assertEqual(article.headline, "Nabil Bank publishes Q1 report")
        self.assertEqual(article.summarized_by, tasks.GEMINI_MODELS[0])
        self.assertEqual([c.symbol for c in article.companies.all()], ["NABIL"])

    def test_nepali_version_is_saved_and_served_with_western_digits(self):
        self.crawl("https://a.com/1")
        story = APIClient().get("/api/v1/news/feed/").data["results"][0]
        self.assertEqual(story["headline_ne"], "नबिल बैंकको नाफा 12.5% बढ्यो")
        self.assertEqual(story["article_summary_ne"], "सारांश 2083")
        self.assertEqual(story["key_takeaway_ne"], "नाफा 12.5%")
        self.assertEqual(story["headline"], "Nabil Bank publishes Q1 report")

    def test_story_without_nepali_is_still_saved(self):
        self.crawl("https://a.com/1", headline_ne="", summary_ne="", key_takeaway_ne="")
        self.assertEqual(NewsArticle.objects.get().headline_ne, "")

    def test_invalid_category_is_not_saved(self):
        self.crawl("https://a.com/1", category="SPORTS")
        self.assertFalse(NewsArticle.objects.exists())

    def crawl_page(self, urls, summarize):
        with (
            mock.patch.object(tasks, "extract_target_urls", return_value=urls),
            mock.patch.object(tasks, "extract_article_content", return_value=("Title", "x" * 200, None)),
            mock.patch.object(tasks, "summarize_article", side_effect=summarize) as summarize_mock,
        ):
            crawl_source({"name": "ShareSansar", "url": "https://example.com"})
        return summarize_mock.call_count

    def test_pinned_old_stories_do_not_block_new_ones(self):
        pinned = [f"https://a.com/pinned-{n}" for n in range(5)]
        for url in pinned:
            make_article("Pinned", original_url=url)
        self.crawl_page(pinned + ["https://a.com/new"], lambda *args: (tasks.ArticleCard(
            headline_en="Fresh story", summary_60_words="Summary", category="NEPSE", key_takeaway="",
            headline_ne="", summary_ne="", key_takeaway_ne="", impact_level="LOW", event_type="OTHER", symbols=[],
        ), "some-model"))
        self.assertTrue(NewsArticle.objects.filter(original_url="https://a.com/new").exists())

    def test_failed_summaries_count_towards_the_limit(self):
        # Otherwise a Gemini outage would spend the whole quota on one page.
        urls = [f"https://a.com/{n}" for n in range(12)]
        self.assertEqual(self.crawl_page(urls, TimeoutError("slow")), tasks.MAX_SUMMARIES_PER_CRAWL)
        self.assertFalse(NewsArticle.objects.exists())

    def test_sharing_title_beats_the_library_guess(self):
        for og, expected in (({"title": "Right story"}, "Right story"), ({}, "Library guess")):
            article = mock.Mock(title="Library guess", text="x" * 200, publish_date=timezone.now(), meta_data={"og": og})
            with mock.patch.object(tasks, "Article", return_value=article):
                self.assertEqual(extract_article_content("https://a.com/1")[0], expected)

    def test_url_date_beats_a_wrong_meta_date(self):
        html = '<meta property="article:published_time" content="2016-12-15T05:55:55-05:00"><h1>NEPSE falls</h1>'
        with (
            mock.patch.object(tasks, "Article", side_effect=RuntimeError("offline")),
            mock.patch.object(tasks.requests, "get", return_value=mock.Mock(status_code=200, text=html)),
        ):
            _, _, published = extract_article_content("https://www.sharesansar.com/newsdetail/nepse-falls-2026-12-31")
            self.assertEqual(timezone.localtime(published).date().isoformat(), "2026-12-31")
            _, _, published = extract_article_content("https://www.sharesansar.com/newsdetail/nepse-falls")
            self.assertEqual(published.year, 2016)

    def test_merged_url_is_not_summarized_again(self):
        self.crawl("https://a.com/1")
        result, calls = self.crawl("https://b.com/1", "Bizmandu", headline_en="Nabil earns more")
        self.assertEqual((result, calls), ((0, 1, False), 1))
        self.assertEqual(NewsArticle.objects.get().related_sources, [{"publisher": "Bizmandu", "url": "https://b.com/1"}])

        result, calls = self.crawl("https://b.com/1", "Bizmandu")
        self.assertEqual((result, calls), ((0, 0, False), 0))


@override_settings(CACHES=LOCMEM_CACHE)
class ModelSwitchingTests(TestCase):
    CARD = json.dumps({
        "headline_en": "H", "summary_60_words": "S", "category": "NEPSE", "key_takeaway": "", "headline_ne": "",
        "summary_ne": "", "key_takeaway_ne": "", "impact_level": "LOW", "event_type": "OTHER", "symbols": [],
    })

    def setUp(self):
        cache.clear()
        self.first, self.second, self.third = tasks.GEMINI_MODELS

    def generate(self, **failures):
        """Runs one request; failures maps 'first'/'second'/'third' to the error that model raises."""
        errors = {getattr(self, name): error for name, error in failures.items()}
        self.asked = []

        def reply(model, **kwargs):
            self.asked.append(model)
            if model in errors:
                raise errors[model]
            return mock.Mock(text=self.CARD)

        with mock.patch.object(tasks, "client") as client:
            client.models.generate_content.side_effect = reply
            return tasks.generate_card("prompt")[1]

    def quota_error(self, quota_id):
        return APIError(429, {"error": {"code": 429, "message": "quota", "details": [{"violations": [{"quotaId": quota_id}]}]}})

    def test_daily_limit_moves_to_the_next_model_until_the_reset(self):
        with mock.patch.object(tasks, "pause_model", wraps=tasks.pause_model) as pause:
            self.assertEqual(self.generate(first=self.quota_error("GenerateRequestsPerDayPerProjectPerModel-FreeTier")), self.second)
        self.assertGreater(pause.call_args.args[2], 0)
        self.assertEqual(self.generate(), self.second)
        self.assertEqual(self.asked, [self.second])  # the used-up model is not asked again

    def test_quota_reset_is_midnight_pacific(self):
        # 17:30 in Kathmandu is 03:45 in Los Angeles, 20 hours 15 minutes before midnight.
        moment = datetime(2027, 1, 2, 11, 45, tzinfo=dt_timezone.utc)
        with mock.patch.object(tasks.timezone, "now", return_value=moment):
            self.assertEqual(tasks.seconds_until_quota_reset(), 20 * 3600 + 15 * 60 + 60)

    def test_overloaded_and_silent_models_are_skipped(self):
        busy = APIError(503, {"error": {"code": 503, "message": "busy"}})
        self.assertEqual(self.generate(first=busy, second=httpx.ReadTimeout("slow")), self.third)

    def test_all_models_down_stops_the_crawl(self):
        busy = APIError(503, {"error": {"code": 503, "message": "busy"}})
        with self.assertRaises(tasks.AllModelsPaused):
            self.generate(first=busy, second=busy, third=busy)
        self.assertEqual(tasks.available_models(), [])

    def test_a_bad_request_is_not_sent_to_every_model(self):
        with self.assertRaises(APIError):
            self.generate(first=APIError(400, {"error": {"code": 400, "message": "bad"}}))
        self.assertEqual(self.asked, [self.first])
        self.assertEqual(len(tasks.available_models()), 3)


class CompanyTests(TestCase):
    def page(self, symbols, total):
        rows = [{"symbol": f"<a href='#'>{s}</a>", "companyname": f"<a href='#'>{s} &amp; Co</a>"} for s in symbols]
        return mock.Mock(json=lambda: {"recordsTotal": total, "data": rows})

    def test_fetch_sector_reads_every_page(self):
        with mock.patch("news_feed.companies.requests.get", side_effect=[self.page(["A", "B"], 3), self.page(["C"], 3)]):
            self.assertEqual(fetch_sector(1), [("A", "A & Co"), ("B", "B & Co"), ("C", "C & Co")])

    def test_empty_page_is_an_error_not_an_empty_sector(self):
        with mock.patch("news_feed.companies.requests.get", return_value=self.page([], 0)):
            with self.assertRaises(ValueError):
                fetch_sector(1)

    def test_sync_updates_in_place_and_keeps_delisted_companies(self):
        old = Company.objects.create(symbol="OLD", name="Old", sector="Finance")
        nabil = Company.objects.create(symbol="NABIL", name="Typo", sector="Finance")
        with mock.patch("news_feed.companies.SECTORS", {1: "Commercial Bank"}):
            with mock.patch("news_feed.companies.fetch_sector", return_value=[("NABIL", "Nabil Bank Limited")]):
                sync_companies()
        nabil.refresh_from_db()
        self.assertEqual(nabil.name, "Nabil Bank Limited")
        self.assertTrue(Company.objects.filter(pk=old.pk).exists())

    def test_feed_exposes_and_filters_by_symbol(self):
        nabil = Company.objects.create(symbol="NABIL", name="Nabil Bank Limited", sector="Commercial Bank")
        make_article("Nabil story", "EARNINGS", [nabil])
        make_article("Market story", "MARKET")
        results = APIClient().get("/api/v1/news/feed/?symbol=nabil").data["results"]
        self.assertEqual([r["headline"] for r in results], ["Nabil story"])
        self.assertEqual(results[0]["companies"][0]["symbol"], "NABIL")
        self.assertEqual(results[0]["event_type"], "EARNINGS")
