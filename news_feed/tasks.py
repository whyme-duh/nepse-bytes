import logging
import os
import re
from datetime import date, datetime, timedelta
from typing import Literal
from dateutil import parser as date_parser
from urllib.parse import urljoin
from bs4 import BeautifulSoup
from celery import shared_task
from django.db import transaction
from django.db.models import Q
from django.utils import timezone
from google import genai
from google.genai import types
from newspaper import Article
from pydantic import BaseModel, Field
import requests
from django.core.cache import cache
from .companies import sync_companies
from .models import Company, NewsArticle
from google.genai.errors import APIError

logger = logging.getLogger(__name__)

# Initialize official Google GenAI Client
client = genai.Client(api_key=os.environ.get("GEMINI_API_KEY"))

HEADERS = {
    'User-Agent': (
        'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 '
        '(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36'
    )
}

# Duplicate detection
LOOKBACK_HOURS = 36
TOKEN_OVERLAP_THRESHOLD = 0.55
# A company does each of these at most once inside the lookback window, so the
# same company plus the same event is the same story however it is worded.
ONE_OFF_EVENTS = {"EARNINGS", "DIVIDEND", "RIGHT_SHARE", "BOOK_CLOSURE", "AGM"}

# Daily Gemini Request Limits
DAILY_FREE_LIMIT=1400  #actual is 1500
CIRCUIT_BREAKER_KEY="gemini_circuit_breaker_active"

# Crawl rotation: one source per tick, so the feed gains cards continuously
# instead of dumping every portal at the top of the hour. Must stay in step
# with the dispatch_news_crawls entry in CELERY_BEAT_SCHEDULE.
CRAWL_INTERVAL_MINUTES = 8
CRAWL_LOCK_PREFIX = "crawl_lock_"
# Long enough to outlast a slow portal, short enough to self-heal after a crash.
CRAWL_LOCK_TIMEOUT = 60 * 20

TARGET_SOURCES = [
    {
        "name": "ShareSansar",
        "url": "https://www.sharesansar.com/category/latest",
        # Matches: sharesansar.com/newsdetail/some-headline-slug-or-id
        "regex": r"sharesansar\.com/newsdetail/[\w\-]+",
    },
    {
        "name": "MeroLagani",
        "url": "https://merolagani.com/NewsList.aspx",
        # Matches: NewsDetail.aspx?newsID=130135
        "regex": r"newsdetail\.aspx\?newsid=\d+",
    },
    {
        "name": "Bizmandu",
        "url": "https://bizmandu.com/content/category/news.html",
        # Matches: bizmandu.com/content/20260826124053.html (article date-stamps)
        "regex": r"bizmandu\.com/content/\d{10,}\.html",
    },
    {
        "name": "Clickmandu",
        "url": "https://clickmandu.com/category/money-market",
        # Matches: clickmandu.com/2026/08/... or clickmandu.com/slug-title/
        "regex": r"clickmandu\.com/(?:20\d\d/\d\d/|[\w\-]+-\d+/)",
    },
    {
        "name": "ArthaKendra",
        "url": "https://arthakendra.com/category/share-bazar",
        # Matches: arthakendra.com/news/5211
        "regex": r"arthakendra\.com/news/\d+",
    },
    {
        "name": "Ratopati Economy",
        "url": "https://www.ratopati.com/economy",
        # Matches: ratopati.com/story/587433
        "regex": r"ratopati\.com/story/\d+",
    },
    {
        "name": "OnlineKhabar Business",
        "url": "https://www.onlinekhabar.com/content/business",
        # Matches: onlinekhabar.com/2026/08/12345
        "regex": r"onlinekhabar\.com/20\d\d/\d\d/\d+",
    },
]

SOURCES_BY_NAME = {source["name"]: source for source in TARGET_SOURCES}


def is_circuit_breaker_tripped() -> bool:
    """Chceks if the Gemini API has hit the limit or not"""
    return bool(cache.get(CIRCUIT_BREAKER_KEY))

def record_gemini_call():
    """Tracks daily requests count in Redis with auto-expiry at end of day"""
    today= date.today().isoformat()
    daily_key= f"gemini_daily_calls_{today}"

    # increament counter, creates key if it does not exist
    try:
        count=cache.incr(daily_key)
    except ValueError:
        cache.set(daily_key, 1, timeout=86400)
        count=1

    if count>= DAILY_FREE_LIMIT:
        logger.warning(f"Daily Gemini API hit reached {count}/{DAILY_FREE_LIMIT}")
        cache.set(CIRCUIT_BREAKER_KEY, "DAILY_LIMIT_EXCEEDED", timeout=60*60*6)

def trip_circuit_breaker(reason="429_QUOTA_EXHAUSTED", pause_seconds=3600):
    """Activate the pause lock in Redis to stop all Celery works like LLM calls"""
    logger.error(f"Stopping Celery: {reason} and pausing for {pause_seconds}s")
    cache.set(CIRCUIT_BREAKER_KEY, reason, timeout=pause_seconds)

def clean_text_tokens(text: str) -> set[str]:
    """Cleans punctuation, lowercases, and returns a set of meaningful tokens."""
    if not text:
        return set()
    cleaned = re.sub(r'[^\w\s]', ' ', text.lower())
    tokens = {word for word in cleaned.split() if len(word) > 1}
    return tokens

def calculate_token_overlap(tokens_a: set[str], tokens_b: set[str]) -> float:
    """Calculates Jaccard Index (token intersection over union) between two token sets."""
    if not tokens_a or not tokens_b:
        return 0.0
    intersection = tokens_a.intersection(tokens_b)
    union = tokens_a.union(tokens_b)
    return len(intersection) / len(union)


def extract_numbers(text: str) -> set[str]:
    """Standalone figures in a headline: '12' and '2711.5', but not the 1 in 'Q1'."""
    return set(re.findall(r"\b\d+(?:\.\d+)?", text.replace(",", "")))


def figures_conflict(headline_a: str, headline_b: str) -> bool:
    """True when each headline quotes a figure the other lacks."""
    a, b = extract_numbers(headline_a), extract_numbers(headline_b)
    return bool(a - b) and bool(b - a)


def find_existing_duplicate_story(
    headline: str, event_type: str = "OTHER", symbols: set[str] = frozenset()
) -> NewsArticle | None:
    """
    Finds a recent article covering the same story, or None.

    Compares what the stories are about before how they are worded. When in
    doubt it reports no match: a repeated card is a nuisance, but a wrong merge
    hides news from the reader. Headlines must be the English ones, so that
    Nepali and English portals can be compared.
    """
    recent_articles = NewsArticle.objects.filter(
        scraped_at__gte=timezone.now() - timedelta(hours=LOOKBACK_HOURS)
    ).prefetch_related("companies")
    tokens = clean_text_tokens(headline)

    for article in recent_articles:
        if {company.symbol for company in article.companies.all()} != symbols:
            continue

        if symbols and event_type in ONE_OFF_EVENTS and article.event_type == event_type:
            return article

        # Daily reports reuse the same wording; only the figures tell them apart.
        if figures_conflict(headline, article.headline):
            continue

        if calculate_token_overlap(tokens, clean_text_tokens(article.headline)) >= TOKEN_OVERLAP_THRESHOLD:
            return article

    return None


def extract_target_urls(source_info: dict, max_links: int = 5) -> list[str]:
    """Extracts and normalizes absolute URLs across all portal structures."""
    urls = []
    pattern = source_info.get("regex", "")
    target_url = source_info.get("url")

    try:
        response = requests.get(target_url, headers=HEADERS, timeout=12)
        if response.status_code == 200:
            soup = BeautifulSoup(response.text, "html.parser")
            for a_tag in soup.find_all("a", href=True):
                href = a_tag["href"].strip()
                # Resolve relative paths like /content/... or NewsDetail.aspx...
                full_url = urljoin(target_url, href)

                # match against the regex rule
                if re.search(pattern, full_url, re.IGNORECASE):
                    if full_url not in urls and full_url != target_url:
                        urls.append(full_url)
                if len(urls) >= max_links:
                    break
    except Exception as e:
        logger.error(f"Failed extracting links from {source_info['name']}: {str(e)}")

    return urls


# Meta tags the Nepali portals use to expose the publication timestamp.
PUBLISH_DATE_META = [
    ("property", "article:published_time"),
    ("property", "og:article:published_time"),
    ("itemprop", "datePublished"),
    ("name", "publish-date"),
    ("name", "pubdate"),
]


def normalize_publish_date(value) -> datetime | None:
    """
    Coerces whatever newspaper3k or a meta tag gave us into an aware datetime.
    Rejects empty, unparseable, and implausible (future / pre-2000) values so a
    bad date can never pin a story to the top of the feed forever.
    """
    if not value:
        return None

    if isinstance(value, str):
        try:
            value = date_parser.parse(value)
        except (ValueError, OverflowError, TypeError):
            return None

    if not isinstance(value, datetime):
        return None

    if timezone.is_naive(value):
        # Portals publish in Nepal time, which is what settings.TIME_ZONE holds.
        value = timezone.make_aware(value, timezone.get_current_timezone())

    now = timezone.now()
    if value > now + timedelta(hours=12) or value.year < 2000:
        return None

    return value


def extract_publish_date_from_soup(soup) -> datetime | None:
    """Reads the publication timestamp out of the page's meta tags."""
    for attr, name in PUBLISH_DATE_META:
        tag = soup.find("meta", attrs={attr: name})
        if tag and tag.get("content"):
            parsed = normalize_publish_date(tag["content"])
            if parsed:
                return parsed

    time_tag = soup.find("time")
    if time_tag:
        return normalize_publish_date(time_tag.get("datetime") or time_tag.get_text().strip())

    return None


def extract_article_content(article_url: str) -> tuple[str, str, datetime | None]:
    """
    Extracts title, body text, and publication date reliably.
    Uses newspaper3k with an automatic BeautifulSoup fallback for Devanagari/Nepali sites.
    """
    title = ""
    text = ""
    publish_date = None

    # for the first attempt, we use newspaper3k
    try:
        art = Article(article_url, headers=HEADERS)
        art.download()
        art.parse()
        title = art.title.strip() if art.title else ""
        text = art.text.strip() if art.text else ""
        publish_date = normalize_publish_date(art.publish_date)
    except Exception as e:
        logger.warning(f"newspaper3k failed on {article_url}: {str(e)}")

    # If newspaper 3k does not work, we have BeautifulSoup Fallback (Crucial for Bizmandu, MeroLagani, Ratopati)
    if len(text) < 100 or not publish_date:
        try:
            resp = requests.get(article_url, headers=HEADERS, timeout=10)
            if resp.status_code == 200:
                soup = BeautifulSoup(resp.text, "html.parser")

                # Extract the publisher's date if newspaper failed
                if not publish_date:
                    publish_date = extract_publish_date_from_soup(soup)

                # Extract headline if newspaper failed
                if not title:
                    h1 = soup.find("h1")
                    if h1:
                        title = h1.get_text().strip()

                # Remove noise tags
                for tag in soup(["script", "style", "nav", "footer", "header", "aside"]):
                    tag.decompose()

                # Extract all paragraph text
                if len(text) < 100:
                    paragraphs = soup.find_all("p")
                    extracted_paras = [p.get_text().strip() for p in paragraphs if len(p.get_text().strip()) > 30]
                    text = " ".join(extracted_paras)
        except Exception as e:
            logger.error(f"BS4 fallback failed on {article_url}: {str(e)}")

    return title, text, publish_date


def _keys(choices):
    return Literal[tuple(key for key, _ in choices)]


# Gemini may write figures as १२ even when told not to. The app shows 0-9 in
# both languages, so figures are easy to compare with prices.
NEPALI_DIGITS = str.maketrans("०१२३४५६७८९", "0123456789")


class ArticleCard(BaseModel):
    """What Gemini must return. Anything else is rejected before it is saved."""
    headline_en: str = Field(min_length=1)
    summary_60_words: str = Field(min_length=1)
    category: _keys(NewsArticle.CATEGORY_CHOICES)
    key_takeaway: str
    headline_ne: str
    summary_ne: str
    key_takeaway_ne: str
    impact_level: _keys(NewsArticle.IMPACT_CHOICES)
    event_type: _keys(NewsArticle.EVENT_CHOICES)
    symbols: list[str]


def summarize_article(title: str, raw_text: str, companies: list[Company]) -> ArticleCard:
    """Turns a Nepali or English article into a validated English card."""
    company_list = "\n".join(f"{c.symbol} = {c.name}" for c in companies)
    event_list = "\n".join(f"{key} = {label}" for key, label in NewsArticle.EVENT_CHOICES)
    prompt = f"""
    You are an expert financial analyst in Nepal. The article below is from a Nepali financial portal.
    Summarize it into a concise, professional financial news card, in English and in Nepali.

    Companies listed on NEPSE:
    {company_list}

    Event types:
    {event_list}

    Return JSON with:
    - headline_en: The headline in English, under 150 characters. Keep company names and figures.
    - summary_60_words: 50-60 word English summary explaining what happened and why it matters.
    - category: NEPSE | BANKING | MACRO | BUSINESS | GLOBAL
    - key_takeaway: Single 10-word punchy stat, percentage, or takeaway in English.
    - headline_ne, summary_ne, key_takeaway_ne: The same three texts in Nepali, with the same facts and figures.
      Write natural Nepali for Nepali investors, from the article itself, not word for word from the English.
      Use the terms they know, such as हकप्रद सेयर, बोनस सेयर, नगद लाभांश, बुक क्लोज and खुद नाफा.
      Give amounts in लाख, करोड and अर्ब, and write all digits as 0-9.
    - impact_level: HIGH | MEDIUM | LOW
    - event_type: The one event type the article is mainly about.
    - symbols: Symbols from the list above for the companies the article is mainly about.
      Leave out companies mentioned only in passing, such as an issue manager.
      Return an empty list if the company is not in the list or the news is about the whole market.

    Article Headline: {title}
    Article Body: {raw_text[:3000]}
    """
    record_gemini_call()
    response = client.models.generate_content(
        model="gemini-3.6-flash",
        contents=prompt,
        config=types.GenerateContentConfig(
            response_mime_type="application/json",
            response_schema=ArticleCard,
            temperature=0.2,
            automatic_function_calling=types.AutomaticFunctionCallingConfig(disable=True)
        )
    )
    return ArticleCard.model_validate_json(response.text)


def crawl_source(source: dict) -> tuple[int, int, bool]:
    """
    Crawls one portal end to end and returns (saved, merged, aborted).
    Kept separate from the task wrapper so both the staggered per-source task
    and the manual full sweep run the exact same code path.
    """
    new_articles_saved = 0
    duplicates_merged = 0
    aborted = False

    logger.info(f"Scanning {source['name']} ({source['url']})...")
    companies = {company.symbol: company for company in Company.objects.all()}
    if not companies:
        logger.warning("No companies loaded, so nothing can be tagged. Run: manage.py sync_companies")

    article_urls = extract_target_urls(source, max_links=5)
    logger.info(f"Found {len(article_urls)} potential link(s) for {source['name']}")

    for article_url in article_urls:
        # check breaker befor each article
        if is_circuit_breaker_tripped():
            logger.warning("Quota reached. Aborting tasks!")
            aborted = True
            break

        # Merged URLs count as seen too, or every crawl would pay to summarize them again.
        if NewsArticle.objects.filter(
            Q(original_url=article_url) | Q(related_sources__contains=[{"url": article_url}])
        ).exists():
            continue

        try:
            title, raw_text, publish_date = extract_article_content(article_url)

            if len(raw_text) < 100 or not title:
                logger.warning(f"Skipping {article_url} (insufficient content: {len(raw_text)} chars)")
                continue

            card = summarize_article(title, raw_text, list(companies.values()))
            headline = card.headline_en[:200]
            # Only symbols that really exist: the model can invent plausible ones.
            symbols = {s.strip().upper() for s in card.symbols} & companies.keys()

            existing_article = find_existing_duplicate_story(headline, card.event_type, symbols)
            if existing_article:
                logger.info(f"Duplicate merged: '{headline}' -> #{existing_article.id}")
                existing_article.related_sources = (existing_article.related_sources or []) + [
                    {"publisher": source["name"], "url": article_url}
                ]
                existing_article.save(update_fields=["related_sources"])
                duplicates_merged += 1
                continue

            # Together or not at all: an article saved without its companies
            # would never match its own duplicates.
            with transaction.atomic():
                article = NewsArticle.objects.create(
                    original_url=article_url,
                    publisher_name=source["name"],
                    headline=headline,
                    article_summary=card.summary_60_words,
                    category=card.category,
                    key_takeaway=card.key_takeaway[:200],
                    headline_ne=card.headline_ne.translate(NEPALI_DIGITS)[:300],
                    article_summary_ne=card.summary_ne.translate(NEPALI_DIGITS),
                    key_takeaway_ne=card.key_takeaway_ne.translate(NEPALI_DIGITS)[:300],
                    impact_level=card.impact_level,
                    event_type=card.event_type,
                    # No date on the page means we can only vouch for "now".
                    published_date=publish_date or timezone.now(),
                    related_sources=[]
                )
                article.companies.set([companies[s] for s in symbols])
            new_articles_saved += 1
            logger.info(f"Successfully saved story from {source['name']}: '{headline}'")

        except APIError as e:
            if "429" in str(e) or "RESOURCE_EXHAUSTED" in str(e):
                trip_circuit_breaker(reason="429_RESOURCE_EXHAUSTED", pause_seconds=3600)
                aborted = True
                break
            logger.error(f"Gemini API error on {article_url}: {str(e)}")
            continue

        except Exception as e:
            logger.error(f"Error processing {article_url}: {str(e)}")
            continue

    return new_articles_saved, duplicates_merged, aborted


@shared_task(bind=True)
def fetch_source_news(self, source_name: str):
    """
    Crawls a single portal. One source per task means a dead or slow portal
    stalls only its own slot instead of blocking the whole rotation.
    """
    # early exit if the quota/limit reached
    if is_circuit_breaker_tripped():
        reason = cache.get(CIRCUIT_BREAKER_KEY)
        logger.warning(f"Celery task aborted early: Gemini circuit breaker is on: {reason}")
        return "Task skipped: Gemini API limit reached!"

    source = SOURCES_BY_NAME.get(source_name)
    if not source:
        logger.error(f"Unknown source requested: {source_name}")
        return f"Unknown source: {source_name}"

    # A slow crawl must not be re-entered by the next tick, or we pay Gemini twice.
    lock_key = f"{CRAWL_LOCK_PREFIX}{source_name}"
    if not cache.add(lock_key, "1", timeout=CRAWL_LOCK_TIMEOUT):
        logger.info(f"Skipping {source_name}: a crawl for it is already running.")
        return f"Skipped {source_name}: already running."

    try:
        saved, merged, aborted = crawl_source(source)
    finally:
        cache.delete(lock_key)

    suffix = " (aborted on quota)" if aborted else ""
    return f"{source_name}: {saved} saved, {merged} merged{suffix}."


@shared_task(bind=True)
def dispatch_news_crawls(self):
    """
    Beat entry point. Queues whichever source owns the current time slot, so
    cards trickle into the deck all hour instead of landing in one hourly dump.
    The slot comes from the clock rather than a stored counter, so a beat or
    worker restart cannot desync or replay the rotation.
    """
    if is_circuit_breaker_tripped():
        reason = cache.get(CIRCUIT_BREAKER_KEY)
        logger.warning(f"Dispatch skipped: Gemini circuit breaker is on: {reason}")
        return "Dispatch skipped: Gemini API limit reached!"

    slot = int(timezone.now().timestamp() // (CRAWL_INTERVAL_MINUTES * 60))
    source = TARGET_SOURCES[slot % len(TARGET_SOURCES)]

    fetch_source_news.delay(source["name"])
    logger.info(f"Dispatched crawl for {source['name']} (slot {slot}).")
    return f"Dispatched {source['name']}."


@shared_task(bind=True)
def fetch_and_summarize_news(self):
    """Sweeps every source in one pass. Kept for manual runs and backfills;
    the staggered rotation is handled by dispatch_news_crawls instead.
    """

    # early exit if the quota/limit reached
    if is_circuit_breaker_tripped():
        reason=cache.get(CIRCUIT_BREAKER_KEY)
        logger.warning(f"Celery task aborted early: Gemini circuit breaker is on: {reason}")
        return "Task skipped: Gemini API limit reached!"

    new_articles_saved = 0
    duplicates_merged = 0

    for source in TARGET_SOURCES:
        saved, merged, aborted = crawl_source(source)
        new_articles_saved += saved
        duplicates_merged += merged
        if aborted:
            break

    return f"Pipeline complete: {new_articles_saved} saved, {duplicates_merged} merged."


@shared_task
def sync_listed_companies():
    """Picks up new listings, which NEPSE adds throughout the year."""
    return f"Synced {sync_companies()} companies."
