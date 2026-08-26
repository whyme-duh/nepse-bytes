import json
import logging
import os
import re
from datetime import date, timedelta
from difflib import SequenceMatcher
from urllib.parse import urljoin
from bs4 import BeautifulSoup
from celery import shared_task
from django.utils import timezone
from google import genai
from google.genai import types
from newspaper import Article
import requests
from django.core.cache import cache
from .models import NewsArticle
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

# Fuzzy matching thresholds & time window
LOOKBACK_HOURS = 36
SIMILARITY_RATIO_THRESHOLD = 0.68
TOKEN_OVERLAP_THRESHOLD = 0.55

# Daily Gemini Request Limits
DAILY_FREE_LIMIT=1400  #actual is 1500
CIRCUIT_BREAKER_KEY="gemini_circuit_breaker_active"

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
        logger.warning(f"Daily Gemini API hit reached {count}/DAILY_FREE_LIMIT")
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


def find_existing_duplicate_story(new_title: str) -> tuple[NewsArticle | None, float]:
    """
    Scans articles published in the last LOOKBACK_HOURS to detect if a story
    covering the same event has already been published.
    """
    if not new_title:
        return None, 0.0

    time_threshold = timezone.now() - timedelta(hours=LOOKBACK_HOURS)
    
    # Query only recent articles and only the fields needed to minimize DB footprint
    recent_articles = NewsArticle.objects.filter(
        published_date__gte=time_threshold
    ).only('id', 'headline', 'related_sources')

    new_tokens = clean_text_tokens(new_title)
    new_title_clean = " ".join(new_tokens)

    for article in recent_articles:
        existing_tokens = clean_text_tokens(article.headline)
        existing_title_clean = " ".join(existing_tokens)

        # 1. Token Overlap (Jaccard similarity)
        token_score = calculate_token_overlap(new_tokens, existing_tokens)

        # 2. Sequence similarity (Ratcliff-Obershelp)
        seq_score = SequenceMatcher(
            None,
            new_title_clean,
            existing_title_clean
        ).ratio()

        # Weighted hybrid score (60% token overlap + 40% substring sequence)
        composite_score = (token_score * 0.6) + (seq_score * 0.4)

        if (
            composite_score >= SIMILARITY_RATIO_THRESHOLD 
            or token_score >= TOKEN_OVERLAP_THRESHOLD
        ):
            return article, composite_score

    return None, 0.0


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


def extract_article_content(article_url: str) -> tuple[str, str]:
    """
    Extracts title and body text reliably.
    Uses newspaper3k with an automatic BeautifulSoup fallback for Devanagari/Nepali sites.
    """
    title = ""
    text = ""

    # for the first attempt, we use newspaper3k
    try:
        art = Article(article_url, headers=HEADERS)
        art.download()
        art.parse()
        title = art.title.strip() if art.title else ""
        text = art.text.strip() if art.text else ""
    except Exception as e:
        logger.warning(f"newspaper3k failed on {article_url}: {str(e)}")

    # If newspaper 3k does not work, we have BeautifulSoup Fallback (Crucial for Bizmandu, MeroLagani, Ratopati)
    if len(text) < 100:
        try:
            resp = requests.get(article_url, headers=HEADERS, timeout=10)
            if resp.status_code == 200:
                soup = BeautifulSoup(resp.text, "html.parser")

                # Extract headline if newspaper failed
                if not title:
                    h1 = soup.find("h1")
                    if h1:
                        title = h1.get_text().strip()

                # Remove noise tags
                for tag in soup(["script", "style", "nav", "footer", "header", "aside"]):
                    tag.decompose()

                # Extract all paragraph text
                paragraphs = soup.find_all("p")
                extracted_paras = [p.get_text().strip() for p in paragraphs if len(p.get_text().strip()) > 30]
                text = " ".join(extracted_paras)
        except Exception as e:
            logger.error(f"BS4 fallback failed on {article_url}: {str(e)}")

    return title, text


@shared_task(bind=True)
def fetch_and_summarize_news(self):
    """Fetches article content from the TARGET_SOURCES
    and summarizes using Gemini
    """

    # early exit if the quota/limit reached
    if is_circuit_breaker_tripped():
        reason=cache.get(CIRCUIT_BREAKER_KEY)
        logger.warning(f"Celery task aborted early: Gemini circuit breaker is on: {reason}")
        return "Task skipped: Gemini API limit reached!"

    new_articles_saved = 0
    duplicates_merged = 0

    for source in TARGET_SOURCES:
        logger.info(f"Scanning {source['name']} ({source['url']})...")
        article_urls = extract_target_urls(source, max_links=5)
        logger.info(f"Found {len(article_urls)} potential link(s) for {source['name']}")

        for article_url in article_urls:
            # check breaker befor each article
            if is_circuit_breaker_tripped():
                logger.warning("Quota reached. Aborting tasks!")

            if NewsArticle.objects.filter(original_url=article_url).exists():
                continue

            try:
                title, raw_text = extract_article_content(article_url)

                if len(raw_text) < 100 or not title:
                    logger.warning(f"Skipping {article_url} (insufficient content: {len(raw_text)} chars)")
                    continue

                # Cross-source deduplication
                existing_article, match_score = find_existing_duplicate_story(title)
                if existing_article:
                    logger.info(f"Duplicate merged ({match_score:.2f}): '{title}' -> #{existing_article.id}")
                    if existing_article.related_sources is None:
                        existing_article.related_sources = []
                    
                    if not any(s.get("url") == article_url for s in existing_article.related_sources):
                        existing_article.related_sources.append({
                            "publisher": source["name"],
                            "url": article_url
                        })
                        existing_article.save(update_fields=["related_sources"])
                        duplicates_merged += 1
                    continue

                # AI Summarization (Gemini handles Nepali text natively into English DevBytes cards)
                prompt = f"""
                You are an expert financial analyst in Nepal. The following article is from a Nepali financial portal.
                Translate and summarize it into a concise, professional English financial news card.

                Article Headline: {title}
                Article Body: {raw_text[:3000]}

                Return strict JSON:
                {{
                  "summary_60_words": "Exact 50-60 word English summary explaining what happened and why it matters.",
                  "category": "Choose one: NEPSE | BANKING | MACRO | BUSINESS | GLOBAL",
                  "key_takeaway": "Single 10-word punchy stat, percentage, or takeaway in English.",
                  "impact_level": "Choose one: HIGH | MEDIUM | LOW"
                }}
                """
                record_gemini_call()
                response = client.models.generate_content(
                    model="gemini-3.6-flash",
                    contents=prompt,
                    config=types.GenerateContentConfig(
                        response_mime_type="application/json",
                        temperature=0.2,
                        automatic_function_calling=types.AutomaticFunctionCallingConfig(disable=True)
                    )
                )

                ai_data = json.loads(response.text)

                NewsArticle.objects.create(
                    original_url=article_url,
                    publisher_name=source["name"],
                    headline=title,
                    article_summary=ai_data["summary_60_words"],
                    category=ai_data["category"],
                    key_takeaway=ai_data["key_takeaway"],
                    impact_level=ai_data["impact_level"],
                    related_sources=[]
                )
                new_articles_saved += 1
                logger.info(f"Successfully saved story from {source['name']}: '{title}'")

            except APIError as e:
                if "429" in str(e) or "RESOURCE_EXHAUSTED" in str(e):
                    trip_circuit_breaker(reason="429_RESOURCE_EXHAUSTED", pause_seconds=3600)
                    break
                logger.error(f"Gemini API error on {article_url}: {str(e)}")
                continue

            except Exception as e:
                logger.error(f"Error processing {article_url}: {str(e)}")
                continue

    return f"Pipeline complete: {new_articles_saved} saved, {duplicates_merged} merged."