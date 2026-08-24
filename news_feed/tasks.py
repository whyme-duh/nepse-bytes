import json
import logging
import os
from celery import shared_task
from newspaper import Article, build
from google import genai
from google.genai import types  # Required for the new config typing
from nepse_bytes import settings
from .models import NewsArticle
import requests
from bs4 import BeautifulSoup

logger = logging.getLogger(__name__)

# Configure your Gemini API Key
client = genai.Client(api_key=os.environ.get("GEMINI_API_KEY"))

HEADERS = {
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36'
}

# Use root categories or news feed URLs, NOT specific article pages
TARGET_SOURCES = [
    {
        "name": "ShareSansar",
        "url": "https://www.sharesansar.com/category/latest",
        "link_pattern": "sharesansar.com/newsdetail/",
    },
    {
        "name": "Bizmandu",
        "url": "https://bizmandu.com/content/category/news.html",
        "link_pattern": "bizmandu.com/content/",
    },
]



def extract_article_links(source_info, max_links=5):
    """Fetches the category page and extracts fresh article links matching the site's URL pattern."""
    urls = []
    try:
        response = requests.get(source_info["url"], headers=HEADERS, timeout=10)
        if response.status_code == 200:
            soup = BeautifulSoup(response.text, 'html.parser')
            for a_tag in soup.find_all('a', href=True):
                href = a_tag['href']
                if source_info["link_pattern"] in href:
                    # Clean relative vs absolute URLs
                    if not href.startswith("http"):
                        href = "https://" + href.lstrip("/")
                    if href not in urls:
                        urls.append(href)
                if len(urls) >= max_links:
                    break
    except Exception as e:
        logger.error(f"Error fetching source {source_info['name']}: {str(e)}")
    return urls

@shared_task(
    bind=True,
    autoretry_for=(Exception,),
    retry_backoff=True,
    retur_kwargs={'max_retries':3},
    retry_jitter=True
)
def fetch_and_summarize_news(self):
    """Fetches and summarizes the news articles given in the TARGET_SOURCES list."""
    new_articles_processed = 0

    for source in TARGET_SOURCES:
        logger.info(f"Scanning {source['name']} for new articles...")
        
        # 'build' extracts all article links from a homepage or category page
        article_urls = extract_article_links(source, max_links=5)
        
        # Limit to the top 5 most recent links per site to prevent overloading
        for article_url in article_urls:
            
            if NewsArticle.objects.filter(original_url=article_url).exists():
                continue  

            try:
                # UNIVERSAL SCRAPING
                article = Article(article_url)
                article.download()
                article.parse()
                raw_text = article.text

                # Skip if the article is too short
                if len(raw_text) < 200:
                    continue

                # AI SUMMARIZATION (JSON Mode)
                prompt = f"""
                You are an expert financial analyst in Nepal. Read this article and extract the data as a strict JSON object.
                Article text: {raw_text[:3000]} 
                
                The JSON must have exactly these keys:
                - "summary_60_words": A professional summary in exactly 50-60 words.
                - "category": Choose exactly one from [NEPSE, BANKING, MACRO, BUSINESS, GLOBAL].
                - "key_takeaway": A single 10-word sentence highlighting the most important number or fact.
                - "impact_level": Choose exactly one from [HIGH, MEDIUM, LOW].
                """
                
                # Force Gemini to return JSON using the new SDK syntax
                response = client.models.generate_content(
                    model="gemini-3.6-flash",
                    contents=prompt,
                    config=types.GenerateContentConfig(
                        response_mime_type="application/json",
                        automatic_function_calling=types.AutomaticFunctionCallingConfig(disable=True)
                    )
                )
                
                # Parse the JSON returned by Gemini
                ai_data = json.loads(response.text)

                # SAVE TO POSTGRESQL
                NewsArticle.objects.create(
                    original_url=article_url,
                    publisher_name=source['name'],
                    headline=article.title,
                    article_summary=ai_data['summary_60_words'],
                    category=ai_data['category'],
                    key_takeaway=ai_data['key_takeaway'],
                    impact_level=ai_data['impact_level']
                )
                new_articles_processed += 1
                logger.info(f"Successfully added: {article.title}")

            except Exception as e:
                logger.error(f"Failed to process {article_url}: {str(e)}")
                continue 

    return f"Task Complete: Processed {new_articles_processed} new articles."