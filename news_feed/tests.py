from django.test import TestCase
from rest_framework.test import APIClient
from django.utils import timezone
from .models import NewsArticle
from .tasks import find_existing_duplicate_story, clean_text_tokens, calculate_token_overlap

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
        existing_article, score = find_existing_duplicate_story(new_headline)
        
        self.assertIsNotNone(existing_article)
        self.assertEqual(existing_article.id, self.article.id)
        self.assertGreater(score, 0.6)