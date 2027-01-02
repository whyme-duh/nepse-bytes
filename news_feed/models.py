from django.db import models

class Company(models.Model):
    """A company listed on NEPSE. Filled by the sync_companies command."""
    symbol = models.CharField(max_length=20, unique=True)
    name = models.CharField(max_length=200)
    sector = models.CharField(max_length=50)

    class Meta:
        ordering = ['symbol']
        verbose_name_plural = 'companies'

    def __str__(self):
        return self.symbol


class NewsArticle(models.Model):
    CATEGORY_CHOICES = [
        ('NEPSE', 'Stock Market'),
        ('BANKING', 'Banking & Interest Rates'),
        ('MACRO', 'Macroeconomy & Policy'),
        ('BUSINESS', 'Startups & Corporate'),
        ('GLOBAL', 'Global Impact on Nepal'),
    ]
    
    IMPACT_CHOICES = [
        ('HIGH', 'High Impact'),
        ('MEDIUM', 'Medium Impact'),
        ('LOW', 'Low Impact'),
    ]

    EVENT_CHOICES = [
        ('EARNINGS', 'Quarterly or annual results'),
        ('DIVIDEND', 'Dividend or bonus shares'),
        ('RIGHT_SHARE', 'Right share issue'),
        ('BOOK_CLOSURE', 'Book closure'),
        ('AGM', 'General meeting'),
        ('IPO', 'IPO, FPO or auction'),
        ('MERGER', 'Merger or acquisition'),
        ('MARKET', 'Index, price or turnover movement'),
        ('POLICY', 'Regulation or monetary policy'),
        ('OTHER', 'Anything else'),
    ]

    original_url = models.URLField(unique=True)
    publisher_name = models.CharField(max_length=50)
    headline = models.CharField(max_length=200)
    article_summary = models.TextField()
    category = models.CharField(max_length= 20, choices = CATEGORY_CHOICES)
    key_takeaway = models.CharField(max_length=200)
    # Nepali version. Blank on articles saved before it was added; clients then
    # show the English one.
    headline_ne = models.CharField(max_length=300, blank=True, default='')
    article_summary_ne = models.TextField(blank=True, default='')
    key_takeaway_ne = models.CharField(max_length=300, blank=True, default='')
    impact_level = models.CharField(max_length=10, choices=IMPACT_CHOICES)
    event_type = models.CharField(max_length=20, choices=EVENT_CHOICES, default='OTHER')
    companies = models.ManyToManyField(Company, related_name='articles', blank=True)
    summarized_by = models.CharField(max_length=50, blank=True, default='', help_text='Gemini model')
    # When the publisher released the story (falls back to scrape time if the
    # portal exposes no date). Drives feed ordering and the rolling windows.
    published_date = models.DateTimeField()
    # When our pipeline first ingested it. Drives the dedup lookback window.
    scraped_at = models.DateTimeField(auto_now_add=True)
    related_sources = models.JSONField(null=True, blank=True)

    class Meta:
        ordering = ['-published_date']
        indexes = [
            models.Index(fields=['-published_date']),
            models.Index(fields=['category', '-published_date']),
            models.Index(fields=['impact_level']),
            models.Index(fields=['-scraped_at']),
        ]

    def __str__(self):
        return f"[{self.category}] - {self.headline[:30]}"

