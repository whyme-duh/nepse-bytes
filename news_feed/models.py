from django.db import models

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

    original_url = models.URLField(unique=True)
    publisher_name = models.CharField(max_length=50)
    headline = models.CharField(max_length=200)
    article_summary = models.TextField()
    category = models.CharField(max_length= 20, choices = CATEGORY_CHOICES)
    key_takeaway = models.CharField(max_length=200)
    impact_level = models.CharField(max_length=10, choices=IMPACT_CHOICES)
    published_date = models.DateTimeField(auto_now_add=True)
    related_sources = models.JSONField(null=True, blank=True)

    class Meta:
        ordering = ['-published_date']
        indexes = [
            models.Index(fields=['-published_date']),
            models.Index(fields=['-category' , '-published_date']),
            models.Index(fields=['impact_level']),
        ]

    def __str__(self):
        return f"[{self.category}] - {self.headline[:30]}"

