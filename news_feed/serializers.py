from rest_framework import serializers
from . models import NewsArticle

class NewsArticleSerializer(serializers.ModelSerializer):
    class Meta:
        model = NewsArticle
        fields =[
            'id',
            'original_url',
            'publisher_name',
            'headline',
            'article_summary',
            'category',
            'key_takeaway',
            'impact_level',
            'published_date'
        ]