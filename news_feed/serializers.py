from rest_framework import serializers
from . models import Company, NewsArticle

class CompanySerializer(serializers.ModelSerializer):
    class Meta:
        model = Company
        fields = ['symbol', 'name', 'sector']

class NewsArticleSerializer(serializers.ModelSerializer):
    # Always a list, never null: clients map over this directly, and legacy
    # rows predate the field. Carries the other portals that ran the same story.
    related_sources = serializers.SerializerMethodField()

    companies = CompanySerializer(many=True, read_only=True)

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
            'headline_ne',
            'article_summary_ne',
            'key_takeaway_ne',
            'impact_level',
            'event_type',
            'companies',
            'published_date',
            'related_sources'
        ]

    def get_related_sources(self, obj) -> list[dict]:
        return obj.related_sources or []