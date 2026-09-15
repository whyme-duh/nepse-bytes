from django.shortcuts import render
from django.utils import timezone
from rest_framework import generics, status
from .models import NewsArticle
from . serializers import NewsArticleSerializer
from rest_framework.pagination import PageNumberPagination
from rest_framework.renderers import JSONRenderer
from rest_framework.parsers import JSONParser
from rest_framework.views import APIView
from rest_framework.response import Response
from drf_spectacular.utils import extend_schema, OpenApiParameter, OpenApiTypes

class StandardResultsPagination(PageNumberPagination):
    page_size = 10
    page_size_query_param = "page_size"
    max_page_size = 50

class FeaturedNepseByteView(APIView):
    """
    Retrieves ALL of today's HIGH impact articles to feature in the Hero section,
    allowing the list to accumulate throughout the day.
    """
    
    @extend_schema(
        summary="Retrieve daily featured bytes",
        description="Returns ALL of today's HIGH impact articles. Pass category='ALL' or leave empty for all categories.",
        parameters=[
            OpenApiParameter(
                name='category', 
                type=OpenApiTypes.STR, 
                location=OpenApiParameter.QUERY, 
                description="Filter by category (e.g., NEPSE, ALL)", 
                required=False
            )
        ],
        responses={200: NewsArticleSerializer(many=True)}
    )
    def get(self, request, *args, **kwargs):
        category = request.query_params.get('category', None)
        
        # 1. Get today's date
        today = timezone.localtime().date()
        daily_queryset = NewsArticle.objects.filter(published_date__date=today)
        
        if category and category.upper() != 'ALL':
            daily_queryset = daily_queryset.filter(category=category.upper())
            
        # 2. Accumulator: Grab ALL of today's HIGH impact news (Removed the [:5] limit)
        featured_articles = list(
            daily_queryset.filter(impact_level='HIGH').order_by('-published_date')
        )

        # 3. Fallback 1: If there is no HIGH impact news yet today, 
        # show up to 5 regular articles from today just so the UI isn't completely empty.
        if not featured_articles:
            featured_articles = list(
                daily_queryset.order_by('-published_date')[:5]
            )

        # 4. Ultimate Fallback: If the day just started (e.g., 6:00 AM) and there is 
        # absolutely zero news today, grab a few past HIGH impact articles.
        if not featured_articles:
            fallback_qs = NewsArticle.objects.filter(impact_level='HIGH').order_by('-published_date')
            if category and category.upper() != 'ALL':
                fallback_qs = fallback_qs.filter(category=category.upper())
            featured_articles = list(fallback_qs[:5])

        serializer = NewsArticleSerializer(featured_articles, many=True)
        return Response(serializer.data, status=status.HTTP_200_OK)


class NewsFeedListView(generics.ListAPIView):
    serializer_class = NewsArticleSerializer
    pagination_class = StandardResultsPagination
    # renderer_classes = [JSONRenderer]
    parser_classes = [JSONParser]

    # this is for the documentation of API
    @extend_schema(
        summary="Retrieve paginated news feed",
        description="Returns bite-sized AI summarized news cards, newest first.",
        parameters=[
            OpenApiParameter(
                name='category',
                type=OpenApiTypes.STR,
                location=OpenApiParameter.QUERY,
                description='Filter by category (e.g., NEPSE, BANKING, MACRO, BUSINESS, GLOBAL)',
                required=False
            ),
            OpenApiParameter(
                name='impact',
                type=OpenApiTypes.STR,
                location=OpenApiParameter.QUERY,
                description='Filter by impact level (HIGH, MEDIUM, LOW)',
                required=False
            ),
        ]
    )

    def get(self, request, *args, **kwargs):
        return super().get(request, *args, **kwargs)

    def get_queryset(self):
        self.queryset = NewsArticle.objects.all().order_by('-published_date')
        category = self.request.query_params.get('category', None)
        impact = self.request.query_params.get('impact_level', None)
        if category:
            self.queryset = self.queryset.filter(category=category.upper())
        if impact:
            self.queryset = self.queryset.filter(impact_level=impact.upper())

        return self.queryset