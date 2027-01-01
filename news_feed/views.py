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
from datetime import timedelta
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
    # renderer_classes = [JSONRenderer]
    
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
        daily_queryset = NewsArticle.objects.filter(published_date__date=today).prefetch_related('companies')
        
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
            fallback_qs = NewsArticle.objects.filter(impact_level='HIGH').prefetch_related('companies').order_by('-published_date')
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
        description="Returns bite-sized AI summarized news cards from the last 2 months (60 days), newest first.",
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
            OpenApiParameter(
                name='symbol',
                type=OpenApiTypes.STR,
                location=OpenApiParameter.QUERY,
                description='Filter by NEPSE symbol (e.g., NABIL)',
                required=False
            ),
            OpenApiParameter(
                name='include_archived',
                type=OpenApiTypes.BOOL,
                location=OpenApiParameter.QUERY,
                description='Set to true to include news older than 2 months (defaults to false)',
                required=False
            ),
        ]
    )

    def get(self, request, *args, **kwargs):
        return super().get(request, *args, **kwargs)

    def get_queryset(self):
        # 1. Base queryset
        queryset = NewsArticle.objects.prefetch_related('companies')
        
        # 2. Extract query parameters
        category = self.request.query_params.get('category', None)
        impact = self.request.query_params.get('impact', None) # Fixed to match OpenAPI schema name
        include_archived = self.request.query_params.get('include_archived', 'false').lower() == 'true'

        # 3. Apply 60-day rolling window filter by default
        if not include_archived:
            two_months_ago = timezone.now() - timedelta(days=60)
            queryset = queryset.filter(published_date__gte=two_months_ago)

        # 4. Apply category filter (and handle frontend sending 'ALL')
        if category and category.upper() != 'ALL':
            queryset = queryset.filter(category=category.upper())
            
        # 5. Apply impact filter
        if impact:
            queryset = queryset.filter(impact_level=impact.upper())

        # 6. Apply company filter
        symbol = self.request.query_params.get('symbol', None)
        if symbol:
            queryset = queryset.filter(companies__symbol=symbol.upper())

        # 7. Return ordered queryset
        return queryset.order_by('-published_date')