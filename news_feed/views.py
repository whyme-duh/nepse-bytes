from django.shortcuts import render
from rest_framework import generics
from .models import NewsArticle
from . serializers import NewsArticleSerializer
from rest_framework.pagination import PageNumberPagination
from rest_framework.renderers import JSONRenderer
from rest_framework.parsers import JSONParser
from drf_spectacular.utils import extend_schema, OpenApiParameter, OpenApiTypes

class StandardResultsPagination(PageNumberPagination):
    page_size = 10
    page_size_query_param = "page_size"
    max_page_size = 50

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
        impact = self.request.query_params.get('impact', None)
        if category:
            self.queryset = self.queryset.filter(category=category.upper())
        if impact:
            self.queryset = self.queryset.filter(impact=impact.upper())

        return self.queryset