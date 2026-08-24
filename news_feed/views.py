from django.shortcuts import render
from rest_framework import generics
from .models import NewsArticle
from . serializers import NewsArticleSerializer
from rest_framework.pagination import PageNumberPagination
from rest_framework.renderers import JSONRenderer
from rest_framework.parsers import JSONParser

class StandardResultsPagination(PageNumberPagination):
    page_size = 10
    page_size_query_param = "page_size"
    max_page_size = 50

class NewsFeedListView(generics.ListAPIView):
    serializer_class = NewsArticleSerializer
    pagination_class = StandardResultsPagination
    renderer_classes = [JSONRenderer]
    parser_classes = [JSONParser]

    def get_queryset(self):
        self.queryset = NewsArticle.objects.all().order_by('-published_date')
        category = self.request.query_params.get('category', None)
        if category:
            self.queryset = self.queryset.filter(category=category.upper())
        return self.queryset