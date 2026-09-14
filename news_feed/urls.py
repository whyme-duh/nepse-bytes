from django.urls import path
from .views import FeaturedNepseByteView, NewsFeedListView

urlpatterns = [
    path('feed/', NewsFeedListView.as_view(), name='news-feed'),
    path('featured/', FeaturedNepseByteView.as_view(), name='featured-nepse-byte'),
]