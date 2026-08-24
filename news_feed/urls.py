from django.urls import path
from .views import NewsFeedListView

urlpatterns = [
    path('feed/', NewsFeedListView.as_view(), name='news-feed'),
]