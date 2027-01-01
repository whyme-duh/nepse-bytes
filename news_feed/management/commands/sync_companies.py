from django.core.management.base import BaseCommand

from news_feed.companies import sync_companies


class Command(BaseCommand):
    help = "Loads the companies listed on NEPSE, so articles can be tagged with their symbols."

    def handle(self, *args, **options):
        self.stdout.write(self.style.SUCCESS(f"Synced {sync_companies()} companies."))
