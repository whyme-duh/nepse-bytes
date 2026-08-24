import os
from celery import Celery

os.environ.setdefault('DJANGO_SETTINGS_MODULE', 'nepse_bytes.settings')

app = Celery('nepse_bytes')

# Load configuration from Django settings with 'CELERY_' prefix.
app.config_from_object('django.conf:settings', namespace='CELERY')

# Auto-discover tasks in all installed apps (looks for tasks.py)
app.autodiscover_tasks()

@app.task(bind=True, ignore_result=True)
def debug_task(self):
    print(f'Request: {self.request!r}')