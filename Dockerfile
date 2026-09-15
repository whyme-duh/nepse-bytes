FROM python:3.12-slim

# Prevent Python from writing .pyc files and enable unbuffered logging
ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1

# Set the working directory
WORKDIR /app

# Install system dependencies (build tools, curl for healthchecks, postgres client libs)
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    libpq-dev \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Install Python dependencies
COPY requirements.txt /app/
RUN pip install --no-cache-dir --upgrade pip && \
    pip install --no-cache-dir -r requirements.txt

RUN pip install gunicorn whitenoise

# Copy the rest of the Django project files
COPY . /app/

# Expose port 8000 for the Django web server
EXPOSE 8000

# Default command (overridden by docker-compose for workers/beat)
CMD ["gunicorn", "--bind", "0.0.0.0:8000", "--workers", "3", "nepse_bytes.wsgi:application"]