FROM python:3.14-slim

# CPython gh-158313 fixes stale TLS errors on reused threads.
RUN python -c 'import sys; assert sys.version_info >= (3, 14, 11), "Python 3.14.11 or newer required"'

LABEL org.opencontainers.image.source="https://github.com/jonfairbanks/sre-agent"

WORKDIR /app

# Install helm
RUN apt-get update && apt-get install -y --no-install-recommends curl ca-certificates \
    && curl -fsSL https://raw.githubusercontent.com/helm/helm/main/scripts/get-helm-3 | bash \
    && apt-get remove -y curl && apt-get autoremove -y && rm -rf /var/lib/apt/lists/*

# Install dependencies first (layer cache)
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Copy application code
COPY . .

# Non-root user for security
RUN useradd -m -u 1000 srebot && chown -R srebot:srebot /app
USER srebot

EXPOSE 8080

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
  CMD python -c "import urllib.request; urllib.request.urlopen('http://localhost:8080/health')"

CMD ["python", "-m", "uvicorn", "api:app", "--host", "0.0.0.0", "--port", "8080", "--timeout-graceful-shutdown", "30"]
