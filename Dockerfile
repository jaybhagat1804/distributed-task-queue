
FROM python:3.14-slim

# Python runtime configuration
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

# Application working directory
WORKDIR /app

# Create a dedicated non-root application user
RUN groupadd --system --gid 10001 dtq \
    && useradd \
        --system \
        --uid 10001 \
        --gid 10001 \
        --create-home \
        --shell /usr/sbin/nologin \
        dtq

# Install production dependencies
COPY requirements.txt .

RUN python -m pip install --no-cache-dir \
        -r requirements.txt \
    && python -m pip check

# Copy application modules
COPY api/ ./api/
COPY common/ ./common/
COPY worker/ ./worker/
COPY scheduler/ ./scheduler/
COPY reaper/ ./reaper/

# Copy monitoring dashboard
COPY dashboard/ ./dashboard/

# Run application as a non-root user
USER 10001:10001

# Document the API port
EXPOSE 8000

# Default container startup command
CMD ["python", "-m", "uvicorn", "api.main:app", "--host", "0.0.0.0", "--port", "8000"]
