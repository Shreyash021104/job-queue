FROM python:3.13-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1
WORKDIR /srv

COPY requirements.txt .
RUN pip install -r requirements.txt

COPY app ./app
COPY scripts ./scripts
COPY examples ./examples

# Run as an unprivileged user.
RUN useradd --create-home --uid 10001 qforge
USER qforge

ENV API_HOST=0.0.0.0 API_PORT=8090
EXPOSE 8090
ENTRYPOINT ["python", "-m", "app"]
CMD ["api"]
