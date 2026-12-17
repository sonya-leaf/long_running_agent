ARG PYTHON_IMAGE=python:3.13.5-slim-bookworm
FROM ${PYTHON_IMAGE}

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    HARNESS_DATA_DIR=/app/data

WORKDIR /app

COPY requirements.txt ./
RUN python -m pip install -r requirements.txt && python -m pip check

RUN groupadd --gid 1000 app \
    && useradd --uid 1000 --gid app --create-home --shell /usr/sbin/nologin app

COPY pyproject.toml Makefile README.md ./
COPY src ./src
COPY experiments ./experiments
COPY tests ./tests

RUN mkdir -p /app/data && chown -R app:app /app

USER app

EXPOSE 8000
CMD ["python", "-m", "src.api_server"]
