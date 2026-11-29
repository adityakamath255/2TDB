FROM python:3.14.8-slim-trixie
COPY --from=ghcr.io/astral-sh/uv:0.13.6 /uv /bin/uv
# on or off: whether the image holds the embedding model and serves /search
ARG SEARCH=on
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy FASTEMBED_CACHE_PATH=/app/models \
    PY2TDB_SEARCH=$SEARCH
WORKDIR /app
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-dev --no-install-project \
    $(test "$SEARCH" = on && echo --extra search)
COPY README.md ./
COPY src ./src
RUN uv sync --locked --no-dev $(test "$SEARCH" = on && echo --extra search)
RUN test "$SEARCH" = off \
    || /app/.venv/bin/python -c 'from py2tdb.embedding import Embedder; Embedder()'
USER 1000
EXPOSE 8000
CMD ["/app/.venv/bin/uvicorn", "--factory", "py2tdb.api:from_environment", "--host", "0.0.0.0", "--port", "8000"]
