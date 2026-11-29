"""Embeds every fact that has no embedding yet, for every tenant: run it after
turning search on for a database whose facts were committed with it off.

    python -m py2tdb.embedding OWNER_DATABASE_URL

The URL must log in as the database owner, since the app role sees one
tenant at a time.
"""

import argparse
from collections.abc import Sequence

import psycopg
from fastembed import TextEmbedding

from py2tdb.store import embed_missing

# embeddings.embedding in schema.sql has this model's dimensions
MODEL = "sentence-transformers/all-MiniLM-L6-v2"


class Embedder:
    """Embeds text with MODEL, fetched to FASTEMBED_CACHE_PATH on first use."""

    def __init__(self) -> None:
        self._model = TextEmbedding(MODEL, threads=1)

    def __call__(self, texts: Sequence[str]) -> list[list[float]]:
        return [vector.tolist() for vector in self._model.embed(list(texts))]


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("database_url")
    args = parser.parse_args()

    with psycopg.connect(args.database_url, autocommit=True) as connection:
        print(f"facts embedded: {embed_missing(connection, Embedder())}")


if __name__ == "__main__":
    main()
