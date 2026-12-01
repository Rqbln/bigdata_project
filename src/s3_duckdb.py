"""Connexion DuckDB vers le S3 d'Onyxia (ou le SeaweedFS local), à partir des variables du service."""
import os
from urllib.parse import urlparse

import duckdb


def bucket() -> str:
    return os.environ.get("LAB_BUCKET_NAME") or os.environ["KUBERNETES_NAMESPACE"]


def base_uri() -> str:
    return f"s3://{bucket()}/{os.environ.get('PROJECT_PREFIX', 'project/openflights')}"


def connect(database: str = ":memory:") -> duckdb.DuckDBPyConnection:
    url = os.environ.get("S3_ENDPOINT_URL") or f"https://{os.environ['AWS_S3_ENDPOINT']}"
    endpoint = urlparse(url)

    def q(value: str) -> str:
        return "'" + (value or "").replace("'", "''") + "'"

    con = duckdb.connect(database)
    con.execute("INSTALL httpfs; LOAD httpfs; SET TimeZone = 'UTC';")
    con.execute(f"""
        CREATE OR REPLACE SECRET s3_project (
            TYPE s3, PROVIDER config,
            KEY_ID {q(os.environ['AWS_ACCESS_KEY_ID'])},
            SECRET {q(os.environ['AWS_SECRET_ACCESS_KEY'])},
            SESSION_TOKEN {q(os.environ.get('AWS_SESSION_TOKEN', ''))},
            REGION {q(os.environ.get('AWS_DEFAULT_REGION', 'us-east-1'))},
            ENDPOINT {q(endpoint.netloc)},
            URL_STYLE 'path',
            USE_SSL {str(endpoint.scheme == 'https').lower()}
        )""")
    return con
