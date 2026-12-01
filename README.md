<p align="center">
  <a href="https://query.farm">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/logo/wordmark-dark.svg">
      <img src="https://query.farm/media-kit/logo/wordmark-light.svg" alt="Query.Farm" width="300">
    </picture>
  </a>
</p>

<h1 align="center">Query Your OpenMetadata Catalog, Lineage And Data Quality in DuckDB</h1>

<p align="center">
  <a href="https://github.com/Query-farm/vgi-openmetadata/actions/workflows/ci.yml"><img src="https://github.com/Query-farm/vgi-openmetadata/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://github.com/Query-farm/vgi-openmetadata/releases/latest"><img src="https://img.shields.io/github/v/release/Query-farm/vgi-openmetadata?sort=semver&color=45632F" alt="Latest release"></a>
  <a href="https://query.farm/products/orchard/connectors/openmetadata/"><img src="https://img.shields.io/badge/docs-Orchard-D9A441" alt="Documentation on Orchard"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-0BSD-blue" alt="License: 0BSD"></a>
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/shields/vgi-worker.svg" alt="vgi worker: query.farm" height="20"></a>
</p>

<p align="center"><b>vgi-openmetadata</b> · a <a href="https://query.farm/vgi/">VGI</a> worker by <a href="https://query.farm">Query.Farm</a></p>

Read-only SQL over an [OpenMetadata](https://open-metadata.org) server (open source) or
[Collate](https://www.getcollate.io) (managed OpenMetadata) through its REST API v1: tables and
columns, owners, tags, glossary terms, domains, table- and column-level lineage, data-quality
tests and their results, incidents, profiles, usage and queries. Every row carries
`catalog_tool = 'openmetadata'` and the column names follow the shared data-catalog vocabulary
used by [vgi-datahub](https://github.com/Query-farm/vgi-datahub), so the two catalogs combine with
`UNION ALL BY NAME`.

<p align="center">
  <a href="https://query.farm/products/orchard/connectors/openmetadata/">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://query.farm/media-kit/products/orchard/orchard-banner-dark.png">
      <img src="https://query.farm/media-kit/products/orchard/orchard-banner-light.png" alt="Documentation and hosting on Orchard: every function and table with runnable examples; run it yourself or let Query.Farm host it" width="640">
    </picture>
  </a>
</p>

## Quick start

```sql
SET allow_extension_repositories = 'allowed';

CREATE EXTENSION REPOSITORY IF NOT EXISTS query_farm
    WITH PREFIX 'https://duckdb-extensions.query.farm';

INSTALL vgi FROM query_farm;
LOAD vgi FROM query_farm;

ATTACH 'openmetadata' AS openmetadata (
  TYPE vgi,
  LOCATION 'uvx --from git+https://github.com/Query-farm/vgi-openmetadata@v0.2.0 vgi-openmetadata-worker'
);

-- Tables per schema in one service (service pushes into the search
-- query_filter)
SELECT schema, count(*) AS tables
FROM openmetadata.main.datasets
WHERE service = 'snowflake_prod'
GROUP BY schema
ORDER BY tables DESC;

-- Columns tagged PII.Sensitive
SELECT qualified_name, column_name
FROM openmetadata.main.columns
WHERE list_contains(tags, 'PII.Sensitive')
ORDER BY qualified_name, column_name;

-- Database services per platform
SELECT platform, count(*) AS services
FROM openmetadata.main.database_services
GROUP BY platform
ORDER BY services DESC;
```

## Connect to OpenMetadata

```sql
-- DuckDB 2.0
SET allow_extension_repositories = 'allowed';
CREATE EXTENSION REPOSITORY IF NOT EXISTS query_farm WITH PREFIX 'https://duckdb-extensions.query.farm';
INSTALL vgi FROM query_farm;
LOAD vgi FROM query_farm;
-- Haybarn 2.0: INSTALL vgi FROM community; LOAD vgi;

ATTACH 'openmetadata' (TYPE vgi,
  LOCATION 'uvx --from git+https://github.com/Query-farm/vgi-openmetadata@v0.2.0 vgi-openmetadata-worker');

CREATE SECRET om (
  TYPE openmetadata,
  HOST_PORT 'http://localhost:8585/api',   -- or https://<tenant>.getcollate.io/api
  TOKEN '<bot JWT>'                        -- Settings > Bots > ingestion-bot (or a personal access token)
);
```

| Secret field | Meaning |
|---|---|
| `HOST_PORT` | API root, the same `hostPort` the OpenMetadata SDK takes. `/api` is appended when missing. |
| `TOKEN` | JWT sent as `Authorization: Bearer`. Redacted in `duckdb_secrets()`; never logged or kept in scan state. |
| `UI_URL` | Optional UI root for the `url` columns (default: `HOST_PORT` without `/api`). |
| `PAGE_SIZE` | Optional `limit` / `size` per request, 1..1000 (default 100). |

HTTP 429 and 5xx responses are retried with exponential backoff that honours `Retry-After`.
The worker only issues `GET` requests.

## Documentation

- **[Orchard: Query Your OpenMetadata Catalog, Lineage And Data Quality](https://query.farm/products/orchard/connectors/openmetadata/)**: every function and table, with examples you can run, and setup for each way to run the worker (release binary, signed Docker image, or your own server).
- [Catalog reference](https://query.farm/products/orchard/connectors/openmetadata/#catalog): the full list of functions and tables with their arguments and columns.
- [What is VGI?](https://query.farm/vgi/): the protocol that connects workers like this one to DuckDB.

<p align="center">
  <a href="https://query.farm/vgi/"><img src="https://query.farm/media-kit/products/vgi/vgi-logo.png" alt="VGI: Vector Gateway Interface" width="160"></a>
</p>

## Development

```sh
make test-unit                  # pytest
make test-sql TRANSPORT=stdio   # also launch, http
make lint-explain               # vgi-lint metadata gate (100/100 at fail_on = info)
make check                      # everything
```

## License

0BSD, see [LICENSE](LICENSE). Written by [Query.Farm](https://query.farm).

Copyright 2026 Query Farm LLC - https://query.farm
