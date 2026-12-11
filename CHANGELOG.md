# Changelog

All notable changes to this project will be documented in this file.

## Unreleased

- Documented `Engine.read(...)` source paths and database URL syntax, and
  `Engine.write(...)` destination paths and URLs.
- Expanded the API reference to cover the package-level helpers, engine methods,
  GataFrame methods and properties, and exported schema models.

## 0.1.10

- Bumped package/build version from `0.1.9` to `0.1.10`.

## 0.1.8

- Fix error with duckdb>2
- Bumped package/build version from `0.1.6` to `0.1.8`.
  
## 0.1.6 - Unreleased

- Added `Engine.create_function(...)` to register Python scalar functions with typed
  DuckDB signatures.
- Preserved `chunk_size` compatibility in the package-level `write(...)` helper.
- Improved column expression handling in `GataFrame.withColumn(...)` when dictionary
  expressions reference existing columns.
- Fixed `GataFrame.as_type(...)` and `toPandasOrGeoPandas(...)` behavior on empty
  relations.
- Updated source-format canonical naming and CRS transform behavior in `Engine`.
- Refreshed third-party license inventory metadata.
- Bumped package/build version from `0.1.5` to `0.1.6`.

## 0.1.5

## 0.1.3 - 2026-09-08

- Aligned GitHub Actions workflows with the configreader flow and analogous file names:
  - `all.yml`
  - `ci.yml`
  - `fast_ci.yml`
  - `quality.yml`
  - `create-release.yml`
  - `create-release-whl.yml`
  - `release.yml`
- Bumped package/build version from `0.1.2` to `0.1.3`.

## 0.1.4

- Added repository Copilot instructions in `.github/copilot-instructions.md` aligned with project governance for versioning, docs, changelog, manifest, and licensing updates.
- Added third-party licensing artifacts generated from dependencies declared in `pyproject.toml`: `THIRD_PARTY_NOTICES.md`, `licenses/third_party/summary.tsv`, and archived package license files under `licenses/third_party/packages/`.
- Updated `MANIFEST.in` to include third-party notices and license inventory artifacts in source distributions.
- Documented `Engine.read(...)` format alias normalization in README and API docs (for example `pq` -> Parquet, `db3` -> SQLite).
- Added `Engine.read(...)` support for in-memory dictionary and list sources.
- Added `GataFrame.pandasDType` property for pandas dtype introspection.
- Normalized explicit `format=` aliases in `Engine.read(...)` using canonical format keys.

## 0.1.0 - 2026-09-02

- Prepared the package for the future `andreagemma/gataframe` GitHub repository.
- Moved the import package to `src/gataframe`.
- Added project metadata, CI/release workflows, documentation, tests, and MIT
  license information for GataFrame.
- Fixed valid `GataFrame` column operations that were rejected by overly broad
  assertion checks.
- Removed the serializer helper from the public package and documentation.
