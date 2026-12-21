# Third-Party Notices

Versioned provenance, attribution, and licensing inventory for AirSQL.

| Field | Value |
| --- | --- |
| Inventory version | 1.0 |
| Baseline AirSQL version | 0.19.3 (base commit `af8cfe50`) |
| Last verified | 2026-12-20 |
| AirSQL license | MIT (`LICENSE`, Copyright (c) 2025 Carlos Eduardo Magalhães) |

## 1. Distribution Boundary

AirSQL distinguishes between what is redistributed in published Python packages,
what lives in the repository or static documentation site, and what is installed
separately by users.

### 1.1 Distributed Python Packages (PyPI wheel and sdist)

AirSQL is built with `uv_build` (metadata version 2.4). The published wheel and
source distribution contain only first-party AirSQL code and metadata:

- **Wheel**: `airsql/**/*.py` (48 files) plus `airsql-<version>.dist-info/`
  (`METADATA`, `WHEEL`, `RECORD`, `entry_points.txt`, and `licenses/LICENSE` and
  `licenses/THIRD_PARTY_NOTICES.md`).
- **Sdist**: `PKG-INFO`, `pyproject.toml`, `pyproject.toml.orig`, `README.md`,
  `LICENSE`, `THIRD_PARTY_NOTICES.md`, and `src/airsql/**/*.py` (48 files).

No vendored or adapted third-party Python code, no bundled fonts, no product
binaries, and no Apache-2.0 `NOTICE`-bearing code are redistributed inside the
wheel or the sdist. Both archives declare `License-Expression: MIT` and include
`LICENSE` and `THIRD_PARTY_NOTICES.md` as `License-File` entries.

### 1.2 Repository and Static Documentation Site

The repository and the documentation site built with Zensical (`zensical build`)
carry documentation-only third-party assets:

- **Self-hosted fonts**: `docs/assets/fonts/inter-latin.woff2` and
  `docs/assets/fonts/jetbrains-mono-latin.woff2`, published alongside their
  license files (`docs/assets/fonts/LICENSE-Inter.txt` and
  `docs/assets/fonts/LICENSE-JetBrainsMono.txt`) and copied to `site/assets/fonts/`
  by Zensical. Fonts are loaded locally with `@font-face`; there are no external
  CDN font loads.
- **Rendered brand assets**: `docs/assets/brand/airsql-lockup*.svg` contain glyph
  outlines from Inter Medium and JetBrains Mono Bold, and
  `docs/assets/brand/og-image.png` is rendered locally via `tools/og/render.sh`.
  Under SIL OFL-1.1 Section 5, the OFL requirement for Font Software does not
  apply to documents or graphics created using the fonts.
- **Documentation tooling**: Zensical (MIT) generates Material theme assets at
  static-site build time (`site/`) rather than vendoring them in git.

None of these documentation assets are included in the Python wheel or sdist.

### 1.3 External Runtime and Optional Integrations

Runtime dependencies, optional extras, and build tooling are declared in
`pyproject.toml` and installed separately by the user's package manager. They are
never bundled or redistributed inside AirSQL's wheel or sdist and retain their own
upstream license terms.

## 2. Versioned Inventory

### 2.1 Bundled or Adapted Source Code

**None.** `src/airsql/**` (48 files, 49,634 lines), `tests/**` (56 Python files,
including 50 `test_*.py` test modules), `tools/og/**` (2 files), and `overrides/**` (5 templates extending Zensical's
Material theme `base.html`) contain no vendored, bundled, or adapted third-party
source code or binaries. All third-party library usage is through published
imports and APIs only — SQLGlot is used strictly via published APIs behind AirSQL's
internal `src/airsql/analysis/_adapter.py` adapter and is never vendored or copied.
No root `NOTICE` file is currently required or distributed.

### 2.2 Bundled Third-Party Assets (Repository and Documentation Site Only)

| Artifact | Scope | Origin URL | Version / Revision & SHA-256 | Modifications | Copyright Holder(s) | License | Applicable License / NOTICE File |
| --- | --- | --- | --- | --- | --- | --- | --- |
| `docs/assets/fonts/inter-latin.woff2` (48,256 B) | Repository and docs site only (not in wheel/sdist) | https://github.com/rsms/inter | Embedded `Version 4.001;git-66647c0bb` (Unique ID `4.001;RSMS;Inter-Regular`); added in commit `b43d5ff35d01c39b51729b2f677e439ad1fd3895` (2026-11-19); SHA-256 `3100e775e8616cd2611beecfa23a4263d7037586789b43f035236a2e6fbd4c62` | Latin-subset variable WOFF2 binary used unmodified from upstream distribution | Copyright (c) 2016 The Inter Project Authors (https://github.com/rsms/inter) | OFL-1.1 (SIL Open Font License 1.1) | `docs/assets/fonts/LICENSE-Inter.txt` (4,380 B, SHA-256 `262481e844521b326f5ecd053e59b98c8b2da78c8ee1bdbb6e8174305e54935a`), also published at `site/assets/fonts/LICENSE-Inter.txt` |
| `docs/assets/fonts/jetbrains-mono-latin.woff2` (31,432 B) | Repository and docs site only (not in wheel/sdist) | https://github.com/JetBrains/JetBrainsMono | Embedded `Version 2.211` (Unique ID `2.211;JB;JetBrainsMono-Regular`); added in commit `b43d5ff35d01c39b51729b2f677e439ad1fd3895` (2026-11-19); SHA-256 `83c005d49d8a6a50474c73a5a36ac0468076e9c4a29da7bdb14995d80560a5be` | Latin-subset variable WOFF2 binary used unmodified from upstream distribution | Copyright 2020 The JetBrains Mono Project Authors (https://github.com/JetBrains/JetBrainsMono) | OFL-1.1 (SIL Open Font License 1.1) | `docs/assets/fonts/LICENSE-JetBrainsMono.txt` (4,399 B, SHA-256 `a76abf002c49097d146e86740a3105a5d00450b1592e820a1109a8c5680cd697`), also published at `site/assets/fonts/LICENSE-JetBrainsMono.txt` |

Both fonts remain unmodified and retain their upstream SIL OFL-1.1 license files.
No Apache-2.0 code or assets are currently bundled, so no root `NOTICE` file is
required.

## 3. External Dependencies and Optional Integrations (Not Redistributed)

All entries below are declared in `pyproject.toml`, installed separately by the
package manager, and retain their own upstream licenses and terms. Apache-2.0 code
and optional external binaries are not bundled into AirSQL.

### Direct Runtime Dependencies (`[project].dependencies`)

| Package | Declared constraint | Role / 1.0.0 boundary | Upstream | License |
| --- | --- | --- | --- | --- |
| `apache-airflow-providers-common-sql` | `>=1.31.0` | Minimal core (required through `1.0.0`) | https://github.com/apache/airflow | Apache-2.0 |
| `pydantic` | `>=2.12.5` | Minimal core (required through `1.0.0`) | https://github.com/pydantic/pydantic | MIT |
| `minijinja` | `>=3.1.0` | Minimal core (required through `1.0.0`) | https://github.com/mitsuhiko/minijinja | Apache-2.0 |
| `apache-airflow-providers-postgres` | `>=6.5.4` | `0.20.x` compatibility default → optional `postgres` extra in `1.0.0` | https://github.com/apache/airflow | Apache-2.0 |
| `apache-airflow-providers-google` | `>=19.5.0` | `0.20.x` compatibility default → optional `bigquery` (alias `google`) extra in `1.0.0` | https://github.com/apache/airflow | Apache-2.0 |
| `pandas` | `>=3.0.1` | `0.20.x` compatibility default → optional `dataframe` (alias `pandas`) extra in `1.0.0` | https://github.com/pandas-dev/pandas | BSD-3-Clause |
| `pyarrow` | `>=23.0.1` | `0.20.x` compatibility default → optional `dataframe` (alias `pandas`) extra in `1.0.0` | https://github.com/apache/arrow | Apache-2.0 |
| `sqlalchemy` | `>=2.0.0` | `0.20.x` compatibility default → optional `postgres` extra in `1.0.0` | https://www.sqlalchemy.org | MIT |
| `psycopg[binary,pool]` | `>=3.3.0` | `0.20.x` compatibility default → optional `postgres` extra in `1.0.0` | https://github.com/psycopg/psycopg | LGPL-3.0-only |
| `db-dtypes` | `>=1.4.4` | `0.20.x` compatibility default → optional `bigquery` (alias `google`) extra in `1.0.0` | https://github.com/googleapis/google-cloud-python/tree/main/packages/db-dtypes | Apache-2.0 |

During the `0.20.x` compatibility period, bare `airsql` keeps all existing default
dependencies installed so existing DAGs do not break in a minor release. Starting
in `1.0.0`, bare `airsql` installs only the minimal core
(`apache-airflow-providers-common-sql`, `pydantic`, `minijinja`) and the other
dependencies become strictly opt-in extras.

### Optional Runtime Extras (`[project.optional-dependencies]`)

| Extra | Package | Declared constraint | Upstream | License |
| --- | --- | --- | --- | --- |
| `postgres` | `apache-airflow-providers-postgres` | `>=6.5.4` | https://github.com/apache/airflow | Apache-2.0 |
| `postgres` | `psycopg[binary,pool]` | `>=3.3.0` | https://github.com/psycopg/psycopg | LGPL-3.0-only |
| `postgres` | `sqlalchemy` | `>=2.0.0` | https://www.sqlalchemy.org | MIT |
| `bigquery` | `apache-airflow-providers-google` | `>=19.5.0` | https://github.com/apache/airflow | Apache-2.0 |
| `bigquery` | `db-dtypes` | `>=1.4.4` | https://github.com/googleapis/google-cloud-python/tree/main/packages/db-dtypes | Apache-2.0 |
| `google` (alias of `bigquery`) | `apache-airflow-providers-google` | `>=19.5.0` | https://github.com/apache/airflow | Apache-2.0 |
| `google` (alias of `bigquery`) | `db-dtypes` | `>=1.4.4` | https://github.com/googleapis/google-cloud-python/tree/main/packages/db-dtypes | Apache-2.0 |
| `dataframe` | `pandas` | `>=3.0.1` | https://github.com/pandas-dev/pandas | BSD-3-Clause |
| `dataframe` | `pyarrow` | `>=23.0.1` | https://github.com/apache/arrow | Apache-2.0 |
| `pandas` (alias of `dataframe`) | `pandas` | `>=3.0.1` | https://github.com/pandas-dev/pandas | BSD-3-Clause |
| `pandas` (alias of `dataframe`) | `pyarrow` | `>=23.0.1` | https://github.com/apache/arrow | Apache-2.0 |
| `openlineage` | `apache-airflow-providers-openlineage` | `>=2.10.0` | https://github.com/apache/airflow | Apache-2.0 |
| `analysis` | `sqlglot` | `>=30.40.0` | https://github.com/tobymao/sqlglot | MIT |
| `trino` | `apache-airflow-providers-trino` | `>=6.4.0` | https://github.com/apache/airflow | Apache-2.0 |
| `duckdb` | `duckdb` | `>=1.4.4` | https://github.com/duckdb/duckdb | MIT |
| `datafusion` | `datafusion` | `>=50.0.0` | https://github.com/apache/datafusion-python | Apache-2.0 |
| `polars` | `polars` | `>=1.26.0` | https://github.com/pola-rs/polars | MIT |
| `all` | `apache-airflow-providers-postgres` | `>=6.5.4` | https://github.com/apache/airflow | Apache-2.0 |
| `all` | `psycopg[binary,pool]` | `>=3.3.0` | https://github.com/psycopg/psycopg | LGPL-3.0-only |
| `all` | `sqlalchemy` | `>=2.0.0` | https://www.sqlalchemy.org | MIT |
| `all` | `apache-airflow-providers-google` | `>=19.5.0` | https://github.com/apache/airflow | Apache-2.0 |
| `all` | `db-dtypes` | `>=1.4.4` | https://github.com/googleapis/google-cloud-python/tree/main/packages/db-dtypes | Apache-2.0 |
| `all` | `pandas` | `>=3.0.1` | https://github.com/pandas-dev/pandas | BSD-3-Clause |
| `all` | `pyarrow` | `>=23.0.1` | https://github.com/apache/arrow | Apache-2.0 |
| `all` | `apache-airflow-providers-openlineage` | `>=2.10.0` | https://github.com/apache/airflow | Apache-2.0 |
| `all` | `sqlglot` | `>=30.40.0` | https://github.com/tobymao/sqlglot | MIT |
| `all` | `apache-airflow-providers-trino` | `>=6.4.0` | https://github.com/apache/airflow | Apache-2.0 |
| `all` | `duckdb` | `>=1.4.4` | https://github.com/duckdb/duckdb | MIT |
| `all` | `datafusion` | `>=50.0.0` | https://github.com/apache/datafusion-python | Apache-2.0 |
| `all` | `polars` | `>=1.26.0` | https://github.com/pola-rs/polars | MIT |

Optional extras are user-selected and not installed by default (except during the
`0.20.x` compatibility period described above, where their packages remain in the
default dependency list). Starting in `1.0.0`, only the minimal core is installed
by bare `airsql`. No unimplemented placeholder extras are declared; verify installed
distribution metadata for the exact release in use.

### Build and Development / Documentation Tooling

| Scope | Package | Declared constraint | License |
| --- | --- | --- | --- |
| `[build-system]` | `uv_build` | `>=0.13.0,<0.14` | Apache-2.0 OR MIT (build-time backend only) |
| `[dependency-groups].dev` | `apache-airflow[google,standard]` | `>=3.4.1` | Apache-2.0 |
| `[dependency-groups].dev` | `mkdocstrings-python` | `>=2.0.11` | ISC |
| `[dependency-groups].dev` | `pygments` | `>=2.21.0` | BSD-2-Clause |
| `[dependency-groups].dev` | `pymdown-extensions` | `>=14.0` | MIT |
| `[dependency-groups].dev` | `pytest` | `>=9.2.0` | MIT |
| `[dependency-groups].dev` | `ruff` | `>=0.17.7` | MIT |
| `[dependency-groups].dev` | `sqlglot` | `>=30.40.0` | MIT |
| `[dependency-groups].dev` | `testcontainers[postgres]` | `>=4.15.0` | Apache-2.0 |
| `[dependency-groups].dev` | `ty` | `>=1.4.0` | MIT |
| `[dependency-groups].dev` | `zensical` | `>=0.1.6` | MIT |

## 4. Provenance, Attribution and Contribution Review Policy

- **AirSQL license**: AirSQL remains MIT-licensed (`LICENSE`). This document is
  supplemental provenance and does not alter the AirSQL license.
- **SQLGlot**: SQLGlot is MIT-licensed. Prefer its published APIs. If any SQLGlot
  code is ever adapted or wrapped, retain the MIT copyright and license attribution
  alongside dedicated regression tests, and favor an upstream fix or a narrow
  adapter over maintaining a fork.
- **Apache-2.0 and optional binaries**: Apache-2.0 code and optional external
  binaries retain their own terms. If Apache-2.0 code is ever bundled or adapted
  into AirSQL, add it to this inventory, preserve upstream license headers and any
  upstream `NOTICE` file (introducing a root `NOTICE` file listed in
  `pyproject.toml` `license-files`), and document modifications clearly.
- **No sibling-repository license inference**: Never infer the license of a
  package, binary, or distribution from a sibling repository, organization, or
  parent project; verify the exact license and notices of the specific artifact
  and release being used.
- **Mandatory review of ambiguous or restricted artifacts**: Any third-party code,
  asset, font, schema, or binary with an unclear, dual, source-available, copyleft,
  or non-OSI license requires explicit maintainer review before inclusion.
- **Default non-vendoring rule**: Do not vendor `ingestr` (FSL — Functional Source
  License), `dbt Fusion` (ELv2 — Elastic License 2.0), or third-party product
  binaries by default. Any future integration with such tools must remain an
  optional, external, user-installed runtime integration rather than bundled code
  or binaries.
- **Maintenance and packaging verification checklist**: When adding or updating any
  bundled asset or adapted code, update `THIRD_PARTY_NOTICES.md`, keep
  `pyproject.toml` `license-files` synchronized, and verify with `uv build` and
  `uv run pytest tests/test_packaging_notices.py -q`.
