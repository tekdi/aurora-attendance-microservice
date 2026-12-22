# Aurora Attendance Service

Records attendance for Aurora: one record per user, per context (a cohort or a session) and per date. When attendance is marked for a session, the service also keeps that day's cohort attendance up to date: a learner who is present in **any** session that day is present for the day.

- **Framework**: NestJS (TypeScript)
- **Database**: PostgreSQL with TypeORM
- **Optional**: Kafka (publishes attendance created/updated/deleted events, used for reporting)
- **API docs**: Swagger at `http://localhost:3000/api-docs`

## Data model

One table, `Attendance`:

| Column | What it holds |
|---|---|
| `attendanceId` | Primary key (UUID) |
| `tenantId` | Tenant the record belongs to (from the `tenantid` header) |
| `userId` | The person whose attendance this is |
| `attendanceDate` | The date (no time) |
| `attendance` | `present`, `absent` or `on-leave` |
| `context` / `contextId` | `cohort` + cohort ID (day-level attendance) or `event` + session ID (session attendance) |
| `scope` | `self` (a facilitator's own attendance) or `Learner` |
| `remark`, `latitude`, `longitude`, `image`, `metaData`, `syncTime`, `session` | Optional details |
| `createdBy`, `updatedBy`, `createdAt`, `updatedAt` | Audit fields |

A record is identified by **tenant + user + context ID + date**: marking the same user again for the same context and date updates the existing record.

## API overview

All routes are under the `/api/v1` prefix and need two headers: `Authorization: Bearer <token>` (the user ID is read from the token) and `tenantid: <tenant-id>`.

| Method and path | Purpose |
|---|---|
| `POST /api/v1/attendance` | Create or update one record |
| `POST /api/v1/attendance/bulkAttendanceV2` | Mark attendance for many users for one date and context. For `context: "event"`, `cohortId` is required and the day's cohort attendance is updated automatically. **Use this one.** |
| `POST /api/v1/attendance/bulkAttendance` | Older bulk API (V1): does not update the day's cohort attendance |
| `POST /api/v1/attendance/list` | Search with filters (`userId`, `contextId`, `context`, `scope`, `fromDate`/`toDate` …), paging, facets and sorting |
| `DELETE /api/v1/attendance/bulkDelete` | Delete records |

## Setup

### Prerequisites
- **Node.js** 22 (the version the Dockerfile uses) and npm
- **PostgreSQL** 13 or higher (the table uses the built-in `gen_random_uuid()`), with these **manual prerequisites** (a DBA or developer does them; `db:setup` never creates databases or users):
  - an **existing, empty database** for this service;
  - a PostgreSQL user that can connect to it and create tables, types, functions, triggers and indexes in it.
- **PostgreSQL client tools** on your `PATH`, used only by `npm run db:setup`:
  - `psql` for a plain SQL dump,
  - `pg_restore` for a custom, tar or directory dump.

  Use the **same major version as your PostgreSQL server** (and not older than the `pg_dump` that produced the dump). A newer `pg_restore` can fail against an older server, for example `pg_restore` 17 against PostgreSQL 16 fails with `unrecognized configuration parameter "transaction_timeout"`. Install them with `sudo apt install postgresql-client-<version>` (Debian/Ubuntu), `brew install libpq` (macOS) or the PostgreSQL installer (Windows). Check with `psql --version` / `pg_restore --version`.
- Optional: Kafka (only for publishing attendance events)

### First-time setup
```bash
# Clone your fork of tekdi/aurora-attendance-microservice
git clone https://github.com/<your-account>/aurora-attendance-microservice.git
cd aurora-attendance-microservice

# Install dependencies
npm install

# Create your environment file, then set the POSTGRES_* values
cp .env.example .env

# Initialize the database (one time only)
npm run db:setup

# Start the service (port 3000)
npm run start:dev
```

When the service is up, the log shows `Nest application successfully started`.

### Subsequent starts
```bash
npm run start:dev
```

You do **not** need to run `npm run db:setup` again. Running it again is safe: it detects the existing tables and makes no changes.

## Database setup (`npm run db:setup`)

`db:setup` initializes an **empty** PostgreSQL database from the product database dump (schema + default records). It is meant for **first-time initialization only**. It is a separate, explicit command: the application never imports the dump, runs migrations or synchronizes the schema on startup (`synchronize` stays `false`).

> **Safety rule:** `db:setup` may create state in an empty database, but it never modifies or destroys existing state. It never drops, truncates, alters, repairs, re-creates, migrates or seeds an existing database. The only statements it sends, apart from the restore itself, are read-only catalog queries and advisory-lock calls.

It uses the same connection settings as TypeORM (`POSTGRES_HOST`, `POSTGRES_PORT`, `POSTGRES_DATABASE`, `POSTGRES_USERNAME`, `POSTGRES_PASSWORD`, read through `src/database/data-source.ts`).

### What it does
1. Validates the `POSTGRES_*` environment variables. `POSTGRES_PORT` is optional and defaults to `5432`.
2. Connects to the database.
3. Looks for existing application tables. **If any exist, it stops here and changes nothing.**
4. Validates the dump and checks that `psql` / `pg_restore` is installed.
5. Takes a PostgreSQL advisory lock so that only one `db:setup` runs at a time against the database, then **checks again for existing tables**.
6. Restores the dump in a **single transaction**: either everything is imported or nothing is.
7. Verifies that tables were created and reports the state of the TypeORM migration history.

### Existing databases are never modified
If the database contains **even one** application table or view, in **any** non-system schema (not only `public`), `db:setup` skips initialization completely:

```text
Checking existing database tables...
Existing application tables detected:
  - public.Attendance

Database already contains tables.
Skipping initialization to protect existing data.

No database changes have been made.
```

This also applies when the database is only partially initialized, is missing some tables, has a different or older schema, contains unexpected tables, or contains only the `migrations` table. In all of these cases `db:setup` does not import the dump, create or alter tables, run migrations or seeds, insert, update or delete records, or drop or truncate anything.

**Partially initialized or outdated databases need manual DBA intervention.** A DBA decides how to bring them up to date (for example with reviewed TypeORM migrations) or whether to start again with a new empty database. `db:setup` will not attempt it.

These are not counted as application tables: PostgreSQL system schemas (`pg_catalog`, `information_schema`, `pg_toast*`, `pg_temp_*`) and tables owned by extensions (for example PostGIS `spatial_ref_sys`).

To initialize from scratch, point `POSTGRES_DATABASE` at a **new empty database** that you created yourself. `db:setup` never drops or resets a database.

### Database dump
| | |
|---|---|
| Location | `database/init/` |
| Expected name | exactly **one** of `init-db.sql`, `init-db.dump`, `init-db.tar` or the directory `init-db/` |
| Supported formats | plain SQL (restored with `psql`), custom `-Fc`, tar `-Ft` or directory `-Fd` (restored with `pg_restore`) |
| Format detection | automatic, from the file contents (`PGDMP` header = custom, tar header = tar, directory with `toc.dat` = directory, anything else = plain SQL) |

The attendance dump contains the `Attendance` and `RolePermission` tables (with the `Attendance` enum types, indexes and `updatedAt` trigger) and the TypeORM `migrations` table with its record. It has no default records and no user data.

The product dump is committed as `database/init/init-db.dump` (custom format, produced with `pg_dump` 15 from a database built by `npm run migration:run`, so it can be restored with `pg_restore` 15 or newer).

**Producing or replacing the dump.** No code change is needed. Put the new file in `database/init/` under one of the expected names and remove the old one: if more than one candidate exists, `db:setup` refuses to guess. To produce it, run the migrations on a new empty database, then dump that database:

```bash
# 1. Build the schema on a new empty database (use the oldest PostgreSQL version you support, e.g. 15)
POSTGRES_DATABASE=<empty_db> npm run migration:run

# 2. Custom format (recommended: compressed, restored with pg_restore)
pg_dump --format=custom --no-owner --no-privileges -d <empty_db> -f database/init/init-db.dump

#    or plain SQL (restored with psql)
pg_dump --format=plain --no-owner --no-privileges -d <empty_db> -f database/init/init-db.sql
```

Dump requirements:
- It must contain the **schema and the default records** of a single database. Do not use `--create` or `--clean`, and use `pg_dump`, not `pg_dumpall`.
- It must be restorable in **one transaction**. Avoid `CREATE INDEX CONCURRENTLY`, `\connect` and other statements that cannot run inside a transaction block.
- Plain SQL dumps must not be gzip-compressed.
- It should include the TypeORM `migrations` table and its rows (see below).
- It must not contain real user or session data.

`pg_restore` is run with `--no-owner --no-privileges`, so restored objects belong to `POSTGRES_USERNAME`. A plain SQL dump is executed exactly as written, so produce it with `--no-owner --no-privileges`.

**Optional overrides** (in `.env`):

| Variable | Purpose |
|---|---|
| `DB_SETUP_DUMP_PATH` | Use a dump at another path instead of `database/init/init-db.*` |
| `DB_SETUP_DUMP_FORMAT` | Force `plain`, `custom`, `tar` or `directory` instead of auto-detection |
| `DB_SETUP_LOCK_TIMEOUT_SECONDS` | How long to wait for another running `db:setup` (default `300`) |

### TypeORM migrations
- `db:setup` **never runs migrations**, and `synchronize` stays `false`.
- The dump should include the TypeORM migrations table (`migrations`) with one row for **every migration whose changes are already in the dump**. Without it, `npm run migration:run` would try to replay every migration in `src/migrations` on top of the restored schema.
- After a restore, `db:setup` compares the recorded migrations with the migration files in `src/migrations`. It prints a warning when the table is missing or when migrations are not recorded, and it never runs them.

### Future upgrades
Database upgrades for existing installations are **not** handled by `db:setup`. They are done intentionally with the existing TypeORM commands:

```bash
npm run migration:create   # start a new, empty migration file in src/migrations
npm run migration:run      # apply pending migrations (take a backup first)
npm run migration:revert   # roll back the last migration
```

The first migration (`CreateAttendanceTable`) only creates what is missing, so running it against a database that already has the table changes nothing; it just records the migration as done.

When a release adds migrations, regenerate the dump (with the new `migrations` rows) so new installations start at the latest schema.

### Exit codes
| Code | Meaning |
|---|---|
| 0 | Initialized, or skipped because tables already exist |
| 2 | Invalid configuration (missing or invalid environment variables) |
| 3 | Cannot connect to PostgreSQL |
| 4 | Dump missing or invalid |
| 5 | `psql` / `pg_restore` not installed |
| 6 | Timed out waiting for another `db:setup` run |
| 7 | Restore failed (rolled back) |
| 8 | Restore reported success but created no tables |
| 1 | Unexpected error |

### Troubleshooting
| Symptom | Cause / fix |
|---|---|
| `POSTGRES_… is not set` | Create `.env` from `.env.example` and fill in the `POSTGRES_*` values. |
| `ECONNREFUSED` / `timeout` | PostgreSQL is not running, or the host or port is wrong. Check with `pg_isready -h <host> -p <port>`. |
| `password authentication failed` | Wrong `POSTGRES_USERNAME` / `POSTGRES_PASSWORD`. |
| `database "…" does not exist` | Create it first (e.g. `createdb attendance`). `db:setup` does not create databases. |
| `permission denied for schema public` / `must be owner of …` | Grant the user rights on the database or schema (PostgreSQL 15+: `GRANT CREATE ON SCHEMA public TO <user>;`), or regenerate a plain dump with `--no-owner --no-privileges`. |
| `role "…" does not exist` | The plain SQL dump contains ownership or grants. Regenerate it with `--no-owner --no-privileges`. |
| `Database dump not found` | Add `database/init/init-db.{sql,dump,tar}` (or `init-db/`), or set `DB_SETUP_DUMP_PATH`. |
| `More than one database dump found` | Keep only one `init-db.*` in `database/init/`. |
| `"psql"` / `"pg_restore" was not found` | Install the PostgreSQL client tools (see Prerequisites). |
| `unrecognized configuration parameter "transaction_timeout"` | Your `pg_restore` is newer than the PostgreSQL server. Use client tools with the same major version as the server. |
| `unsupported version (…) in file header` / `invalid command \restrict` | Your `pg_restore` / `psql` is older than the `pg_dump` that created the dump (15). Use client tools 15 or newer, matching your server's major version. |
| `Database restore failed` | Read the PostgreSQL error printed above it. The restore was rolled back, so fix the cause and run `npm run db:setup` again. |
| `Existing application tables detected` but you expected a fresh install | `POSTGRES_DATABASE` points to a database that is not empty. Use a new empty database. |
| `Another db:setup run is in progress` | Another run against the same database holds the lock. Wait for it to finish; your run will then detect its tables and skip. |

### Running the db:setup tests
```bash
npm run test:db-setup          # unit tests (no database needed)

# Optional integration tests against a THROWAWAY PostgreSQL. Never point them at a shared server.
docker run --rm -d --name db-setup-it -e POSTGRES_PASSWORD=it -p 127.0.0.1:55432:5432 postgres:16-alpine
DB_SETUP_IT_ADMIN_URL=postgres://postgres:it@127.0.0.1:55432/postgres npm run test:db-setup
```

**The integration tests retain their temporary databases.** Each test creates its own database named `db_setup_it_<8 hex characters>`, and the tests **never delete any database automatically**. At the end of the run they print the list of databases they created, with a ready-made `DROP DATABASE` statement for each. Deleting them is a deliberate manual decision: check that you are connected to the same **test** server first. **Never run those statements against a production database.** For a throwaway container, removing the container (`docker rm -f db-setup-it`) also discards its databases.

## Environment variables

See `.env.example`:

```bash
# Database (required)
POSTGRES_HOST=localhost
POSTGRES_PORT=5432
POSTGRES_DATABASE=attendance
POSTGRES_USERNAME=postgres
POSTGRES_PASSWORD=your_password

# Kafka (optional)
KAFKA_ENABLED=false
KAFKA_BROKERS=localhost:9092
KAFKA_CLIENT_ID=attendance-service
KAFKA_TOPIC=user-topic
```

The service always listens on port 3000 (set in `src/main.ts`). The user and event services also use port 3000: to run them on one machine, run some of them in Docker with a different host port (for example `-p 3003:3000`).

Never commit `.env`.

## Tests
```bash
npm run test
```
