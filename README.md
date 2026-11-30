# S3 Small-Object Archiver

Archive hundreds of millions of small S3 objects into larger TAR files, store them in Glacier Deep Archive, and maintain a MySQL lookup index.

## Problem

363 million objects (~157 KB average, 57 TB total) in S3. Archiving each one individually to Deep Archive incurs 40 KB of metadata overhead per object (32 KB at Deep Archive rate + 8 KB at Standard rate). TAR consolidation reduces the archived object count from 363 million to ~57,000 — eliminating most of the per-object overhead.

## Architecture

```
Source S3 bucket (363M objects, 57 TB — never modified)
  → Inventory / manifest generation
  → EC2 archive worker (s3tar)
  → TAR files in S3 Standard
  → Validation
  → MySQL index (object key → TAR path)
  → Index backup to S3
  → TAR transition to Deep Archive
```

## Setup

### Prerequisites

- Python 3.11+
- MySQL 8.0+
- [amazon-s3-tar-tool](https://github.com/awslabs/amazon-s3-tar-tool) (`s3tar` binary)
- AWS credentials with S3 access (instance role or configured profile)

### Install

```bash
# Clone and install
cd s3DataToS3TarDeepArchive
pip install -e .

# Configure
cp .env.example .env
# Edit .env with your MySQL credentials and S3 bucket names

# Initialize (creates tables, validates connections)
archiver init
```

### MySQL Setup

```sql
CREATE DATABASE s3_archiver CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
CREATE USER 'archiver'@'%' IDENTIFIED BY 'your-secure-password';
GRANT ALL PRIVILEGES ON s3_archiver.* TO 'archiver'@'%';
FLUSH PRIVILEGES;
```

Recommended MySQL tuning for the r7g.2xlarge (64 GiB RAM):

```ini
innodb_buffer_pool_size = 48G
innodb_log_file_size    = 4G
innodb_flush_log_at_trx_commit = 2  # During bulk load only
bulk_insert_buffer_size = 256M
```

## Usage

### Run the full pipeline (10 GB pilot)

```bash
archiver run --size-limit 10GB
```

This runs every stage:
1. Lists source objects (stops at 10 GB)
2. Splits into batches (target TAR size from `TAR_SIZE_GB`)
3. Verifies objects haven't changed (ETag + size)
4. Creates TAR archives via s3tar
5. Validates archives
6. Bulk-inserts object→archive mappings into MySQL
7. Backs up the index to S3
8. Transitions TARs to Deep Archive

### Resume after a crash

```bash
archiver resume
```

Finds unfinished batches and picks up from the last committed state.

### Check progress

```bash
archiver status
```

### Look up an object

```bash
archiver lookup --key "path/to/my/object.json"
```

Output:
```
Object:        path/to/my/object.json
Bucket:        my-source-bucket
Object size:   157,234 bytes
Archive:       archives/batch-000042/archive-000042.tar
Storage class: DEEP_ARCHIVE
Archived at:   2026-12-01T14:23:07
```

### Restore an archive

```bash
# Initiate restore (~12 hours for Standard tier)
archiver restore --archive-key "archives/batch-000042/archive-000042.tar"

# Check progress
archiver restore-status --archive-key "archives/batch-000042/archive-000042.tar"
```

### Other commands

```bash
# Export index to S3 as backup
archiver backup-index

# Transition verified TARs to Deep Archive (with dry-run)
archiver transition --dry-run
archiver transition

# Override source prefix for a specific run
archiver run --source-prefix "data/2024/" --size-limit 5GB
```

## State Machine

Each batch follows this transition:

```
PENDING → MANIFEST_READY → ARCHIVE_CREATING → ARCHIVE_CREATED
→ ARCHIVE_VALIDATED → INDEX_COMMITTED → BACKUP_CONFIRMED
→ DEEP_ARCHIVE_TRANSITIONED → COMPLETED
```

A batch is marked COMPLETED only after all stages succeed. Failed batches are marked FAILED with an error message and can be investigated via `archiver status`.

## Database Schema

### archive_objects (one row per S3 object)

| Column | Type | Purpose |
|--------|------|---------|
| id | BIGINT AUTO_INCREMENT | Sequential PK for fast bulk inserts |
| object_hash | BINARY(32) | SHA-256(bucket/key) — UNIQUE indexed |
| bucket_name | VARCHAR(63) | Original bucket |
| object_key | VARBINARY(1024) | Original S3 key |
| object_size | BIGINT | Original size |
| original_etag | VARCHAR(128) | Source ETag |
| archive_id | BIGINT FK | → archive_files |

### archive_files (one row per TAR)

| Column | Type | Purpose |
|--------|------|---------|
| archive_id | BIGINT PK | Archive identifier |
| archive_bucket | VARCHAR(63) | Destination bucket |
| archive_key | VARCHAR(1024) | TAR object key |
| archive_size | BIGINT | TAR size |
| object_count | INT | Objects in this TAR |
| storage_class | VARCHAR(32) | STANDARD or DEEP_ARCHIVE |
| archive_status | VARCHAR(32) | CREATED / VALIDATED / VALIDATION_FAILED |

### archive_batches (one row per processing batch)

| Column | Type | Purpose |
|--------|------|---------|
| batch_id | BIGINT PK | Batch identifier |
| expected_objects | INT | Expected count |
| processed_objects | INT | Actually indexed |
| batch_status | VARCHAR(32) | State machine position |
| manifest_key | VARCHAR(1024) | S3 path to manifest CSV |
| locked_by | VARCHAR(255) | Worker claim |

## Storage Estimates (at 363M objects)

| Avg key length | DB data + indexes | With operational overhead |
|----------------|-------------------|--------------------------|
| 50 bytes | ~122 GB | ~222 GB |
| 100 bytes | ~146 GB | ~246 GB |
| 200 bytes | ~194 GB | ~294 GB |

The hash index stays at ~19 GB regardless of key length.

## Safety

- Source objects are **never** modified or deleted
- TAR archives are **never** deleted
- Archive worker IAM must not have `s3:DeleteObject` on the source bucket
- Deep Archive transition only happens after validation + index commit + backup
- `--dry-run` flag on transition command
- Worker lock prevents duplicate processing
