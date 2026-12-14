"""Click CLI — the single entry point for the archiver.

Install with ``pip install -e .`` then run ``archiver <command>``.

Commands:
  init             Create tables, validate S3 access, check s3tar binary
  run              Full pipeline: inventory → batch → archive → validate → index → backup → transition
  resume           Resume unfinished batches from last committed state
  status           Dashboard of batch states and counts
  lookup           Find which archive contains an object
  restore          Initiate Glacier Deep Archive restore
  restore-status   Check restore progress
  backup-index     Export index to S3 as gzipped CSV
  transition       Move verified archives to Deep Archive
  cleanup-source   Delete source objects for completed batches (free)
"""

import logging
import shutil
import sys

import click

from .config import Config
from .db import Database

logger = logging.getLogger(__name__)


def _setup_logging(level: str) -> None:
    """Configure structured logging to stderr."""
    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        stream=sys.stderr,
    )


def _parse_size(size_str: str) -> int:
    """Parse a human-readable size like '10GB' to bytes."""
    size_str = size_str.strip().upper()
    multipliers = {
        "TB": 1024 ** 4,
        "GB": 1024 ** 3,
        "MB": 1024 ** 2,
        "KB": 1024,
        "B": 1,
    }
    try:
        for suffix, mult in multipliers.items():
            if size_str.endswith(suffix):
                num_part = size_str[: -len(suffix)]
                if not num_part:
                    raise ValueError(f"Missing number before '{suffix}'")
                return int(float(num_part) * mult)
        return int(size_str)
    except ValueError:
        raise click.BadParameter(
            f"Invalid size format: '{size_str}'. "
            f"Use a number with optional suffix: B, KB, MB, GB, TB (e.g. '10GB')"
        )


# -----------------------------------------------------------------------
# CLI group
# -----------------------------------------------------------------------

@click.group()
@click.option("--env-file", default=None, help="Path to .env file")
@click.pass_context
def cli(ctx: click.Context, env_file: str | None) -> None:
    """S3 Small-Object Archiver — TAR + Deep Archive + MySQL Index"""
    ctx.ensure_object(dict)
    ctx.obj["env_file"] = env_file


def _get_config(ctx: click.Context) -> Config:
    """Lazy-load config — only when a command actually runs, not on --help."""
    if "config" not in ctx.obj:
        try:
            config = Config.from_env(ctx.obj.get("env_file"))
        except ValueError as e:
            click.echo(f"Configuration error: {e}", err=True)
            sys.exit(1)
        _setup_logging(config.log_level)
        ctx.obj["config"] = config
    return ctx.obj["config"]


def _get_db(ctx: click.Context) -> Database:
    """Lazy-load database — only when a command actually runs."""
    if "db" not in ctx.obj:
        ctx.obj["db"] = Database(_get_config(ctx))
    return ctx.obj["db"]


# -----------------------------------------------------------------------
# init
# -----------------------------------------------------------------------

@cli.command()
@click.pass_context
def init(ctx: click.Context) -> None:
    """Initialize database schema and validate all connections."""
    config = _get_config(ctx)
    db = _get_db(ctx)

    # 1. MySQL
    click.echo("Testing MySQL connection...")
    if not db.test_connection():
        click.echo("FAILED — cannot reach MySQL. Check MYSQL_* env vars.", err=True)
        sys.exit(1)
    click.echo("  MySQL server: OK")

    db_name = config.mysql.database
    click.echo(f"Creating database '{db_name}' if it does not exist...")
    db.create_database()
    click.echo(f"  Database '{db_name}': OK")

    click.echo("Creating tables (skips if they already exist)...")
    db.create_tables()

    if db.check_tables_exist():
        click.echo("  Tables ready: archive_batches, archive_files, archive_objects, delete_failures")

    # 2. AWS identity + S3 preflight checks
    click.echo("\nResolving AWS identity...")
    from .aws import resolve_session, run_preflight_checks

    try:
        _, identity = resolve_session(config)
    except RuntimeError as e:
        click.echo(f"  {e}", err=True)
        sys.exit(1)

    click.echo(f"  Identity: {identity['Arn']}")
    click.echo(f"  Account:  {identity['Account']}")

    click.echo("\nRunning preflight safety checks...")
    report = run_preflight_checks(config)

    for check_name, check_result in report["checks"]:
        icon = "✓" if check_result["passed"] else "✗"
        click.echo(f"  {icon} {check_name}: {check_result['message']}")

    if not report["passed"]:
        click.echo(
            "\n✗ Preflight checks FAILED. Fix the issues above before proceeding.",
            err=True,
        )
        sys.exit(1)

    # 3. s3tar binary
    click.echo("\nChecking s3tar binary...")
    if shutil.which(config.archive.s3tar_binary):
        click.echo(f"  s3tar ({config.archive.s3tar_binary}): OK")
    else:
        click.echo(
            f"  s3tar ({config.archive.s3tar_binary}): NOT FOUND\n"
            f"  Download from: https://github.com/awslabs/amazon-s3-tar-tool",
            err=True,
        )
        sys.exit(1)

    click.echo("\n✓ Initialization complete. Ready to archive.")


# -----------------------------------------------------------------------
# run
# -----------------------------------------------------------------------

@cli.command()
@click.option("--source-prefix", default=None, help="Override SOURCE_PREFIX for this run")
@click.option("--size-limit", default=None, help="Cap on total source size to process (e.g. 10GB). Default: no limit.")
@click.option("--deep-validate", is_flag=True, help="Download TARs and verify checksums")
@click.option("--dry-run-transition", is_flag=True, help="Skip actual Deep Archive transition")
@click.pass_context
def run(
    ctx: click.Context,
    source_prefix: str | None,
    size_limit: str | None,
    deep_validate: bool,
    dry_run_transition: bool,
) -> None:
    """Run the full archival pipeline."""
    config = _get_config(ctx)
    db = _get_db(ctx)

    if not db.check_tables_exist():
        click.echo("Tables not found. Run 'archiver init' first.", err=True)
        sys.exit(1)

    size_bytes = _parse_size(size_limit) if size_limit else None
    if size_bytes is not None:
        click.echo(f"Pipeline starting — size limit: {size_limit} ({size_bytes:,} bytes)")
    else:
        click.echo("Pipeline starting — no size limit (processing all objects)")

    from .pipeline import run_pipeline

    stats = run_pipeline(
        config=config,
        db=db,
        size_limit_bytes=size_bytes,
        source_prefix=source_prefix,
        deep_validate=deep_validate,
        dry_run_transition=dry_run_transition,
    )

    click.echo("\n=== Pipeline Complete ===")
    click.echo(f"  Batches created:    {stats['batches_created']}")
    click.echo(f"  Batches completed:  {stats['batches_completed']}")
    click.echo(f"  Batches failed:     {stats['batches_failed']}")
    click.echo(f"  Objects indexed:    {stats['objects_indexed']:,}")
    if stats["errors"]:
        click.echo(f"  Errors ({len(stats['errors'])}):")
        for err in stats["errors"]:
            click.echo(f"    • {err}")


# -----------------------------------------------------------------------
# resume
# -----------------------------------------------------------------------

@cli.command()
@click.option("--deep-validate", is_flag=True, help="Download TARs and verify checksums")
@click.option("--dry-run-transition", is_flag=True, help="Skip actual Deep Archive transition")
@click.option("--retry-failed", is_flag=True, help="Reset FAILED batches and reprocess them")
@click.pass_context
def resume(
    ctx: click.Context,
    deep_validate: bool,
    dry_run_transition: bool,
    retry_failed: bool,
) -> None:
    """Resume processing of unfinished batches."""
    config = _get_config(ctx)
    db = _get_db(ctx)

    if not db.check_tables_exist():
        click.echo("Tables not found. Run 'archiver init' first.", err=True)
        sys.exit(1)

    from .pipeline import resume_pipeline

    stats = resume_pipeline(
        config=config,
        db=db,
        deep_validate=deep_validate,
        dry_run_transition=dry_run_transition,
        retry_failed=retry_failed,
    )

    click.echo("\n=== Resume Complete ===")
    click.echo(f"  Batches resumed:    {stats['batches_resumed']}")
    click.echo(f"  Batches completed:  {stats['batches_completed']}")
    click.echo(f"  Batches failed:     {stats['batches_failed']}")
    click.echo(f"  Objects indexed:    {stats['objects_indexed']:,}")
    if stats["errors"]:
        click.echo(f"  Errors ({len(stats['errors'])}):")
        for err in stats["errors"]:
            click.echo(f"    • {err}")


# -----------------------------------------------------------------------
# status
# -----------------------------------------------------------------------

@cli.command()
@click.pass_context
def status(ctx: click.Context) -> None:
    """Show batch processing status dashboard."""
    db = _get_db(ctx)

    if not db.check_tables_exist():
        click.echo("Tables not found. Run 'archiver init' first.", err=True)
        sys.exit(1)

    from sqlalchemy import func, select

    from .models import ArchiveBatch, ArchiveFile, ArchiveObject

    with db.session() as session:
        batch_stats = session.execute(
            select(
                ArchiveBatch.batch_status,
                func.count().label("batches"),
                func.sum(ArchiveBatch.expected_objects).label("objects"),
                func.sum(ArchiveBatch.expected_bytes).label("bytes"),
            )
            .group_by(ArchiveBatch.batch_status)
        ).all()

        archive_count = session.execute(
            select(func.count()).select_from(ArchiveFile)
        ).scalar() or 0

        total_archive_size = session.execute(
            select(func.sum(ArchiveFile.archive_size))
        ).scalar() or 0

        object_count = session.execute(
            select(func.count()).select_from(ArchiveObject)
        ).scalar() or 0

    click.echo("=== Archiver Status ===\n")

    if batch_stats:
        click.echo("Batch Status:")
        click.echo(f"  {'Status':25s} {'Batches':>8s} {'Objects':>12s} {'Size':>16s}")
        click.echo(f"  {'-' * 25} {'-' * 8} {'-' * 12} {'-' * 16}")
        for status_name, batches, objects, total_bytes in batch_stats:
            objects = objects or 0
            total_bytes = total_bytes or 0
            size_gb = total_bytes / (1024 ** 3)
            click.echo(
                f"  {status_name:25s} {batches:>8,} {objects:>12,} {size_gb:>13,.2f} GB"
            )
    else:
        click.echo("  No batches yet")

    click.echo(f"\nArchives:          {archive_count:>8,}")
    click.echo(f"Total archive size: {total_archive_size:>12,} bytes")
    click.echo(f"Objects indexed:    {object_count:>8,}")


# -----------------------------------------------------------------------
# lookup
# -----------------------------------------------------------------------

@cli.command()
@click.option("--key", required=True, help="S3 object key to look up")
@click.option("--bucket", default=None, help="Override source bucket (default: SOURCE_BUCKET)")
@click.pass_context
def lookup(ctx: click.Context, key: str, bucket: str | None) -> None:
    """Find which archive contains an S3 object."""
    config = _get_config(ctx)
    db = _get_db(ctx)

    from .lookup import lookup_object

    with db.session() as session:
        result = lookup_object(session, key, config, bucket=bucket)

    if not result:
        click.echo(f"Object not found: {key}")
        sys.exit(1)

    click.echo(f"Object:        {result['key']}")
    click.echo(f"Bucket:        {result['bucket']}")
    click.echo(f"Object size:   {result['object_size']:,} bytes")
    click.echo(f"ETag:          {result['etag']}")
    click.echo(f"Archive:       {result['archive_key']}")
    click.echo(f"Archive size:  {result['archive_size']:,} bytes")
    click.echo(f"Storage class: {result['storage_class']}")
    click.echo(f"Archived at:   {result['archived_at']}")


# -----------------------------------------------------------------------
# restore / restore-status
# -----------------------------------------------------------------------

@cli.command()
@click.option("--archive-key", required=True, help="TAR archive S3 key")
@click.option("--tier", default="Standard", type=click.Choice(["Standard", "Bulk"]))
@click.option("--days", default=7, help="Days to keep the restored copy accessible")
@click.pass_context
def restore(ctx: click.Context, archive_key: str, tier: str, days: int) -> None:
    """Initiate Glacier Deep Archive restore for a TAR archive."""
    config = _get_config(ctx)

    from .restore import initiate_restore

    result = initiate_restore(
        archive_bucket=config.s3.dest_bucket,
        archive_key=archive_key,
        config=config,
        tier=tier,
        days=days,
    )

    click.echo(f"Status:  {result['status']}")
    click.echo(f"Message: {result['message']}")


@cli.command("restore-status")
@click.option("--archive-key", required=True, help="TAR archive S3 key")
@click.pass_context
def restore_status_cmd(ctx: click.Context, archive_key: str) -> None:
    """Check restore progress of a Glacier object."""
    config = _get_config(ctx)

    from .restore import check_restore_status

    result = check_restore_status(
        archive_bucket=config.s3.dest_bucket,
        archive_key=archive_key,
        config=config,
    )

    click.echo(f"Status:        {result['status']}")
    click.echo(f"Storage class: {result['storage_class']}")


# -----------------------------------------------------------------------
# backup-index
# -----------------------------------------------------------------------

@cli.command("backup-index")
@click.option("--batch-id", default=None, type=int, help="Export only this batch")
@click.pass_context
def backup_index(ctx: click.Context, batch_id: int | None) -> None:
    """Export the object→archive index to S3 as gzipped CSV."""
    config = _get_config(ctx)
    db = _get_db(ctx)

    from .backup import export_index_to_s3

    with db.session() as session:
        s3_uri = export_index_to_s3(session, config, batch_id=batch_id)

    click.echo(f"Index exported to: {s3_uri}")


# -----------------------------------------------------------------------
# transition
# -----------------------------------------------------------------------

@cli.command()
@click.option("--batch-id", default=None, type=int, help="Transition only this batch")
@click.option("--dry-run", is_flag=True, help="Show what would be transitioned")
@click.pass_context
def transition(ctx: click.Context, batch_id: int | None, dry_run: bool) -> None:
    """Move verified TAR archives to Glacier Deep Archive."""
    config = _get_config(ctx)
    db = _get_db(ctx)

    from .transition import transition_to_deep_archive

    with db.session() as session:
        results = transition_to_deep_archive(
            session, config, batch_id=batch_id, dry_run=dry_run,
        )

    if not results:
        click.echo("No archives eligible for transition")
        return

    for r in results:
        size_str = f" ({r['archive_size']:,} bytes)" if "archive_size" in r else ""
        click.echo(f"  {r['archive_key']}{size_str}: {r['action']}")

    click.echo(f"\nTotal: {len(results)} archives")


# -----------------------------------------------------------------------
# cleanup-source
# -----------------------------------------------------------------------

@cli.command("cleanup-source")
@click.option("--batch-id", default=None, type=int, help="Delete sources for only this batch")
@click.option("--dry-run", is_flag=True, help="Show what would be deleted without deleting")
@click.pass_context
def cleanup_source(ctx: click.Context, batch_id: int | None, dry_run: bool) -> None:
    """Delete source objects for COMPLETED batches.

    Only deletes keys verified present in archive_objects.
    Continues past errors. Sends per-batch reports to Google Chat.
    S3 DELETE requests are free on Standard storage.
    """
    config = _get_config(ctx)
    db = _get_db(ctx)

    if not db.check_tables_exist():
        click.echo("Tables not found. Run 'archiver init' first.", err=True)
        sys.exit(1)

    from .cleanup import cleanup_archived_sources

    stats = cleanup_archived_sources(
        config=config,
        db=db,
        dry_run=dry_run,
        batch_id=batch_id,
    )

    click.echo("\n=== Source Cleanup Complete ===")
    click.echo(f"  Dry run:              {stats['dry_run']}")
    click.echo(f"  Batches processed:    {stats['batches_processed']}")
    click.echo(f"  Batches fully deleted: {stats['batches_fully_deleted']}")
    click.echo(f"  Batches skipped:      {stats['batches_skipped']}")
    click.echo(f"  Batches errored:      {stats['batches_errored']}")
    click.echo(f"  Keys found:           {stats['keys_found']:,}")
    click.echo(f"  Keys deleted:         {stats['keys_deleted']:,}")
    click.echo(f"  Keys failed:          {stats['keys_failed']:,}")
