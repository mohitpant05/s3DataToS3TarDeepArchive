"""Size-aware batch creation with TAR header overhead accounting.

Consumes the streaming object generator one object at a time and
yields completed batches as they reach the target TAR size.  Memory
holds at most one batch worth of objects — roughly 6 400 objects for
a 1 GB TAR at 157 KB average, which is about 1.3 MB of Python objects.

TAR overhead per file:
  512-byte header + data padded to a 512-byte boundary.  We budget
  ~1 KB per file (header + worst-case padding) so the resulting TAR
  doesn't overshoot the target.
"""

import logging
from dataclasses import dataclass, field
from pathlib import Path
from typing import Generator, Iterable

from .config import Config
from .inventory import S3Object, write_manifest

logger = logging.getLogger(__name__)

# 512 B header + 512 B worst-case data padding
TAR_HEADER_OVERHEAD = 1024


@dataclass
class Batch:
    """Accumulator for one TAR archive worth of objects."""

    batch_number: int
    objects: list[S3Object] = field(default_factory=list)
    total_size: int = 0
    tar_overhead: int = 0

    @property
    def estimated_tar_size(self) -> int:
        return self.total_size + self.tar_overhead

    @property
    def object_count(self) -> int:
        return len(self.objects)


def create_batches(
    objects: Iterable[S3Object],
    config: Config,
    manifest_dir: Path,
) -> Generator[tuple[Batch, Path], None, None]:
    """Yield (Batch, manifest_path) tuples as each batch fills up.

    This is a generator — it only holds one batch worth of objects in
    memory at any time.  The pipeline processes each batch end-to-end
    before the next one is yielded.
    """
    tar_size_limit = int(config.archive.tar_size_gb * 1024 * 1024 * 1024)
    if tar_size_limit <= 0:
        raise ValueError(
            f"TAR_SIZE_GB must be > 0, got {config.archive.tar_size_gb}"
        )
    manifest_dir.mkdir(parents=True, exist_ok=True)

    current = Batch(batch_number=1)

    for obj in objects:
        estimated_addition = obj.size + TAR_HEADER_OVERHEAD

        # Flush if adding this object would exceed the target
        if current.objects and (
            current.estimated_tar_size + estimated_addition > tar_size_limit
        ):
            manifest_path = manifest_dir / f"batch-{current.batch_number:06d}.csv"
            write_manifest(current.objects, manifest_path)
            logger.info(
                "Batch %d ready: %d objects, %s bytes estimated TAR",
                current.batch_number,
                current.object_count,
                f"{current.estimated_tar_size:,}",
            )
            yield current, manifest_path
            current = Batch(batch_number=current.batch_number + 1)

        current.objects.append(obj)
        current.total_size += obj.size
        current.tar_overhead += TAR_HEADER_OVERHEAD

    # Flush the final partial batch
    if current.objects:
        manifest_path = manifest_dir / f"batch-{current.batch_number:06d}.csv"
        write_manifest(current.objects, manifest_path)
        logger.info(
            "Batch %d ready (final): %d objects, %s bytes estimated TAR",
            current.batch_number,
            current.object_count,
            f"{current.estimated_tar_size:,}",
        )
        yield current, manifest_path
