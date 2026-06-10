"""
Azure Function: Image Resize Pipeline
Trigger : Azure Blob Storage (uploads container)
Action  : On new image upload → resize to 4 standard resolutions →
          upload all variants to the processed container.

Mirrors the image processing pipeline built for multi-vertical
marketplace listing media at scale.
"""
import os
import logging
from io import BytesIO
from pathlib import Path

import azure.functions as func
from PIL import Image, ImageOps

# Import shared helpers using a path-safe import
import sys
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from shared.blob_helper import upload_blob

logger = logging.getLogger(__name__)

# Resize targets: (name, max_width, max_height, quality)
RESIZE_TARGETS = [
    ("thumbnail", 200,  200,  75),
    ("small",     480,  480,  80),
    ("medium",    800,  800,  85),
    ("large",     1600, 1600, 90),
]

SUPPORTED_TYPES = {".jpg", ".jpeg", ".png", ".webp", ".bmp"}


def main(blob: func.InputStream) -> None:
    """
    Triggered when a new image lands in the SOURCE_CONTAINER (e.g. 'uploads').
    Processes and uploads all variants to PROCESSED_CONTAINER (e.g. 'processed').
    """
    blob_name: str = blob.name  # e.g. "uploads/listings/listing_001/hero.jpg"
    logger.info(f"[ImageResize] Triggered for blob: {blob_name} ({blob.length} bytes)")

    # ── Validate file type ────────────────────────────────────────────
    suffix = Path(blob_name).suffix.lower()
    if suffix not in SUPPORTED_TYPES:
        logger.warning(f"[ImageResize] Skipping unsupported file type: {suffix}")
        return

    # ── Read source image ─────────────────────────────────────────────
    raw_bytes = blob.read()
    try:
        image = Image.open(BytesIO(raw_bytes))
        image = ImageOps.exif_transpose(image)  # correct EXIF rotation
        original_format = image.format or "JPEG"
        logger.info(f"[ImageResize] Opened image: {image.size} mode={image.mode} format={original_format}")
    except Exception as exc:
        logger.error(f"[ImageResize] Failed to open image {blob_name}: {exc}")
        raise

    # ── Convert RGBA → RGB for JPEG output ───────────────────────────
    if image.mode in ("RGBA", "P"):
        image = image.convert("RGB")

    # ── Build output path prefix ──────────────────────────────────────
    # Input:  uploads/listings/listing_001/hero.jpg
    # Output: processed/listings/listing_001/hero_{size}.jpg
    relative_path = blob_name.split("/", 1)[1] if "/" in blob_name else blob_name
    stem = Path(relative_path).stem
    parent = str(Path(relative_path).parent)
    output_container = os.environ.get("PROCESSED_CONTAINER", "processed")

    results = []

    # ── Resize and upload each variant ───────────────────────────────
    for size_name, max_w, max_h, quality in RESIZE_TARGETS:
        try:
            resized = _resize_image(image, max_w, max_h)

            output_buffer = BytesIO()
            save_format = "JPEG" if suffix in {".jpg", ".jpeg"} else "PNG"
            resized.save(
                output_buffer,
                format=save_format,
                quality=quality,
                optimize=True,
            )
            output_buffer.seek(0)

            output_blob_name = f"{parent}/{stem}_{size_name}{suffix}"
            content_type = "image/jpeg" if save_format == "JPEG" else "image/png"

            url = upload_blob(
                container=output_container,
                blob_name=output_blob_name,
                data=output_buffer.read(),
                content_type=content_type,
            )
            results.append({"size": size_name, "url": url, "dimensions": resized.size})
            logger.info(f"[ImageResize] ✓ {size_name}: {resized.size} → {output_blob_name}")

        except Exception as exc:
            logger.error(f"[ImageResize] Failed to process size={size_name}: {exc}")
            # Continue processing remaining sizes — partial success is acceptable
            continue

    logger.info(
        f"[ImageResize] Completed {blob_name}: "
        f"{len(results)}/{len(RESIZE_TARGETS)} variants uploaded"
    )


def _resize_image(image: Image.Image, max_width: int, max_height: int) -> Image.Image:
    """
    Resize image maintaining aspect ratio.
    Uses LANCZOS (high-quality) downsampling.
    Skips resize if image is already smaller than target.
    """
    original_w, original_h = image.size

    if original_w <= max_width and original_h <= max_height:
        return image.copy()

    ratio = min(max_width / original_w, max_height / original_h)
    new_size = (int(original_w * ratio), int(original_h * ratio))
    return image.resize(new_size, Image.LANCZOS)
