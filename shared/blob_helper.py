"""
Shared Azure Blob Storage helper used across all function apps.
"""
import os
import logging
from io import BytesIO
from typing import Optional
from azure.storage.blob import BlobServiceClient, ContentSettings

logger = logging.getLogger(__name__)


def get_blob_client() -> BlobServiceClient:
    connection_string = os.environ["AZURE_STORAGE_CONNECTION_STRING"]
    return BlobServiceClient.from_connection_string(connection_string)


def download_blob(container: str, blob_name: str) -> bytes:
    """Download a blob and return its raw bytes."""
    client = get_blob_client()
    blob = client.get_blob_client(container=container, blob=blob_name)
    stream = blob.download_blob()
    data = stream.readall()
    logger.info(f"Downloaded blob: {container}/{blob_name} ({len(data)} bytes)")
    return data


def upload_blob(
    container: str,
    blob_name: str,
    data: bytes,
    content_type: str = "application/octet-stream",
    overwrite: bool = True,
) -> str:
    """Upload bytes to blob storage. Returns the blob URL."""
    client = get_blob_client()
    blob = client.get_blob_client(container=container, blob=blob_name)
    blob.upload_blob(
        data,
        overwrite=overwrite,
        content_settings=ContentSettings(content_type=content_type),
    )
    url = blob.url
    logger.info(f"Uploaded blob: {container}/{blob_name} ({len(data)} bytes) → {url}")
    return url


def blob_exists(container: str, blob_name: str) -> bool:
    """Check if a blob exists without downloading it."""
    client = get_blob_client()
    blob = client.get_blob_client(container=container, blob=blob_name)
    return blob.exists()


def list_blobs(container: str, prefix: Optional[str] = None) -> list[str]:
    """List blob names in a container, optionally filtered by prefix."""
    client = get_blob_client()
    container_client = client.get_container_client(container)
    blobs = container_client.list_blobs(name_starts_with=prefix)
    return [b.name for b in blobs]


def delete_blob(container: str, blob_name: str) -> None:
    client = get_blob_client()
    blob = client.get_blob_client(container=container, blob=blob_name)
    blob.delete_blob()
    logger.info(f"Deleted blob: {container}/{blob_name}")
