from __future__ import annotations

import asyncio
import hashlib
from typing import Any

from platforms.shared.kernel.errors import AgentSnapshotHashMismatchError
from platforms.shared.ports.artifact_store import StoredArtifact


class S3ArtifactStore:
    """MinIO/S3 immutable content-addressed artifact store.

    The temporary object is never referenced from PostgreSQL.  Only a fully
    uploaded, metadata-verified content-addressed key is returned to callers.
    """

    def __init__(
        self,
        *,
        endpoint_url: str | None,
        bucket: str,
        access_key: str,
        secret_key: str,
        region_name: str = "us-east-1",
    ) -> None:
        self._endpoint_url = endpoint_url
        self._bucket = bucket
        self._access_key = access_key
        self._secret_key = secret_key
        self._region_name = region_name
        self._client: Any | None = None

    async def put_immutable(
        self,
        content: bytes,
        *,
        tenant_id: str,
        artifact_id: str,
        kind: str,
        content_type: str,
        retention_class: str,
        schema_fingerprint: str | None = None,
    ) -> StoredArtifact:
        digest = hashlib.sha256(content).hexdigest()
        temporary_key = f"temporary/{tenant_id}/{artifact_id}"
        final_key = f"artifacts/{tenant_id}/sha256/{digest[:2]}/{digest}"
        client = await self._get_client()

        def store() -> None:
            metadata = {"sha256": digest, "kind": kind, "retention-class": retention_class}
            if schema_fingerprint:
                metadata["schema-fingerprint"] = schema_fingerprint
            client.put_object(
                Bucket=self._bucket,
                Key=temporary_key,
                Body=content,
                ContentType=content_type,
                Metadata=metadata,
            )
            try:
                client.head_object(Bucket=self._bucket, Key=final_key)
            except client.exceptions.ClientError as exc:
                if exc.response.get("Error", {}).get("Code") not in {"404", "NoSuchKey", "NotFound"}:
                    raise
                client.copy_object(
                    Bucket=self._bucket,
                    Key=final_key,
                    CopySource={"Bucket": self._bucket, "Key": temporary_key},
                    MetadataDirective="COPY",
                )
            finally:
                client.delete_object(Bucket=self._bucket, Key=temporary_key)
            header = client.head_object(Bucket=self._bucket, Key=final_key)
            if header.get("Metadata", {}).get("sha256") != digest or header.get("ContentLength") != len(content):
                raise RuntimeError("S3 artifact verification failed before registration")

        await asyncio.to_thread(store)
        return StoredArtifact(
            artifact_id=artifact_id,
            tenant_id=tenant_id,
            kind=kind,
            uri=f"s3://{self._bucket}/{final_key}",
            content_type=content_type,
            byte_size=len(content),
            sha256=digest,
            schema_fingerprint=schema_fingerprint,
            retention_class=retention_class,
        )

    async def open_verified(self, artifact: StoredArtifact) -> bytes:
        prefix = f"s3://{self._bucket}/"
        if not artifact.uri.startswith(prefix):
            raise ValueError("artifact URI does not belong to this bucket")
        key = artifact.uri.removeprefix(prefix)
        client = await self._get_client()

        def read() -> bytes:
            response = client.get_object(Bucket=self._bucket, Key=key)
            return response["Body"].read()

        content = await asyncio.to_thread(read)
        if hashlib.sha256(content).hexdigest() != artifact.sha256:
            raise AgentSnapshotHashMismatchError("Artifact SHA-256 does not match registered metadata")
        return content

    async def _get_client(self) -> Any:
        if self._client is None:
            import boto3

            self._client = boto3.client(
                "s3",
                endpoint_url=self._endpoint_url,
                aws_access_key_id=self._access_key,
                aws_secret_access_key=self._secret_key,
                region_name=self._region_name,
            )
        return self._client
