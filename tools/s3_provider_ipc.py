"""Uninstalled composition of the trusted S3 provider and private Linux IPC."""

import socket
from typing import Literal

from botocore.client import BaseClient

from . import provider_upload_ipc as ipc
from .s3_provider import (
    OpenedVersion,
    ReadStatus,
    S3ArtifactRef,
    S3Provider,
    StorageBinding,
)


class S3ProviderIPC:
    """Bind one exclusive, preconfigured client to one trusted storage binding.

    This owns neither a listener nor the client lifecycle. Calls must be serial.
    The transport deadline does not interrupt blocking SDK calls or body I/O.
    """

    def __init__(self, client: BaseClient, binding: StorageBinding):
        self._provider = S3Provider(client, binding)
        self._binding = binding

    def serve_once(
        self, conn: socket.socket, roles: ipc.DeploymentRoles, *, deadline: float,
        operation: Literal["G", "P"] | None = None,
    ) -> None:
        """Own/close one accepted connection; expose only pre-bound read and put."""
        ipc.serve_provider_once(
            conn,
            roles,
            byte_limit=self._binding.byte_limit,
            deadline=deadline,
            put=self._provider.put if operation != "G" else None,
            get_exact=self._get_exact if operation != "P" else None,
        )

    def _get_exact(
        self, digest: str, count: int, version_id: str
    ) -> ipc.ProviderRead | Literal[ipc.ReadStatus.MISSING, ipc.ReadStatus.UNVERIFIED]:
        result = self._provider.open_exact(
            S3ArtifactRef(
                self._binding.workspace_id,
                digest,
                count,
                self._binding.bucket,
                version_id,
            )
        )
        if isinstance(result, OpenedVersion):
            return ipc.ProviderRead(result.version_id, result.body)
        if result is ReadStatus.MISSING_VERSION:
            return ipc.ReadStatus.MISSING
        return ipc.ReadStatus.UNVERIFIED
