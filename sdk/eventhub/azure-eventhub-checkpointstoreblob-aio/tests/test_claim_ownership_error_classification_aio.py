# -------------------------------------------------------------------------
# Copyright (c) Microsoft Corporation. All rights reserved.
# Licensed under the MIT License. See License.txt in the project root for
# license information.
# --------------------------------------------------------------------------

from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock

import pytest
from azure.core.exceptions import (
    HttpResponseError,
    ResourceExistsError,
    ResourceModifiedError,
    ResourceNotFoundError,
)
from azure.eventhub.extensions.checkpointstoreblobaio import BlobCheckpointStore
from azure.eventhub.extensions.checkpointstoreblobaio._vendor.storage.blob._shared.models import (
    StorageErrorCode,
)


def _make_ownership(partition_id="0", etag="etag-1"):
    ownership = {
        "fully_qualified_namespace": "test.servicebus.windows.net",
        "eventhub_name": "eh",
        "consumer_group": "$Default",
        "partition_id": partition_id,
        "owner_id": "owner-1",
    }
    if etag is not None:
        ownership["etag"] = etag
    return ownership


def _make_store_with_blob_client(blob_client):
    container_client = MagicMock()
    container_client.get_blob_client.return_value = blob_client
    return BlobCheckpointStore(
        "https://account.blob.core.windows.net",
        "container",
        container_client=container_client,
    )


@pytest.mark.asyncio
async def test_claim_ownership_skips_412_condition_not_met():
    blob_0 = MagicMock()
    err = ResourceModifiedError("Condition not met")
    err.error_code = StorageErrorCode.condition_not_met
    blob_0.set_blob_metadata = AsyncMock(side_effect=err)

    blob_1 = MagicMock()
    blob_1.set_blob_metadata = AsyncMock(
        return_value={
            "etag": "etag-new",
            "last_modified": datetime(2026, 1, 1, tzinfo=timezone.utc),
        }
    )

    container_client = MagicMock()
    container_client.get_blob_client.side_effect = lambda name: (
        blob_0 if name.endswith("/0") else blob_1
    )
    store = BlobCheckpointStore(
        "https://account.blob.core.windows.net",
        "container",
        container_client=container_client,
    )

    claimed = list(
        await store.claim_ownership([_make_ownership("0"), _make_ownership("1")])
    )
    assert len(claimed) == 1
    assert claimed[0]["partition_id"] == "1"
    assert claimed[0]["etag"] == "etag-new"


@pytest.mark.asyncio
async def test_claim_ownership_skips_blob_already_exists_race():
    blob_client = MagicMock()
    blob_client.set_blob_metadata = AsyncMock(
        side_effect=ResourceNotFoundError("not found")
    )
    exists_err = ResourceExistsError("Blob already exists")
    exists_err.error_code = StorageErrorCode.blob_already_exists
    blob_client.upload_blob = AsyncMock(side_effect=exists_err)

    store = _make_store_with_blob_client(blob_client)
    claimed = list(await store.claim_ownership([_make_ownership("0", etag=None)]))
    assert claimed == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "exc_factory",
    [
        lambda: _with_error_code(
            ResourceModifiedError("Lease missing"), StorageErrorCode.lease_id_missing
        ),
        lambda: _with_header_error_code(
            ResourceModifiedError("Lease missing"), "LeaseIdMissing"
        ),
        lambda: _with_error_code(
            HttpResponseError("Lease missing"), StorageErrorCode.lease_id_missing
        ),
        lambda: _with_error_code(
            ResourceExistsError("Container deleting"),
            StorageErrorCode.container_being_deleted,
        ),
        lambda: HttpResponseError("Server busy"),
    ],
)
async def test_claim_ownership_surfaces_non_competing_errors(exc_factory):
    blob_client = MagicMock()
    exc = exc_factory()
    blob_client.set_blob_metadata = AsyncMock(side_effect=exc)

    store = _make_store_with_blob_client(blob_client)
    with pytest.raises(type(exc)) as exc_info:
        await store.claim_ownership([_make_ownership("0")])
    assert exc_info.value is exc


def _with_error_code(exc, code):
    exc.error_code = code
    return exc


def _with_header_error_code(exc, code):
    response = MagicMock()
    response.headers = {"x-ms-error-code": code}
    exc.response = response
    return exc
