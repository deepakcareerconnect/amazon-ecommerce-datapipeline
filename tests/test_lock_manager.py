"""Tests for the DynamoDB snapshot lock manager."""

from __future__ import annotations

import time

import boto3
import pytest

from common.errors import PipelineLockHeld, PipelineLockNotOwned
from lock_manager.handler import handler as lock_handler
from tests.conftest import LOCK_TABLE, TEST_DATE, TEST_RUN_ID


def _create_lock_table():
    dynamodb = boto3.client("dynamodb", region_name="us-east-1")
    dynamodb.create_table(
        TableName=LOCK_TABLE,
        BillingMode="PAY_PER_REQUEST",
        KeySchema=[{"AttributeName": "lock_key", "KeyType": "HASH"}],
        AttributeDefinitions=[{"AttributeName": "lock_key", "AttributeType": "S"}],
    )
    return dynamodb


def _event(action: str, *, run_id: str = TEST_RUN_ID, execution_name: str = "exec-one", **extra):
    return {
        "action": action,
        "ingestion_date": TEST_DATE,
        "run_id": run_id,
        "execution_name": execution_name,
        "execution_arn": f"arn:aws:states:us-east-1:123456789012:execution:pipeline:{execution_name}",
        **extra,
    }


def test_lock_acquire_conflict_release_and_stale_recovery(aws, lambda_context):
    dynamodb = _create_lock_table()

    acquired = lock_handler(_event("acquire"), lambda_context)
    assert acquired["status"] == "ACQUIRED"
    assert acquired["lock_key"] == f"snapshot#{TEST_DATE}"

    with pytest.raises(PipelineLockHeld):
        lock_handler(
            _event("acquire", run_id="exec_other", execution_name="exec-two"),
            lambda_context,
        )

    conflict = lock_handler(
        _event(
            "acquire",
            run_id="exec_other",
            execution_name="exec-two",
            raise_on_conflict=False,
        ),
        lambda_context,
    )
    assert conflict["status"] == "LOCK_HELD"

    with pytest.raises(PipelineLockNotOwned):
        lock_handler(
            _event("release", run_id="exec_other", execution_name="exec-two"),
            lambda_context,
        )

    wrong_owner_ignored = lock_handler(
        _event(
            "release",
            run_id="exec_other",
            execution_name="exec-two",
            ignore_missing=True,
        ),
        lambda_context,
    )
    assert wrong_owner_ignored["status"] == "NOT_OWNER"

    described = lock_handler(_event("describe"), lambda_context)
    assert described["status"] == "HELD"

    released = lock_handler(_event("release"), lambda_context)
    assert released["status"] == "RELEASED"

    missing_ignored = lock_handler(
        _event("release", ignore_missing=True),
        lambda_context,
    )
    assert missing_ignored["status"] == "NOT_FOUND"

    # A stale lease owned by a dead execution is recoverable.
    now = int(time.time())
    dynamodb.put_item(
        TableName=LOCK_TABLE,
        Item={
            "lock_key": {"S": f"snapshot#{TEST_DATE}"},
            "owner_token": {"S": "stale-owner"},
            "expires_at_epoch": {"N": str(now - 10)},
        },
    )
    recovered = lock_handler(
        _event("acquire", run_id="exec_recovery", execution_name="exec-three"),
        lambda_context,
    )
    assert recovered["status"] == "ACQUIRED"

    renewed = lock_handler(
        _event("renew", run_id="exec_recovery", execution_name="exec-three"),
        lambda_context,
    )
    assert renewed["status"] == "RENEWED"
    assert renewed["expires_at_epoch"] > now


def test_same_owner_can_retry_acquire(aws, lambda_context):
    _create_lock_table()
    first = lock_handler(_event("acquire"), lambda_context)
    second = lock_handler(_event("acquire"), lambda_context)
    assert first["status"] == "ACQUIRED"
    assert second["status"] == "ACQUIRED"
    assert first["owner_token"] == second["owner_token"]
