"""DynamoDB-backed snapshot lock manager for Step Functions."""

from __future__ import annotations

import logging
import time
from typing import Any

import boto3
from botocore.exceptions import ClientError

from common.config import load_config, parse_run_context, utc_now
from common.errors import (
    InvalidRunContextError,
    LockManagerError,
    PipelineLockHeld,
    PipelineLockNotOwned,
)
from common.logging_utils import configure_logging, emit_metrics, get_logger, log_event

LOGGER_NAME = "ecommerce.lock_manager"


def _conditional_failed(exc: ClientError) -> bool:
    return str(exc.response.get("Error", {}).get("Code", "")) == "ConditionalCheckFailedException"


def _get_lock(table, lock_key: str) -> dict[str, Any] | None:
    response = table.get_item(Key={"lock_key": lock_key}, ConsistentRead=True)
    return response.get("Item")


def _build_owner_token(ingestion_date: str, run_id: str, execution_name: str) -> str:
    return f"{ingestion_date}:{run_id}:{execution_name}"


def _acquire(table, event: dict[str, Any], config) -> dict[str, Any]:
    run_context = parse_run_context(event)
    if not run_context.run_id:
        raise InvalidRunContextError("lock acquire requires run_id")
    execution_name = event.get("execution_name")
    if not isinstance(execution_name, str) or not execution_name.strip():
        raise InvalidRunContextError("lock acquire requires execution_name")

    lock_key = run_context.lock_key
    owner_token = _build_owner_token(
        run_context.ingestion_date,
        run_context.run_id,
        execution_name,
    )
    now = int(time.time())
    lease_seconds = int(event.get("lease_seconds") or config.lock_lease_seconds)
    if lease_seconds < 300:
        raise LockManagerError("lock lease must be at least 300 seconds")
    expires_at_epoch = now + lease_seconds
    raise_on_conflict = event.get("raise_on_conflict", True)
    if isinstance(raise_on_conflict, str):
        raise_on_conflict = raise_on_conflict.lower() not in {"0", "false", "no"}

    try:
        item = {
            "lock_key": lock_key,
            "owner_token": owner_token,
            "ingestion_date": run_context.ingestion_date,
            "run_id": run_context.run_id,
            "execution_name": execution_name,
            "acquired_at_epoch": now,
            "expires_at_epoch": expires_at_epoch,
            "lease_seconds": lease_seconds,
            "status": "HELD",
        }
        if isinstance(event.get("execution_arn"), str):
            item["execution_arn"] = event["execution_arn"]
        table.put_item(
            Item=item,
            ConditionExpression=(
                "attribute_not_exists(lock_key) "
                "OR expires_at_epoch < :now "
                "OR owner_token = :owner"
            ),
            ExpressionAttributeValues={
                ":now": now,
                ":owner": owner_token,
            },
        )
    except ClientError as exc:
        if not _conditional_failed(exc):
            raise LockManagerError(f"DynamoDB lock acquisition failed: {exc}") from exc
        existing = _get_lock(table, lock_key)
        existing_owner = str((existing or {}).get("owner_token", "unknown"))
        expires = int((existing or {}).get("expires_at_epoch", 0) or 0)
        if not raise_on_conflict:
            return {
                "status": "LOCK_HELD",
                "lock_key": lock_key,
                "owner_token": existing_owner,
                "expires_at_epoch": expires,
            }
        raise PipelineLockHeld(
            f"Snapshot lock {lock_key} is held by another execution "
            f"(owner={existing_owner}, expires_at_epoch={expires})"
        ) from exc

    return {
        "status": "ACQUIRED",
        "lock_key": lock_key,
        "owner_token": owner_token,
        "expires_at_epoch": expires_at_epoch,
        "lease_seconds": lease_seconds,
    }


def _release(table, event: dict[str, Any], config) -> dict[str, Any]:
    run_context = parse_run_context(event)
    if not run_context.run_id:
        raise InvalidRunContextError("lock release requires run_id")
    execution_name = event.get("execution_name")
    if not isinstance(execution_name, str) or not execution_name.strip():
        raise InvalidRunContextError("lock release requires execution_name")

    lock_key = run_context.lock_key
    owner_token = _build_owner_token(
        run_context.ingestion_date,
        run_context.run_id,
        execution_name,
    )
    ignore_missing = event.get("ignore_missing", False)
    if isinstance(ignore_missing, str):
        ignore_missing = ignore_missing.lower() in {"1", "true", "yes", "y", "on"}
    else:
        ignore_missing = bool(ignore_missing)

    try:
        table.delete_item(
            Key={"lock_key": lock_key},
            ConditionExpression="attribute_exists(lock_key) AND owner_token = :owner",
            ExpressionAttributeValues={":owner": owner_token},
        )
    except ClientError as exc:
        if not _conditional_failed(exc):
            raise LockManagerError(f"DynamoDB lock release failed: {exc}") from exc
        existing = _get_lock(table, lock_key)
        if existing is None and ignore_missing:
            return {"status": "NOT_FOUND", "lock_key": lock_key}
        if ignore_missing:
            return {
                "status": "NOT_OWNER",
                "lock_key": lock_key,
                "owner_token": str(existing.get("owner_token", "")),
            }
        existing_owner = str((existing or {}).get("owner_token", "unknown"))
        raise PipelineLockNotOwned(
            f"Snapshot lock {lock_key} is not owned by this execution "
            f"(current_owner={existing_owner})"
        ) from exc

    return {"status": "RELEASED", "lock_key": lock_key, "owner_token": owner_token}


def _renew(table, event: dict[str, Any], config) -> dict[str, Any]:
    run_context = parse_run_context(event)
    if not run_context.run_id:
        raise InvalidRunContextError("lock renew requires run_id")
    execution_name = event.get("execution_name")
    if not isinstance(execution_name, str) or not execution_name.strip():
        raise InvalidRunContextError("lock renew requires execution_name")

    lock_key = run_context.lock_key
    owner_token = _build_owner_token(
        run_context.ingestion_date,
        run_context.run_id,
        execution_name,
    )
    now = int(time.time())
    lease_seconds = int(event.get("lease_seconds") or config.lock_lease_seconds)
    if lease_seconds < 300:
        raise LockManagerError("lock lease must be at least 300 seconds")
    expires_at_epoch = now + lease_seconds
    try:
        table.update_item(
            Key={"lock_key": lock_key},
            UpdateExpression=(
                "SET expires_at_epoch = :expires, lease_seconds = :lease, "
                "renewed_at_epoch = :now"
            ),
            ConditionExpression="attribute_exists(lock_key) AND owner_token = :owner",
            ExpressionAttributeValues={
                ":expires": expires_at_epoch,
                ":lease": lease_seconds,
                ":now": now,
                ":owner": owner_token,
            },
        )
    except ClientError as exc:
        if not _conditional_failed(exc):
            raise LockManagerError(f"DynamoDB lock renewal failed: {exc}") from exc
        raise PipelineLockNotOwned(
            f"Snapshot lock {lock_key} is not owned by this execution"
        ) from exc

    return {
        "status": "RENEWED",
        "lock_key": lock_key,
        "owner_token": owner_token,
        "expires_at_epoch": expires_at_epoch,
    }


def _describe(table, event: dict[str, Any]) -> dict[str, Any]:
    run_context = parse_run_context(event)
    lock = _get_lock(table, run_context.lock_key)
    if lock is None:
        return {"status": "FREE", "lock_key": run_context.lock_key}
    return {"status": "HELD", "lock_key": run_context.lock_key, "lock": lock}


def _execute(event: dict[str, Any], config) -> dict[str, Any]:
    table_name = config.lock_table_name or event.get("table_name")
    if not isinstance(table_name, str) or not table_name:
        raise LockManagerError("LOCK_TABLE_NAME is not configured")
    action = event.get("action")
    if action not in {"acquire", "release", "renew", "describe"}:
        raise LockManagerError(f"Unsupported lock action: {action!r}")

    table = boto3.resource("dynamodb").Table(table_name)
    if action == "acquire":
        return _acquire(table, event, config)
    if action == "release":
        return _release(table, event, config)
    if action == "renew":
        return _renew(table, event, config)
    return _describe(table, event)


def handler(event, context):
    config = load_config()
    configure_logging(config.log_level)
    logger = get_logger(LOGGER_NAME)
    try:
        result = _execute(event, config)
        emit_metrics(
            {"LockOperations": 1},
            {
                "Layer": "lock",
                "Action": str(event.get("action", "unknown")),
                "Environment": config.environment,
            },
        )
        log_event(
            logger,
            logging.INFO,
            "Lock manager operation complete",
            action=event.get("action"),
            status=result.get("status"),
            lock_key=result.get("lock_key"),
            ingestion_date=event.get("ingestion_date"),
            run_id=event.get("run_id"),
        )
        return result
    except Exception as exc:
        log_event(
            logger,
            logging.ERROR,
            "Lock manager operation failed",
            action=event.get("action"),
            error_type=type(exc).__name__,
            error_message=str(exc)[:500],
            ingestion_date=event.get("ingestion_date"),
            run_id=event.get("run_id"),
        )
        raise
