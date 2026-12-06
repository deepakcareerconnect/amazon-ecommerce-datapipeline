"""Typed exceptions used across the e-commerce pipeline."""

from __future__ import annotations


class PipelineError(Exception):
    """Base class for recoverable pipeline failures."""


class ConfigurationError(PipelineError):
    """Raised when required configuration is missing or invalid."""


class InvalidRunContextError(PipelineError):
    """Raised when a Lambda event does not contain a valid run context."""


class RawDataError(PipelineError):
    """Raised when raw source data cannot be processed safely."""


class ValidationError(PipelineError):
    """Raised when records cannot be validated."""


class ManifestError(PipelineError):
    """Raised when a layer manifest is missing or inconsistent."""


class CatalogError(PipelineError):
    """Raised when Glue Data Catalog registration fails."""


class LockManagerError(PipelineError):
    """Base class for lock-manager failures."""


class PipelineLockHeld(LockManagerError):
    """Raised when another execution owns an unexpired snapshot lock."""


class PipelineLockNotOwned(LockManagerError):
    """Raised when release is attempted by a non-owner."""


class PayloadTooLargeError(PipelineError):
    """Raised when a Step Functions state payload exceeds the safe size."""
