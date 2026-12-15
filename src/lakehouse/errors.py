"""Typed errors for the pipeline. Every failure names its cause."""


class LakehouseError(Exception):
    """Base class for pipeline errors."""


class FetchError(LakehouseError):
    """A live source could not be fetched or returned unusable content."""


class BronzeCorruptionError(LakehouseError):
    """A landed bronze payload no longer matches its recorded hash."""


class SchemaDriftError(LakehouseError):
    """A payload no longer matches the expected schema."""


class ServingError(LakehouseError):
    """A serving query was invalid or the gold table is not available."""
