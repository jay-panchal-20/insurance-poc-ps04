class InsuranceLakehouseError(Exception):
    """Base exception for the insurance lakehouse application."""


class ConfigurationError(InsuranceLakehouseError):
    """Raised when configuration loading or validation fails."""
