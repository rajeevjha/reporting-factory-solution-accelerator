import os

def get_uc_catalog(default: str = "rf_dev") -> str:
    """Helper to read UC catalog from environment or use default."""
    return os.getenv("UC_CATALOG", default)
