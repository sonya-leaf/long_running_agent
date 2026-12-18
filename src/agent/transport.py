"""HTTP error classification and certificate settings shared by live providers."""

import ssl

import httpx

from src.config import SETTINGS

from . import PermanentError, TransientError


def classify_http_error(exc: Exception) -> type[TransientError] | type[PermanentError]:
    """Retry transport failures, request timeouts, rate limits and server errors."""
    if isinstance(exc, httpx.HTTPStatusError):
        code = exc.response.status_code
        if code not in {408, 429} and not 500 <= code < 600:
            return PermanentError
    return TransientError


def tls_verification() -> bool | ssl.SSLContext:
    """Opt into pre-3.13 certificate profile rules for a trusted legacy CA."""
    if not SETTINGS.legacy_ca_compatibility:
        return True
    context = ssl.create_default_context()
    context.verify_flags &= ~ssl.VERIFY_X509_STRICT
    return context
