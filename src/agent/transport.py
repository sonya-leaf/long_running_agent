import httpx

from . import PermanentError, TransientError


def classify_http_error(exc: Exception) -> type[TransientError] | type[PermanentError]:
    if isinstance(exc, httpx.HTTPStatusError):
        code = exc.response.status_code

        if code not in {408, 429} and not 500 <= code < 600:
            return PermanentError

    return TransientError
