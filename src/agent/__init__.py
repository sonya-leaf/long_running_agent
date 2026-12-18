"""Literature review, evidence retrieval and publication."""


class TransientError(Exception):
    """The operation can be retried within the configured attempt budget."""


class PermanentError(Exception):
    """Repeating the same operation cannot resolve this failure."""
