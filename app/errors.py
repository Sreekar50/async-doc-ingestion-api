class RetryableError(Exception):
    def __init__(self, msg="", retry_after=None):
        super().__init__(msg)
        self.retry_after = retry_after


class PermanentError(Exception):
    pass


class LLMTimeout(RetryableError):
    pass


class LLMServerError(RetryableError):
    def __init__(self, status=500):
        super().__init__(f"llm returned {status}")


class LLMRateLimited(RetryableError):
    def __init__(self, retry_after):
        super().__init__(f"llm rate limited, retry after {retry_after:.2f}s", retry_after)
