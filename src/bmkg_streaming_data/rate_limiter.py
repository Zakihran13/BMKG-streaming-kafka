import asyncio
import time
from typing import Optional


class RateLimiter:
    """
    Global rate limiter using token bucket algorithm.
    Allows a fixed number of requests per time window.
    """

    def __init__(self, max_requests: int, time_window: int):
        """
        Initialize the rate limiter.

        Args:
            max_requests: Maximum number of requests allowed
            time_window: Time window in seconds (e.g., 60 for 1 minute)
        """
        self.max_requests = max_requests
        self.time_window = time_window
        self.tokens = max_requests
        self.last_refill = time.time()
        self.lock = asyncio.Lock()

    async def acquire(self) -> None:
        """
        Acquire a token. Waits if no tokens are available.
        """
        async with self.lock:
            while self.tokens <= 0:
                # Calculate how long to wait until next refill
                time_passed = time.time() - self.last_refill
                if time_passed >= self.time_window:
                    # Refill tokens
                    self.tokens = self.max_requests
                    self.last_refill = time.time()
                else:
                    # Wait before checking again
                    wait_time = min(0.1, self.time_window - time_passed)
                    await asyncio.sleep(wait_time)
                    time_passed = time.time() - self.last_refill
                    if time_passed >= self.time_window:
                        self.tokens = self.max_requests
                        self.last_refill = time.time()

            # Consume a token
            self.tokens -= 1

    def get_available_tokens(self) -> int:
        """Get the number of available tokens."""
        time_passed = time.time() - self.last_refill
        if time_passed >= self.time_window:
            return self.max_requests
        return self.tokens

    def get_wait_time(self) -> float:
        """Get approximate time to wait until next token is available."""
        if self.tokens > 0:
            return 0.0

        time_passed = time.time() - self.last_refill
        if time_passed >= self.time_window:
            return 0.0

        return self.time_window - time_passed


# Global rate limiter instance: 15 requests per 60 seconds (1 minute)
global_rate_limiter = RateLimiter(max_requests=15, time_window=60)
