

from functools import lru_cache
import time

if __name__ == "__main__":

    @lru_cache(maxsize=3)
    def fetch_session_stats(ticker: str, session: str) -> dict[str, int]:
        # Simulate an expensive I/O or query bottleneck
        time.sleep(2)
        return {"ticker": ticker, "session": session, "bar_count": 390}


    # 1. Cache miss (~0.5s)
    print(fetch_session_stats("AAPL", "rth"))

    # 2. Cache hit (instantaneous, body does not run)
    print(fetch_session_stats("AAPL", "rth"))

    # 3. Fill remaining cache slots (now holds: AAPL/rth, MSFT/rth, NVDA/rth)
    fetch_session_stats("MSFT", "rth")
    fetch_session_stats("NVDA", "rth")

    # 4. Adding a 4th distinct key evicts the least recently used entry ("AAPL", "rth")
    fetch_session_stats("TSLA", "rth")

    # 5. Inspect hits, misses, current size, and maxsize
    print(fetch_session_stats.cache_info())
    # CacheInfo(hits=1, misses=4, maxsize=3, currsize=3)

    # 6. Drop all cached entries when underlying data changes
    fetch_session_stats.cache_clear()