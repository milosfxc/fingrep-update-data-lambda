import time

import config
import fingrep_service
import utils
from datetime import date, datetime, timedelta
from fingrep_service import insert_minute_bars_for_ticker, insert_minute_bars_for_date
from db_ops import get_foreign_keys, get_existing_tickers

if __name__ == "__main__":
    # insert_minute_bars_for_date(get_existing_tickers(), date(2026, 11, 4), True)
    # for ticker, share_id in get_existing_tickers().items():
    #     print(ticker)
        # insert_minute_bars_for_ticker(ticker, share_id,  date(2026, 11, 2), date(2026, 11, 3))
    # ts = time.perf_counter()
    # insert_minute_bars_for_date(get_existing_tickers(), date(2026, 10, 27), True)
    # print(time.perf_counter() - ts)
    # start_date, end_date = datetime.strptime(config.days_range[0], "%Y-%m-%d").date(), datetime.strptime(config.days_range[1],
    #                                                                                               "%Y-%m-%d").date()
    # curr_date = utils.get_utc_date(days=0, as_str=False)
    # while start_date <= end_date:
    #     config.days = (curr_date - start_date).days
    #     print(start_date)
    #     print(config.days)
    #     print(utils.get_utc_date(config.days,as_str=False))
    #     print("######")
    #     start_date += timedelta(days=1)
    # fingrep_service.get_splits()
    insert_minute_bars_for_ticker('AAL', 5005,  date(2026, 12, 10), date(2026, 12, 11))
