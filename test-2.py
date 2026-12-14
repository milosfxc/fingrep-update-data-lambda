
from fingrep_service import _get_utc_market_hours
from utils import get_utc_date
if __name__ == "__main__":
    print(_get_utc_market_hours(get_utc_date(days=0, as_str=False)))
    print(_get_utc_market_hours(get_utc_date(days=0, as_str=False)))
    print(_get_utc_market_hours(get_utc_date(days=5, as_str=False)))
    print(_get_utc_market_hours(get_utc_date(days=4, as_str=False)))
    print(_get_utc_market_hours(get_utc_date(days=0, as_str=False)))

