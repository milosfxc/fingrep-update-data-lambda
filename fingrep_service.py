import sys
from datetime import datetime, date, timezone, timedelta
import inspect
from functools import lru_cache
from time import perf_counter
from typing import List
import numpy as np
from massive.websocket.models import WebSocketMessage, Feed, Market
import pandas as pd
import requests
import aws_service
import clickhouse_service
import config
import polars as pl
import db_ops
import finviz
from fundamentals_service import get_company_fundamentals
import polygon_service
import utils
from ta_utils import rsi_tv_existing_tickers
from utils import get_utc_date, is_number
from db_ops_v2 import upsert_data_smart
pd.set_option('display.max_rows', None)  # Show all rows
pd.set_option('display.max_columns', None)  # Show all columns
pd.set_option('display.width', None)  # To allow the console to use the full width
pd.set_option("future.no_silent_downcasting", True)
from config import logger
from threading import Lock, Timer, current_thread


def call_and_update_market_breadth(date):
    db_ops.update_market_breadth(date)


def get_grouped_daily_bars(date_str: str) -> pd.DataFrame:
        data = polygon_service.request_grouped_daily_bars(date=date_str)
        if data['resultsCount'] == 0:
            return pd.DataFrame()
        df = pd.DataFrame(data['results'])
        # Checks resultsCount and the actual results array length
        row_count = len(df)
        if row_count < 8000:
            logger.critical(f"Request_grouped_daily_bars has returned {row_count} and expected at least 9000. Exiting the script.",stack_info=True)
            sys.exit(1)
        # Removes rows that contain at least one NaN OHLC value
        tickers_with_nan = df.loc[df[['o', 'h', 'l', 'c']].isna().any(axis=1), 'T'].tolist()
        if tickers_with_nan:
            logger.warning(f": The following tickers had at least one NaN OHLC value on the date {get_utc_date(days=config.days)}: ",
                           tickers_with_nan)
        # Volume column conversion to integer
        df['v'] = df['v'].astype(int)
        return df


def get_and_insert_aggregated_bars(ticker, ticker_id, date_from, limit):

    data = polygon_service.request_aggregate_daily_bars(ticker, date_from, limit)
    df_aggregated_daily = pd.DataFrame(data['results'])
    # Prepare for insert
    df_aggregated_daily['v'] = df_aggregated_daily['v'].astype(int)
    df_aggregated_daily['share_id'] = ticker_id
    # vwap is optional, but needs to be present for the clickhouse insert statement
    if 'vw' not in df_aggregated_daily.columns: df_aggregated_daily['vw'] = np.nan
    df_aggregated_daily.drop(['n', 'otc'], axis=1, errors='ignore', inplace=True)
    df_aggregated_daily.rename(columns={'v': 'volume', 'o': 'open', 'c': 'close', 'h': 'high', 'l': 'low', 'vw': 'vwap', 't': 'date'}, inplace=True)
    df_aggregated_daily.dropna(subset=['close'], inplace=True)
    df_aggregated_daily[['open', 'high', 'low']] = df_aggregated_daily[['open', 'high', 'low']].fillna(df_aggregated_daily['close'])
    df_aggregated_daily['date'] = pd.to_datetime(df_aggregated_daily['date'], unit='ms').dt.date
    if set(df_aggregated_daily.columns) != utils.timeframe_d_columns:
        logger.critical(f'Ticker {ticker} had only the following columns: {df_aggregated_daily.columns}')
    if config.scale_factor > 1:
        df_aggregated_daily[utils.scaled_columns] = df_aggregated_daily[utils.scaled_columns] * config.scale_factor
    else:
        # Insert into database
        clickhouse_service.upsert_daily_aggregates(df_aggregated_daily.to_dict(orient='records'), 'timeframe_d', ticker_id)


def insert_grouped_daily_bars(df: pd.DataFrame, dt: date):
    df['date'] = dt
    df = df.drop(['T', 'n', 't'], axis=1)
    df['id'] = df['id'].astype(int)
    df.rename(columns={'v': 'volume', 'o': 'open', 'c': 'close', 'h': 'high', 'l': 'low', 'id': 'share_id', 'vw': 'vwap'}, inplace=True)
    if config.scale_factor > 1:
        df[utils.scaled_columns] = df[utils.scaled_columns] * config.scale_factor
    clickhouse_service.upsert_grouped_daily(df, 'timeframe_d')


def get_new_ticker_data_and_insert(ticker, finviz_df):
    method_name = inspect.currentframe().f_code.co_name
    try:
        ticker_data = polygon_service.request_ticker_details_v3(ticker)
    except requests.RequestException:
        db_ops.insert_banned_ticker(ticker)
        logger.warning(f"{method_name} - Couldn't obtain ticker details.")
        return

    finviz_ticker_df = finviz_df.query("ticker == @ticker")
    if not finviz_ticker_df.empty:
        finviz_data = {
            'sector': finviz_ticker_df['sector'].values[0],
            'industry': finviz_ticker_df['industry'].values[0],
            'country': finviz_ticker_df['country'].values[0]
        }
    else:
        finviz_data = finviz.get_sic(ticker)
    shares_data, shares_info_data = extract_ticker_details_v3(ticker_data, finviz_data)
    # Check if ticker type is allowed
    if shares_data.get("share_type_id") is None:
        logger.warning(f"NO share_type_id for ticker {ticker}")
        return
    elif shares_data.get("share_type_id") not in utils.allowed_share_type_ids:
        db_ops.insert_banned_ticker(ticker)
        return
    # Insert ticker
    ticker_id = db_ops.insert_new_ticker(shares_data, shares_info_data)
    if not ticker_id: return
    # Starter plan required for 2+ years historical data
    date_from = datetime.utcnow().replace(tzinfo=timezone.utc).date() - timedelta(days=365 * config.years)
    # Daily timeframe data
    get_and_insert_aggregated_bars(ticker, ticker_id, date_from, 5000)
    # 1m timeframe data
    if config.ENABLE_INSERT_NEW_TICKERS_1M_TIMEFRAME:
        insert_minute_bars_for_ticker(ticker, ticker_id, get_utc_date(config.days + config.days_1m, as_str=False), get_utc_date(config.days, as_str=False))
    # Update market metrics
    if config.ENABLE_MARKET_METRICS:
        fetch_and_insert_market_metrics(ticker, ticker_id)
    # Fundamental data and trade info
    cik = shares_info_data.get('cik')
    if config.ENABLE_INSERT_FUNDAMENTALS and cik is not None and ticker_id is not None and shares_data.get('share_type_id') not in(6, 8):
        get_company_fundamentals(ticker, ticker_id, config.report_start_date)


# Separates data for shares and share_info tables
def extract_ticker_details_v3(ticker_details, finviz_data):
    shares_outstanding = ticker_details.get('share_class_shares_outstanding')
    weighted_shares_outstanding = ticker_details.get('weighted_shares_outstanding')
    # SIC
    sector_id = db_ops.get_cached_foreign_keys()['sectors'].get(finviz_data.get('sector'))
    industry_id = db_ops.get_cached_foreign_keys()['industries'].get(finviz_data.get('industry'))
    country_id = db_ops.get_cached_foreign_keys()['countries'].get(finviz_data.get('country'))
    if not sector_id and finviz_data.get('sector'): logger.error(f'Update sectors table for {finviz_data['sector']}')
    if not industry_id and finviz_data.get('industry'): logger.error(f'Update industries table for {finviz_data['industry']}')
    if not country_id and finviz_data.get('country'): logger.error(f'Update countries table for {finviz_data['country']}')

    ticker_data = {
        'ticker': ticker_details.get('ticker'),
        'cik': ticker_details.get('cik'),
        'name': utils.remove_stock_suffix(ticker_details.get('name')),
        'exchange_id': db_ops.get_cached_foreign_keys()['exchanges'].get(ticker_details.get('primary_exchange')),
        'homepage_url': ticker_details.get('homepage_url'),
        'ipo_date': ticker_details.get('list_date'),
        'share_type_id': db_ops.get_cached_foreign_keys()['share_types'].get(ticker_details.get('type')),
        'composite_figi': ticker_details.get('composite_figi'),
        'shares_outstanding': shares_outstanding * config.scale_factor if is_number(shares_outstanding) else None,
        'weighted_shares_outstanding': weighted_shares_outstanding * config.scale_factor if is_number(weighted_shares_outstanding) else None,
        'sector_id': sector_id,
        'industry_id': industry_id,
        'country_id': country_id
    }

    shares = {key: value for key, value in ticker_data.items() if
              key not in ['weighted_shares_outstanding', 'ipo_date', 'shares_outstanding', 'cik', 'homepage_url', 'composite_figi']}
    shares_info = {key: ticker_data[key] for key in
                   ['weighted_shares_outstanding', 'ipo_date', 'shares_outstanding', 'cik', 'homepage_url', 'composite_figi']}

    return shares, shares_info


def update_rsi_existing_tickers():
    df_last_100 = db_ops.get_last_100()
    df_last_100.sort_values(by='date', ascending=True, inplace=True)
    df_last_100['rsi'] = df_last_100.groupby('share_id', as_index=False).apply(
        lambda group: rsi_tv_existing_tickers(group), include_groups=False).reset_index(level=0, drop=True)
    utc_now = datetime.utcnow().replace(tzinfo=timezone.utc).date() - timedelta(days=config.days)
    df_last_100 = df_last_100.query("date == @utc_now")
    df_last_100 = df_last_100.drop(columns=['close', 'high', 'low'])
    df_last_100.dropna(subset=['rsi'], inplace=True)
    update_data = [(row['rsi'], row['share_id'], row['date'])
                   for index, row in df_last_100.iterrows()]
    # Update db
    db_ops.update_rsi(update_data)


def get_splits() -> list[str]:
    try:
        res = polygon_service.request_splits()
        return [entry['ticker'] for entry in res]
    except TypeError as e:
        logger.error(f"get_splits - TypeError {e}")
    except requests.RequestException as e:
        logger.error(f"get_splits - RequestException {e}")
    return []

def get_prev_grouped_daily_bars():
    for i in range(1,10):
        prev_date = get_utc_date(days=config.days + i, as_str=False)
        if prev_date.weekday() in (5, 6):
            continue
        df = get_grouped_daily_bars(date_str=prev_date.strftime("%Y-%m-%d"))
        if not df.empty:
            return df
    logger.critical(f"Couldn't obtain previous day grouped daily data. Exiting the script.", exc_info=True)
    sys.exit(1)

def get_all_tickers(date_str: str):
    return polygon_service.request_all_tickers(date=date_str)

def update_market_metrics_shares_outstanding(ticker:str, ticker_id:int):
    try:
        shares_outstanding = None
        ticker_details = polygon_service.request_ticker_details_v3(ticker)
        if 'share_class_shares_outstanding' in ticker_details:
            shares_outstanding = ticker_details['share_class_shares_outstanding']
        elif 'weighted_shares_outstanding' in ticker_details:
            shares_outstanding = ticker_details['weighted_shares_outstanding']

        if shares_outstanding:
            db_ops.upsert_statement_v2({'share_id': ticker_id, 'date': utils.get_utc_date(config.days,True),'shares_outstanding': shares_outstanding},
                                       'market_metrics',
                                       ['share_id', 'date'])
    except Exception as e:
        logger.error(f"update_market_metrics_shares_outstanding couldn't find shares outstanding for ticker/share_id {ticker}/{ticker_id}: {e}")


def fetch_and_insert_market_metrics(ticker:str, ticker_id:int):
    try:
        # Short interest
        short_interest = polygon_service.request_short_interest(tickers=[ticker], date=config.date_from, date_operator='.gte')
        if short_interest:
            si_list = utils.safe_filter_dict_keys(
                data=short_interest,
                keys_to_keep= {'settlement_date', 'short_interest', 'avg_daily_volume', 'days_to_cover'},
                keys_to_add= {'share_id': ticker_id},
                rename= {'settlement_date': 'date', 'avg_daily_volume': 'avg_f_volume', 'days_to_cover': 'short_interest_ratio'}
            )
            upsert_data_smart(si_list,'market_metrics', {'share_id', 'date'})
        # Short volume
        short_volume = polygon_service.request_short_volume(tickers=[ticker], date=config.date_from, date_operator='.gte')
        if short_volume:
            sv_list = utils.safe_filter_dict_keys(
                data=short_volume,
                keys_to_keep={'date', 'short_volume', 'total_volume', 'short_volume_ratio', 'exempt_volume', 'non_exempt_volume'},
                keys_to_add={'share_id': ticker_id},
                rename={'total_volume': 'f_volume'}
            )
            upsert_data_smart(sv_list,'market_metrics')

    except Exception as e:
        logger.error(f"insert_market_metrics couldn't insert market metrics for ticker/share_id {ticker}/{ticker_id}: {e}")


def fetch_and_update_market_metrics(ticker_id_map:dict):
    try:
        tickers = list(ticker_id_map.keys())
        # Short volume
        for i in range(0, len(tickers), 500):
            short_volumes = polygon_service.request_short_volume(tickers=tickers[i:i+500], date=utils.get_utc_date(config.days))
            if short_volumes:
                sv_list = []
                for short_volume in short_volumes:
                    sv_list_item = utils.safe_filter_dict_keys(
                        data=[short_volume],
                        keys_to_keep={'date', 'short_volume', 'total_volume', 'short_volume_ratio', 'exempt_volume',
                                      'non_exempt_volume'},
                        keys_to_add={'share_id': ticker_id_map[short_volume['ticker']]},
                        rename={'total_volume': 'f_volume'}
                    )
                    sv_list.extend(sv_list_item)
                # Update database
                upsert_data_smart(sv_list,'market_metrics', {'share_id', 'date'})

        # Short interest
        for i in range(0, len(tickers), 500):
            short_interests = polygon_service.request_short_interest(tickers=tickers[i:i+500],date=utils.get_utc_date(config.days))
            if short_interests:
                si_list = []
                for short_interest in short_interests:
                    si_list_item = utils.safe_filter_dict_keys(
                        data=[short_interest],
                        keys_to_keep= {'settlement_date', 'short_interest', 'avg_daily_volume', 'days_to_cover'},
                        keys_to_add= {'share_id': ticker_id_map[short_interest['ticker']]},
                        rename= {'settlement_date': 'date', 'avg_daily_volume': 'avg_f_volume', 'days_to_cover': 'short_interest_ratio'}
                    )
                    si_list.extend(si_list_item)
                # Update database
                upsert_data_smart(si_list,'market_metrics', {'share_id', 'date'})

    except Exception as e:
        logger.error(f"fetch_and_update_market_metrics couldn't update market metrics for date {utils.get_utc_date(config.days)}.")


@lru_cache
def _get_utc_market_hours(date_obj: date) -> tuple[datetime, datetime, datetime, datetime, datetime]:
    market_open_utc = utils.us_market_open_utc(date_obj)
    premarket_open_utc = market_open_utc - timedelta(hours=5.5)
    overnight_open_utc = premarket_open_utc - timedelta(hours=7)
    market_close_utc = market_open_utc + timedelta(hours=6.5)
    aftermarket_close_utc = market_close_utc + timedelta(hours=4)
    return overnight_open_utc, premarket_open_utc, market_open_utc, market_close_utc, aftermarket_close_utc


def _get_session(bar: datetime | pl.Expr, trading_date: date) -> int | pl.Expr | None:
    overnight, premarket, market_open, market_close, aftermarket_close = _get_utc_market_hours(trading_date)

    sessions = (
        (overnight, premarket, 3),
        (premarket, market_open, 0),
        (market_open, market_close, 1),
        (market_close, aftermarket_close, 2),
    )

    if isinstance(bar, datetime):
        for start, end, session in sessions:
            if start <= bar < end:
                return session

        return None

    return pl.coalesce([
        pl.when(
            bar.is_between(
                start.replace(tzinfo=None),
                end.replace(tzinfo=None),
                closed="left"
            )
        ).then(session)
        for start, end, session in sessions
    ]).cast(pl.UInt8)


def _build_bar_dict(ohlcv_dict: dict, share_id: int, bar_datetime: datetime, trading_date: date) -> dict | None:

    session = _get_session(bar_datetime, trading_date)

    if session is None:
        return None

    return {
        'datetime': bar_datetime.replace(tzinfo=None),
        'close': ohlcv_dict['c'],
        'high': ohlcv_dict['h'],
        'low': ohlcv_dict['l'],
        'open': ohlcv_dict['o'],
        'session': _get_session(bar_datetime, trading_date),
        'time': bar_datetime.hour * 100 + bar_datetime.minute,
        'volume': int(ohlcv_dict['v']),
        'vwap': ohlcv_dict['vw'],
        'share_id': share_id,
    }


def insert_minute_bars_for_date(tickers: dict[str,int], date_obj: date, flat_file: bool):
    insert_list = []
    if flat_file:
        df = aws_service.get_minute_aggregates(date_obj)
        if df.is_empty():
            logger.error(f'Could not obtain flat data for date {date_obj}.')
            return
        df = df.with_columns(pl.col('ticker').replace_strict(tickers, default=None).alias('share_id')).filter(pl.col('share_id').is_not_null())
        df = df.with_columns(pl.from_epoch('window_start', time_unit='ns').alias('datetime'))
        df = df.with_columns(
            pl.col('datetime').dt.strftime("%H%M").cast(pl.UInt16).alias('time'),
            pl.col('volume').cast(pl.UInt64),
            pl.lit(0).cast(pl.Float32).alias('vwap'),
            _get_session(pl.col('datetime'), date_obj).alias('session'),
        )
        df = df.drop(['ticker', 'window_start', 'transactions'])
        df = df.sort(['share_id', 'datetime'])
        clickhouse_service.insert_timeframe_1m(insert_list=df.to_dicts(), date_obj=date_obj, check_duplicates=True, chunk_size=500_000)
    else:
        overnight_open_utc, premarket_open_utc, market_open_utc, market_close_utc, aftermarket_close_utc = _get_utc_market_hours(date_obj)
        check_duplicate = True
        for ticker, share_id in tickers.items():
            data = polygon_service.request_aggregate_bars(ticker=ticker,
                                                          timeframe="minute",
                                                          multiplier=1,
                                                          date_start=int(overnight_open_utc.timestamp() * 1000),
                                                          date_end=int(aftermarket_close_utc.timestamp() * 1000),
                                                          limit=50000)
            if data is None or 'results' not in data: continue
            for ohlcv_dict in data['results']:
                bar_datetime = datetime.fromtimestamp(ohlcv_dict['t'] / 1000, timezone.utc)
                insert_dict = _build_bar_dict(ohlcv_dict, share_id, bar_datetime, date_obj)
                if insert_dict:
                    insert_list.append(insert_dict)
                else:
                    logger.warning(f'_build_bar_dict returned None for {ohlcv_dict} at {bar_datetime}.')
            if len(insert_list) > 10_000:
                clickhouse_service.insert_timeframe_1m(insert_list=insert_list, date_obj=date_obj, check_duplicates=check_duplicate)
                check_duplicate = False
                insert_list.clear()
        clickhouse_service.insert_timeframe_1m(insert_list=insert_list, date_obj=date_obj, check_duplicates=check_duplicate, chunk_size=10_000)


def insert_minute_bars_for_ticker(ticker: str, share_id: int, date_start: date, date_end: date):
    date_iter = date_start
    insert_list = []
    # Loop over working days
    while date_iter < date_end:
        if date_iter.weekday() <= 4:
            # UTC market hours schedule
            overnight_open_utc, premarket_open_utc, market_open_utc, market_close_utc, aftermarket_close_utc = _get_utc_market_hours(date_iter)
            request_date_start = int(overnight_open_utc.timestamp() * 1000)
            request_date_end = int(aftermarket_close_utc.timestamp() * 1000)
            # Request data
            data = polygon_service.request_aggregate_bars(ticker=ticker, timeframe="minute", multiplier=1, date_start=request_date_start, date_end=request_date_end, limit=50000)
            if isinstance(data, dict) and 'results' in data:
                for ohlcv_dict in data['results']:
                    bar_datetime_utc = datetime.fromtimestamp(ohlcv_dict['t'] / 1000, timezone.utc)
                    insert_dict = _build_bar_dict(ohlcv_dict, share_id, bar_datetime_utc, date_iter)
                    if insert_dict:
                        insert_list.append(insert_dict)
                    else:
                        logger.warning(f'_build_bar_dict returned None for {ohlcv_dict} at {bar_datetime_utc}.')
        date_iter = date_iter + timedelta(days=1)
    # Insert data
    if insert_list:
        clickhouse_service.insert_timeframe_1m(insert_list=insert_list, share_id=share_id)


TRADING_DATE_OFFSET = timedelta(hours=1)


def run_aggregates_stream(subscription: str):
    agg_dict = {}
    flush_timer = None
    flush_lock = Lock()
    existing_tickers = db_ops.get_existing_tickers()

    logger.info("Loaded %d tickers", len(existing_tickers))

    def _flush():
        nonlocal flush_timer

        with flush_lock:
            if flush_timer is not current_thread():
                return

            flush_timer = None

            if not agg_dict:
                return

            insert_list = list(agg_dict.values())
            start = perf_counter()

            try:
                clickhouse_service.insert_timeframe_1m(insert_list=insert_list,check_duplicates=False)

            except Exception:
                logger.exception("Batch insertion failed | rows=%d", len(insert_list))
                return

            agg_dict.clear()

            logger.info(
                "Batch inserted | rows=%d | elapsed=%.3fs | first_bar=%s | last_bar=%s",
                len(insert_list),
                perf_counter() - start,
                min(row['datetime'] for row in insert_list),
                max(row['datetime'] for row in insert_list)
            )

    def _schedule_flush():
        nonlocal flush_timer

        # Caller must already hold flush_lock.
        if flush_timer is not None:
            flush_timer.cancel()

        flush_timer = Timer(
            config.FLUSH_AFTER_IDLE_SECONDS,
            _flush
        )
        flush_timer.daemon = True
        flush_timer.start()

    def _handle_aggregates(msgs: List[WebSocketMessage]):
        batch = {}

        for m in msgs:
            share_id = existing_tickers.get(m.symbol)

            if share_id is None:
                continue

            ts = m.start_timestamp // 1000
            bar_datetime = datetime.fromtimestamp(ts, timezone.utc)
            trading_date = (bar_datetime - TRADING_DATE_OFFSET).date()

            insert_dict = _build_bar_dict(
                {
                    'o': m.open,
                    'h': m.high,
                    'l': m.low,
                    'c': m.close,
                    'v': m.volume,
                    'vw': m.vwap
                },
                share_id,
                bar_datetime,
                trading_date
            )

            if insert_dict is None:
                continue

            batch[(share_id, ts)] = insert_dict

        if batch:
            with flush_lock:
                agg_dict.update(batch)
                _schedule_flush()

    ws = polygon_service.create_ws_client([subscription], Feed.Delayed, Market.Stocks,False)

    ws.run(handle_msg=_handle_aggregates)
