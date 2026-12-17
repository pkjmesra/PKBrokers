from datetime import datetime
from unittest.mock import Mock, patch

import pytz

from pkbrokers.kite.instrumentHistory import KiteTickerHistory


def test_minute_history_uses_full_nse_session_minutes():
    history = KiteTickerHistory.__new__(KiteTickerHistory)
    history.logger = Mock()
    history.RATE_LIMIT = 3
    history._is_market_open = lambda: False
    history.failed_tokens = []
    history.get_historical_data = Mock(
        return_value={"status": "success", "data": {"candles": []}}
    )

    now = datetime(2026, 12, 16, 15, 30, tzinfo=pytz.timezone("Asia/Kolkata"))
    with patch(
        "pkbrokers.kite.instrumentHistory.PKDateUtilities.currentDateTime",
        return_value=now,
    ), patch(
        "pkbrokers.kite.instrumentHistory.PKDateUtilities.YmdStringFromDate",
        side_effect=lambda value: value.strftime("%Y-%m-%d"),
    ):
        history.get_multiple_instruments_history(
            instruments=[1],
            interval="minute",
            past_offset=375,
            forceFetch=True,
            delay=0,
        )

    call = history.get_historical_data.call_args.kwargs
    assert call["from_date"] == "2026-12-16"
