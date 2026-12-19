"""Timeframe enum and boundary helpers for bar aggregation."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from enum import Enum


class Timeframe(Enum):
    """Standard bar timeframes.

    Parameters
    ----------
    value:
        String identifier used for serialisation (e.g. ``"1m"``).
    """

    M1 = "1m"
    M5 = "5m"
    M15 = "15m"
    M30 = "30m"
    H1 = "1h"
    H4 = "4h"
    D1 = "1d"
    W1 = "1w"

    @property
    def minutes(self) -> int:
        """Duration in minutes.

        Returns
        -------
        int
            Number of minutes in one bar of this timeframe.

        Raises
        ------
        ValueError
            If the timeframe cannot be expressed as a fixed number of minutes
            (currently not applicable, but reserved for monthly/yearly frames).
        """
        _minutes: dict[Timeframe, int] = {
            Timeframe.M1: 1,
            Timeframe.M5: 5,
            Timeframe.M15: 15,
            Timeframe.M30: 30,
            Timeframe.H1: 60,
            Timeframe.H4: 240,
            Timeframe.D1: 1440,
            Timeframe.W1: 10080,
        }
        return _minutes[self]

    def align_timestamp(self, dt: datetime) -> datetime:
        """Round *dt* down to the nearest period boundary.

        Parameters
        ----------
        dt:
            Any timezone-aware or naive datetime. Returned value preserves
            timezone information.

        Returns
        -------
        datetime
            Start of the period that contains *dt*.
        """
        if self is Timeframe.D1:
            return dt.replace(hour=0, minute=0, second=0, microsecond=0)
        if self is Timeframe.W1:
            # ISO weekday: Monday=1 … Sunday=7; align to Monday 00:00
            days_since_monday = dt.weekday()  # 0=Monday
            monday = dt - timedelta(days=days_since_monday)
            return monday.replace(hour=0, minute=0, second=0, microsecond=0)
        # sub-daily: align by total minutes since epoch
        total_minutes = int(dt.timestamp()) // 60
        aligned_minutes = (total_minutes // self.minutes) * self.minutes
        aligned_ts = datetime.fromtimestamp(
            aligned_minutes * 60,
            tz=dt.tzinfo if dt.tzinfo is not None else UTC,
        )
        return aligned_ts

    def next_boundary(self, dt: datetime) -> datetime:
        """Return the first period boundary strictly after *dt*.

        Parameters
        ----------
        dt:
            Reference datetime (timezone-aware or naive).

        Returns
        -------
        datetime
            Start of the next period after the one containing *dt*.
        """
        return self.align_timestamp(dt) + timedelta(minutes=self.minutes)
