"""MID: v45 早盤大振幅上漲股，午後站回均價時放空；完成分K確認後以即時報價入場。

對應回測 analysis_strategy_broken_each_stock_special_short_v45.py：
1. 早盤條件：09:00 至 morning_window_end（不含）已完成分K
   振幅（最高−最低）／昨收 >= morning_range_percent，且區間最後一根 close 相對昨收 >= morning_close_rise_percent。
2. 訊號：signal_start～signal_end（含）間，相鄰兩根已完成分K average 皆有效，
   前一棒 close < average、本棒 close > average（回落後站回均價），取第一個訊號。
3. 入場：回測為訊號棒下一根 open；實機於訊號棒下一分鐘起以即時報價入場，不晚於 entry_deadline。
入場前分K觸及漲跌停，當日不做（同回測框架）。平倉時間由主程式 MID_FORCE_CLOSE_TIME 控制（v45 為 13:00）。
"""
from dataclasses import dataclass
from datetime import timedelta
from decimal import Decimal
import math


def positive(value):
    try:
        number = float(value)
        return number if math.isfinite(number) and number > 0 else None
    except (TypeError, ValueError, OverflowError):
        return None


def _valid_time(value):
    return (isinstance(value, tuple) and len(value) == 2 and all(type(x) is int for x in value)
            and 0 <= value[0] < 24 and 0 <= value[1] < 60)


def _add_minute(value):
    return divmod(value[0] * 60 + value[1] + 1, 60)


@dataclass(frozen=True)
class MidConfig:
    morning_window_end: tuple = (11, 0)
    morning_range_percent: float = 10.0
    morning_close_rise_percent: float = 2.5
    signal_start: tuple = (11, 0)
    signal_end: tuple = (12, 15)
    entry_deadline: tuple = (12, 16)

    def validate(self):
        for value in (self.morning_window_end, self.signal_start, self.signal_end, self.entry_deadline):
            if not _valid_time(value):
                raise ValueError('MID invalid time')
        if not (9, 0) < self.morning_window_end <= self.signal_start <= self.signal_end:
            raise ValueError('MID 時間須 09:00 < morning_window_end <= signal_start <= signal_end')
        if not _add_minute(self.signal_end) <= self.entry_deadline < (13, 0):
            raise ValueError('MID entry_deadline 須不早於 signal_end 下一分鐘且早於13:00')
        for value in (self.morning_range_percent, self.morning_close_rise_percent):
            if type(value) not in (int, float) or not math.isfinite(value) or not 0 <= value < 20:
                raise ValueError('MID 早盤門檻百分比須介於0與20')

    def find_candidate(self, bars, previous_close, now, limit_up, limit_down):
        """回傳 (候選欄位, 淘汰原因)。淘汰原因為 None 表示尚未決定；每次重播已完成分K，結果可重現。

        分K時間重複、非整分鐘或順序異常拋出 ValueError，由候選流程記錄後於下一輪重查。
        """
        base = now.replace(second=0, microsecond=0)
        session = base.replace(hour=9, minute=0)
        completed = [bar for bar in bars if session <= bar['dt'] < base]
        times = [bar['dt'] for bar in completed]
        if times != sorted(set(times)) or any(t.second or t.microsecond for t in times):
            raise ValueError('MID 分K時間重複、非整分鐘或順序異常，等待下一輪')
        limit_up, limit_down = Decimal(str(limit_up)), Decimal(str(limit_down))
        for bar in completed:
            if Decimal(str(bar['high'])) >= limit_up or Decimal(str(bar['low'])) <= limit_down:
                return None, 'limit_touched'  # 入場前觸及漲跌停，當日不做（同回測框架）。
        if (base.hour, base.minute) < self.morning_window_end:
            return None, None  # 早盤區間尚未完整，等待。
        morning = [bar for bar in completed if (bar['dt'].hour, bar['dt'].minute) < self.morning_window_end]
        if not morning:
            return None, 'morning_bars_missing'
        close = Decimal(str(previous_close))
        high = max(Decimal(str(bar['high'])) for bar in morning)
        low = min(Decimal(str(bar['low'])) for bar in morning)
        morning_range = (high - low) / close * 100
        morning_rise = (Decimal(str(morning[-1]['close'])) / close - 1) * 100
        if (morning_range < Decimal(str(self.morning_range_percent))
                or morning_rise < Decimal(str(self.morning_close_rise_percent))):
            return None, 'morning_condition_unmet'
        for previous, bar in zip(completed, completed[1:]):
            hm = (bar['dt'].hour, bar['dt'].minute)
            if hm < self.signal_start:
                continue
            if hm > self.signal_end:
                break
            average = positive(bar.get('average'))
            prev_average = positive(previous.get('average'))
            if average is None or prev_average is None:
                continue  # 與回測相同：average 無效的棒中斷配對，不補算。
            if not (Decimal(str(previous['close'])) < Decimal(str(prev_average))
                    and Decimal(str(bar['close'])) > Decimal(str(average))):
                continue
            entry_time = bar['dt'] + timedelta(minutes=1)
            if (entry_time.hour, entry_time.minute) > self.entry_deadline:
                return None, 'entry_after_deadline'
            return {
                'mid_signal_time': bar['dt'].isoformat(), 'mid_previous_bar_time': previous['dt'].isoformat(),
                'mid_signal_close': bar['close'], 'mid_signal_average': average,
                'mid_previous_close_bar': previous['close'], 'mid_previous_average': prev_average,
                'mid_morning_high': float(high), 'mid_morning_low': float(low),
                'mid_morning_range_percent': float(morning_range),
                'mid_morning_rise_percent': float(morning_rise),
                'mid_entry_time': entry_time.isoformat(),
            }, None
        if (base.hour, base.minute) > self.signal_end:
            return None, 'no_signal_in_window'  # 訊號區間各棒皆已完成仍無訊號。
        return None, None
