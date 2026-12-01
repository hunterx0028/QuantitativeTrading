"""DWN: v44 開盤先重挫、09:30 附近反彈站上均價後再跌破放空；完成分K確認後以即時報價入場。

對應回測 analysis_strategy_broken_each_stock_special_short_v44.py：
1. 前一日量比：前一交易日量 ÷ 前 N 個交易日（含前一日）平均量 >= 門檻。
   量能沿用 aggregate v3 產生的 stock_data.vol_history_by_symbol（分K加總、單位股，與 VOL 相同來源）。
2. 開盤重挫：09:00 至 early_window_end（不含）已完成分K最低價相對昨收跌幅 >= 門檻。
3. 訊號：signal_start～signal_end（含）間，相鄰兩根已完成分K average 皆有效，
   前一棒 close > average、本棒 close < average，取第一個訊號。
4. 入場：回測為訊號棒下一根 open；實機於訊號棒下一分鐘起以即時報價入場，不晚於 entry_deadline。
入場前分K觸及漲跌停，當日不做（同回測框架）。
"""
from dataclasses import dataclass
from datetime import date, timedelta
from decimal import Decimal
import math

DWN_HISTORY_SOURCE = 'historical.minute_sum'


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
    hour, minute = divmod(value[0] * 60 + value[1] + 1, 60)
    return hour, minute


@dataclass(frozen=True)
class DwnConfig:
    early_window_end: tuple = (9, 30)
    early_drop_percent: float = 5.0
    prev_volume_ratio_min: float = 1.33
    average_days: int = 5
    signal_start: tuple = (9, 30)
    signal_end: tuple = (9, 35)
    entry_deadline: tuple = (9, 36)

    def validate(self):
        for value in (self.early_window_end, self.signal_start, self.signal_end, self.entry_deadline):
            if not _valid_time(value):
                raise ValueError('DWN invalid time')
        if not (9, 0) < self.early_window_end <= self.signal_start <= self.signal_end:
            raise ValueError('DWN 時間須 09:00 < early_window_end <= signal_start <= signal_end')
        if not _add_minute(self.signal_end) <= self.entry_deadline < (12, 50):
            raise ValueError('DWN entry_deadline 須不早於 signal_end 下一分鐘且早於12:50')
        if (type(self.early_drop_percent) not in (int, float) or not math.isfinite(self.early_drop_percent)
                or not 0 < self.early_drop_percent < 10):
            raise ValueError('DWN early_drop_percent 必須介於0與10')
        if (type(self.prev_volume_ratio_min) not in (int, float) or not math.isfinite(self.prev_volume_ratio_min)
                or self.prev_volume_ratio_min <= 0):
            raise ValueError('DWN prev_volume_ratio_min 必須為正數')
        if type(self.average_days) is not int or self.average_days <= 0:
            raise ValueError('DWN average_days 必須為正整數')

    def volume_ratio(self, history, previous_close, reference_date, now):
        """回傳前一日量比；資料無效、日期不符或昨收不一致回傳 None（不猜日期、不沿用舊快照）。"""
        if not isinstance(history, dict) or not reference_date:
            return None
        try:
            days = history['volume_dates']
            volumes = [float(value) for value in history['daily_volumes_shares']]
            previous_volume = float(history['previous_volume_shares'])
            average = float(history['average_daily_volume_shares'])
            if not (history['source'] == DWN_HISTORY_SOURCE and history['volume_unit'] == 'shares'
                    and len(days) == len(volumes) == self.average_days and days == sorted(set(days))
                    and days[-1] == history['as_of_date'] == reference_date
                    and date.fromisoformat(reference_date) < now.date()
                    and positive(history['previous_close']) is not None
                    and Decimal(str(history['previous_close'])) == Decimal(str(previous_close))
                    and all(math.isfinite(value) and value >= 0 for value in volumes)
                    and math.isfinite(previous_volume) and previous_volume == volumes[-1]
                    and positive(average) is not None):
                return None
            return previous_volume / average
        except (KeyError, TypeError, ValueError, OverflowError):
            return None

    def build_eligibility(self, rows, histories, reference_date, now):
        """開盤前固定名單：量比 >= 門檻才保留 DWN；回傳 symbol -> (eligible, ratio)。"""
        result = {}
        for symbol, row in rows.items():
            history = histories.get(symbol) if isinstance(histories, dict) else None
            try:
                ratio = self.volume_ratio(history, row[5], reference_date, now)
            except (IndexError, TypeError):
                ratio = None
            result[symbol] = (ratio is not None and ratio >= self.prev_volume_ratio_min, ratio)
        return result

    def find_candidate(self, bars, previous_close, now, limit_up, limit_down):
        """回傳 (候選欄位, 淘汰原因)。淘汰原因為 None 表示尚未決定；每次重播已完成分K，結果可重現。

        分K時間重複、非整分鐘或順序異常拋出 ValueError，由候選流程記錄後於下一輪重查。
        """
        base = now.replace(second=0, microsecond=0)
        session = base.replace(hour=9, minute=0)
        completed = [bar for bar in bars if session <= bar['dt'] < base]
        times = [bar['dt'] for bar in completed]
        if times != sorted(set(times)) or any(t.second or t.microsecond for t in times):
            raise ValueError('DWN 分K時間重複、非整分鐘或順序異常，等待下一輪')
        limit_up, limit_down = Decimal(str(limit_up)), Decimal(str(limit_down))
        for bar in completed:
            if Decimal(str(bar['high'])) >= limit_up or Decimal(str(bar['low'])) <= limit_down:
                return None, 'limit_touched'  # 入場前觸及漲跌停，當日不做（同回測框架）。
        if (base.hour, base.minute) < self.signal_start:
            return None, None  # 開盤重挫區間尚未完整，等待。
        early = [bar for bar in completed if (bar['dt'].hour, bar['dt'].minute) < self.early_window_end]
        if not early:
            return None, 'early_bars_missing'
        early_low = min(Decimal(str(bar['low'])) for bar in early)
        drop_line = Decimal(str(previous_close)) * (1 - Decimal(str(self.early_drop_percent)) / 100)
        if early_low > drop_line:
            return None, 'early_drop_insufficient'
        early_drop = float((early_low / Decimal(str(previous_close)) - 1) * 100)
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
            if not (Decimal(str(previous['close'])) > Decimal(str(prev_average))
                    and Decimal(str(bar['close'])) < Decimal(str(average))):
                continue
            entry_time = bar['dt'] + timedelta(minutes=1)
            if (entry_time.hour, entry_time.minute) > self.entry_deadline:
                return None, 'entry_after_deadline'
            return {
                'dwn_signal_time': bar['dt'].isoformat(), 'dwn_previous_bar_time': previous['dt'].isoformat(),
                'dwn_signal_close': bar['close'], 'dwn_signal_average': average,
                'dwn_previous_close_bar': previous['close'], 'dwn_previous_average': prev_average,
                'dwn_early_low': float(early_low), 'dwn_early_drop_percent': early_drop,
                'dwn_entry_time': entry_time.isoformat(),
            }, None
        if (base.hour, base.minute) > self.signal_end:
            return None, 'no_signal_in_window'  # 訊號區間各棒皆已完成仍無訊號。
        return None, None
