"""WAV: v46 假突破後跌破前低放空；完成分K確認後以即時報價入場。

對應回測 analysis_strategy_broken_each_stock_special_short_v46.py：
1. 轉折點（逐棒確認，不用未來資料）：門檻 = 昨收 × pivot_percent%。
   暫時高點之後某根 close <= 高點 − 門檻才確認該高點；暫時低點之後某根 close >= 低點 + 門檻才確認該低點。
2. 型態：高點 H0 → 低點 L1 → 高點 H1（H1 >= H0，假突破，且已回落確認）→ 之後某根 close < L1。
3. 訊號棒：signal_start（含）～signal_end（不含）；H0 至訊號棒 <= max_pattern_bars 根；
   close >= average × (1 + min_close_vs_average_percent / 100)，average 無效不進場。
   第一次跌破 L1 不符合上述條件時放棄該組型態，繼續找之後的型態（同回測）。
4. 入場：回測為訊號棒下一根 open；實機於訊號棒下一分鐘起以即時報價入場，不晚於 entry_deadline。
入場前分K觸及漲跌停，當日不做（同回測框架）。
"""
from dataclasses import dataclass
from datetime import timedelta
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


def confirmed_pivots(bars, threshold):
    """與回測 v46 confirmed_pivots 相同：回傳 [(種類 'H'/'L', 轉折棒 index, 價格, 確認棒 index)]。"""
    pivots = []
    direction = 0
    high, high_index = bars[0]['high'], 0
    low, low_index = bars[0]['low'], 0
    for index in range(1, len(bars)):
        bar = bars[index]
        if direction >= 0 and bar['high'] > high:
            high, high_index = bar['high'], index
        if direction <= 0 and bar['low'] < low:
            low, low_index = bar['low'], index
        if direction >= 0 and bar['close'] <= high - threshold and not (direction == 0 and low_index > high_index):
            pivots.append(('H', high_index, high, index))
            direction = -1
            low, low_index = bar['low'], index
            for i in range(high_index + 1, index + 1):
                if bars[i]['low'] < low:
                    low, low_index = bars[i]['low'], i
            continue
        if direction <= 0 and bar['close'] >= low + threshold:
            pivots.append(('L', low_index, low, index))
            direction = 1
            high, high_index = bar['high'], index
            for i in range(low_index + 1, index + 1):
                if bars[i]['high'] > high:
                    high, high_index = bars[i]['high'], i
    return pivots


@dataclass(frozen=True)
class WavConfig:
    pivot_percent: float = 2.25
    max_pattern_bars: int = 37
    min_close_vs_average_percent: float = -0.4
    signal_start: tuple = (9, 30)
    signal_end: tuple = (12, 0)
    entry_deadline: tuple = (12, 0)

    def validate(self):
        for value in (self.signal_start, self.signal_end, self.entry_deadline):
            if not _valid_time(value):
                raise ValueError('WAV invalid time')
        if not (9, 0) <= self.signal_start < self.signal_end <= self.entry_deadline < (12, 50):
            raise ValueError('WAV 時間須 09:00 <= signal_start < signal_end <= entry_deadline < 12:50')
        if (type(self.pivot_percent) not in (int, float) or not math.isfinite(self.pivot_percent)
                or not 0 < self.pivot_percent < 10):
            raise ValueError('WAV pivot_percent 必須介於0與10')
        if type(self.max_pattern_bars) is not int or self.max_pattern_bars < 3:
            raise ValueError('WAV max_pattern_bars 必須為 >= 3 的整數')
        if (type(self.min_close_vs_average_percent) not in (int, float)
                or not math.isfinite(self.min_close_vs_average_percent)):
            raise ValueError('WAV min_close_vs_average_percent 必須為有限數值')

    def find_candidate(self, bars, previous_close, now, limit_up, limit_down):
        """回傳 (候選欄位, 淘汰原因)。淘汰原因為 None 表示尚未決定；每次重播已完成分K，結果可重現。

        分K時間重複、非整分鐘或順序異常拋出 ValueError，由候選流程記錄後於下一輪重查。
        """
        base = now.replace(second=0, microsecond=0)
        session = base.replace(hour=9, minute=0)
        completed = [bar for bar in bars if session <= bar['dt'] < base]
        times = [bar['dt'] for bar in completed]
        if times != sorted(set(times)) or any(t.second or t.microsecond for t in times):
            raise ValueError('WAV 分K時間重複、非整分鐘或順序異常，等待下一輪')
        for bar in completed:
            if bar['high'] >= float(limit_up) or bar['low'] <= float(limit_down):
                return None, 'limit_touched'  # 入場前觸及漲跌停，當日不做（同回測框架）。
        if len(completed) >= 3:
            pivots = confirmed_pivots(completed, float(previous_close) * self.pivot_percent / 100)
            last = len(completed) - 1
            for k in range(2, len(pivots)):
                (kind0, h0_index, h0, _), (kind1, _, l1, _), (kind2, _, h1, confirm_index) = pivots[k - 2:k + 1]
                if (kind0, kind1, kind2) != ('H', 'L', 'H'):
                    continue
                # 下一個轉折尚未確認時，搜尋到最新完成的分K（回測為全日資料，最後一根在 12:00 之後不影響）。
                end = pivots[k + 1][3] if k + 1 < len(pivots) else last
                for index in range(confirm_index + 1, end + 1):
                    bar = completed[index]
                    hm = (bar['dt'].hour, bar['dt'].minute)
                    if hm < self.signal_start:
                        continue
                    if hm >= self.signal_end:
                        break
                    if bar['close'] >= l1:
                        continue
                    average = positive(bar.get('average'))
                    pattern_bars = index - h0_index
                    close_vs_average = (bar['close'] / average - 1) * 100 if average is not None else None
                    if (h1 >= h0 and pattern_bars <= self.max_pattern_bars and close_vs_average is not None
                            and close_vs_average >= self.min_close_vs_average_percent):
                        entry_time = bar['dt'] + timedelta(minutes=1)
                        if (entry_time.hour, entry_time.minute) > self.entry_deadline:
                            return None, 'entry_after_deadline'
                        return {
                            'wav_signal_time': bar['dt'].isoformat(), 'wav_signal_close': bar['close'],
                            'wav_signal_average': average, 'wav_close_vs_average_percent': close_vs_average,
                            'wav_h0': h0, 'wav_h0_time': completed[h0_index]['dt'].isoformat(),
                            'wav_l1': l1, 'wav_h1': h1, 'wav_pattern_bars': pattern_bars,
                            'wav_pivot_threshold': float(previous_close) * self.pivot_percent / 100,
                            'wav_entry_time': entry_time.isoformat(),
                        }, None
                    break  # 第一次跌破前低不符合條件，放棄此組型態（同回測）。
        if (base.hour, base.minute) >= self.signal_end:
            return None, 'no_signal_in_window'  # 訊號區間各棒皆已完成仍無訊號。
        return None, None
