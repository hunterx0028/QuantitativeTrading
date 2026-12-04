# -*- coding: utf-8 -*-
r"""從臺灣期貨交易所抓取台指期（TX）夜盤收盤，更新 stock_data.py 的 tx_night_session_close。

日期規則（與回測規則相同）：
- stock_data.py 中 market_previous_close_indices['TWSE:MARKET']['time'] 為大盤最新日期 D，
  本程式更新的夜盤就是「D 當天 15:00 開始、隔日 05:00 結束」的那一盤，寫入 date = D。
- 期交所把夜盤歸在「下一個交易日」：D 的夜盤在期交所資料中標為 D 之後的第一個交易日、交易時段「盤後」。
  例：11/30 夜盤在期交所標為 2026/12/01 盤後；11/27（週五）夜盤標為 2026/11/30 盤後。
- 取近月合約（到期月份最小的月合約，不含週合約）的收盤價與漲跌%。

資料來源：https://www.taifex.com.tw/cht/3/futDataDown（期貨每日交易行情下載，CSV，MS950 編碼）。

用法（在 (.venv) PS C:\Users\leegu\PycharmProjects\QuantitativeTrading> 直接貼上）：
    python Z_ORB_ONE\update_tx_night_session.py
    python Z_ORB_ONE\update_tx_night_session.py --dry-run
    python Z_ORB_ONE\update_tx_night_session.py --date 2026-11-30
  第一行：依 stock_data.py 的大盤日期抓取並寫回
  --dry-run：只抓取並顯示，不寫回 stock_data.py 或 JSON，也不複製檔案
  --date：指定夜盤開始日（YYYY-MM-DD），不使用 stock_data.py 的大盤日期
  JSON 保留歷史夜盤資料：新日期追加一筆，同日期更新原有資料，不清空歷史。
  即使 stock_data.py 內容相同，仍會同步 JSON，補入缺少的日期。
  更新完成後，將 COPY_SOURCE_PATHS 的檔案複製至 COPY_DESTINATION_DIRS（覆寫同名檔案）。
  夜盤在隔日 05:00 結束；期交所公布後才抓得到，抓不到時不會改動 stock_data.py。
"""
import argparse
import ast
import csv
import io
import os
import re
import shutil
import sys
import tempfile
from datetime import date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from pathlib import Path

import requests

BASE_DIR = Path(__file__).resolve().parent
STOCK_DATA_PATH = BASE_DIR / 'stock_data.py'
STRATEGY_CONFIG_PATH = BASE_DIR / 'strategy_config.py'
COPY_SOURCE_PATHS = (STOCK_DATA_PATH, STRATEGY_CONFIG_PATH)
COPY_DESTINATION_DIRS = (
    Path(r'C:\Users\leegu\OneDrive\CodeExchange\external'),
    Path(r'C:\Users\leegu\quant_trading\external'),
)
MARKET_KEY = 'TWSE:MARKET'
VARIABLE = 'tx_night_session_close'
TAIFEX_URL = 'https://www.taifex.com.tw/cht/3/futDataDown'
SEARCH_DAYS = 14  # 往後找下一個交易日的天數（涵蓋長假）
TIMEOUT_SECONDS = 20


def log(message):
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {message}", flush=True)


def find_assignment(source, name):
    for node in ast.parse(source).body:
        if isinstance(node, ast.Assign) and any(isinstance(t, ast.Name) and t.id == name for t in node.targets):
            return node
    return None


def market_date_from_stock_data(source):
    node = find_assignment(source, 'market_previous_close_indices')
    if node is None:
        raise ValueError('stock_data.py 沒有 market_previous_close_indices')
    indices = ast.literal_eval(node.value)
    text = str((indices.get(MARKET_KEY) or {}).get('time', ''))[:10]
    if not text:
        raise ValueError(f"stock_data.py 的 {MARKET_KEY} 沒有 time")
    return date.fromisoformat(text)


def fetch_taifex_tx(start, end):
    """下載 TX 期貨每日行情 CSV，回傳 dict 列表。"""
    response = requests.post(TAIFEX_URL, data={
        'down_type': '1', 'commodity_id': 'TX', 'commodity_id2': '',
        'queryStartDate': start.strftime('%Y/%m/%d'), 'queryEndDate': end.strftime('%Y/%m/%d'),
    }, headers={'User-Agent': 'Mozilla/5.0'}, timeout=TIMEOUT_SECONDS)
    response.raise_for_status()
    text = response.content.decode('cp950', errors='replace')
    reader = csv.reader(io.StringIO(text))
    header = next(reader, None)
    if not header or '交易日期' not in header[0]:
        raise ValueError('期交所回應不是預期的 CSV：' + text[:200].replace('\n', ' '))
    header = [h.strip() for h in header]
    rows = []
    for values in reader:
        if not values or not values[0].strip():
            continue
        rows.append({key: (values[i].strip() if i < len(values) else '') for i, key in enumerate(header)})
    return rows


def pick_night_session(rows, session_start):
    """找出 session_start 夜盤。

    session_start 必須是交易日（期交所有該日「一般」時段資料）；夜盤標在其後第一個有資料的交易日的「盤後」時段，
    取近月月合約。回傳 (標示日期, 合約月份, 收盤, 漲跌%)；資料尚未公布回傳 None。
    """
    dates = set()
    has_regular = False
    night = {}
    for row in rows:
        if row.get('契約') != 'TX':
            continue
        try:
            trade_date = datetime.strptime(row['交易日期'], '%Y/%m/%d').date()
        except (KeyError, ValueError):
            continue
        dates.add(trade_date)
        if trade_date == session_start and row.get('交易時段') == '一般':
            has_regular = True
        month = row.get('到期月份(週別)', '')
        if row.get('交易時段') != '盤後' or not re.fullmatch(r'\d{6}', month):
            continue  # 週合約等不採用
        try:
            close = Decimal(row['收盤價'])
            change_pct = Decimal(row['漲跌%'].rstrip('%'))
        except (KeyError, ValueError, InvalidOperation):
            continue
        night.setdefault(trade_date, []).append((month, close, change_pct))
    if not has_regular:
        raise ValueError(f'查無 {session_start} 一般時段資料（非交易日，或當日行情尚未公布），無法確認對應夜盤')
    later = sorted(d for d in dates if d > session_start)
    if not later or later[0] not in night:
        return None
    label_date = later[0]
    month, close, change_pct = min(night[label_date])
    return label_date, month, close, change_pct


def format_assignment(session_start, close, change_pct):
    close_text = str(int(close)) if close == close.to_integral_value() else str(close)
    return (f'{VARIABLE} = {{"date": "{session_start.strftime("%Y%m%d")}", '
            f'"close": {close_text}, "change_pct": {change_pct.quantize(Decimal("0.01")):.2f}}}')


def write_stock_data(raw, source, new_line):
    """只替換 tx_night_session_close 這一段，保留其他內容與換行格式（CRLF／LF）。"""
    newline = '\r\n' if '\r\n' in raw else '\n'
    lines = source.split('\n')
    node = find_assignment(source, VARIABLE)
    if node is None:
        updated = source.rstrip('\n') + '\n\n' + new_line + '\n'
    else:
        lines[node.lineno - 1:node.end_lineno] = [new_line]
        updated = '\n'.join(lines)
    ast.parse(updated)  # 寫入前確認語法正確
    check = find_assignment(updated, VARIABLE)
    if check is None or ast.get_source_segment(updated, check) != new_line:
        raise ValueError('替換後內容檢查失敗，未寫入')
    data = updated.replace('\n', newline).encode('utf-8')
    fd, temp = tempfile.mkstemp(dir=STOCK_DATA_PATH.parent, suffix='.tmp')
    try:
        with os.fdopen(fd, 'wb') as stream:
            stream.write(data)
        os.replace(temp, STOCK_DATA_PATH)
    finally:
        if os.path.exists(temp):
            os.remove(temp)


def copy_updated_files():
    """夜盤與 JSON 更新成功後，將來源檔案複製至所有目的資料夾。"""
    for source_path in COPY_SOURCE_PATHS:
        if not source_path.is_file():
            raise FileNotFoundError(f'找不到要複製的來源檔案：{source_path}')
    for destination_dir in COPY_DESTINATION_DIRS:
        destination_dir.mkdir(parents=True, exist_ok=True)
        for source_path in COPY_SOURCE_PATHS:
            destination_path = destination_dir / source_path.name
            shutil.copy2(source_path, destination_path)
            log(f'已複製 {source_path} → {destination_path}')


def main():
    parser = argparse.ArgumentParser(description='抓取台指期夜盤並更新 stock_data.py')
    parser.add_argument('--dry-run', action='store_true', help='只抓取並顯示，不寫回 stock_data.py')
    parser.add_argument('--date', help='指定夜盤開始日 YYYY-MM-DD；預設用 stock_data.py 的大盤日期')
    args = parser.parse_args()
    try:
        sys.stdout.reconfigure(encoding='utf-8', errors='replace')
    except (AttributeError, ValueError):
        pass

    raw = STOCK_DATA_PATH.read_bytes().decode('utf-8')
    source = raw.replace('\r\n', '\n')
    session_start = date.fromisoformat(args.date) if args.date else market_date_from_stock_data(source)
    log(f'夜盤開始日 = {session_start}（' + ('指定' if args.date else f'stock_data.py {MARKET_KEY} time') + '）')
    old = find_assignment(source, VARIABLE)
    log('目前：' + (ast.get_source_segment(source, old) if old else f'（stock_data.py 沒有 {VARIABLE}）'))

    rows = fetch_taifex_tx(session_start, session_start + timedelta(days=SEARCH_DAYS))
    try:
        picked = pick_night_session(rows, session_start)
    except ValueError as exc:
        log(f'[錯誤] {exc}；stock_data.py 未改動')
        sys.exit(1)
    if picked is None:
        log(f'[錯誤] 期交所尚無 {session_start} 夜盤資料（夜盤於隔日 05:00 結束，公布後再執行）；stock_data.py 未改動')
        sys.exit(1)
    label_date, month, close, change_pct = picked
    log(f'期交所 {label_date:%Y/%m/%d} 盤後 TX {month}：收盤 {close}，漲跌% {change_pct}%')
    new_line = format_assignment(session_start, close, change_pct)
    log('更新為：' + new_line)
    if args.dry_run:
        log('--dry-run：未寫回 stock_data.py 或 JSON')
        return
    if old is not None and ast.get_source_segment(source, old) == new_line:
        log('內容相同，不需寫回')
    else:
        write_stock_data(raw, source, new_line)
        log(f'已寫回 {STOCK_DATA_PATH}')
    from analysis_strategy.tx_night_session_cache import update_tx_night_session_close
    record = {
        'date': session_start.strftime('%Y%m%d'),
        'close': int(close) if close == close.to_integral_value() else float(close),
        'change_pct': float(change_pct.quantize(Decimal('0.01'))),
    }
    update_tx_night_session_close(record, cache_dir=BASE_DIR / 'analysis_strategy' / 'analysis_json_cache')
    log(f'已依日期 {record["date"]} 新增或更新 TX_night_session_close.json（保留其他歷史資料）')
    copy_updated_files()


if __name__ == '__main__':
    main()
