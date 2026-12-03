# -*- coding: utf-8 -*-
r"""當沖作空逃生程式：主程式中斷時，找出今日現股當沖賣出尚未回補的股票，全數市價買進平倉。

只在本機執行（不做 Docker 版）。流程：
1. 登入玉山交易 SDK，查詢今日委託明細（get_order_results）。
2. 帳戶限只做當沖放空：依 buy_sell 計算每檔賣出（S）成交股數 − 買進（B）成交股數，不依 trade 篩選，只看整股（ap_code=1）。
3. 列出淨空單與仍在途的委託；確認後先刪除這些股票所有仍可刪的在途委託（避免空單繼續成交或重複回補）。
4. 重新查詢、重算淨空單，逐檔送出市價買進（現股），市價遭拒則改送漲停價買進（同主程式備援）。
5. 輪詢委託結果，回報每檔回補成交股數與均價；未完全回補者列為「須人工處理」。

注意：
- 執行前請先停止 execute_strategy_broken_high_falling_singleton_v17.py（本機或 AWS），
  否則主程式可能同時送出回補，造成多買變成多單。
- 本程式不看主程式的 stock_state 檔，以券商成交為準；當日手動交易也會一併計入。
- 13:30 後無法再以整股回補，程式只會列出未平倉股票。

用法（在 (.venv) PS C:\Users\leegu\PycharmProjects\QuantitativeTrading> 直接貼上）：
    python Z_ORB_ONE\emergency_cover_shorts.py
    python Z_ORB_ONE\emergency_cover_shorts.py --yes
    python Z_ORB_ONE\emergency_cover_shorts.py --dry-run
  第一行：列出後詢問確認（輸入 Y 才刪單、下單）
  --yes：不詢問，直接刪單並平倉
  --dry-run：只列出，不刪單、不下單
  程式會自行切換到 Z_ORB_ONE 讀取 config.ini 與憑證，從哪個資料夾執行都可以。
"""
import argparse
import os
import sys
import time
import uuid
from configparser import ConfigParser
from datetime import datetime
from decimal import Decimal

import pytz
from esun_trade.sdk import SDK
from esun_trade.order import OrderObject
from esun_trade.constant import APCode, Trade, PriceFlag, Action

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
TZ = pytz.timezone("Asia/Taipei")

QUERY_INTERVAL_SECONDS = 10.0  # 與主程式 ORDER_RESULTS_UPDATE_SECONDS 相同，避免查詢過頻
RATE_LIMIT_COOLDOWN_SECONDS = 60.0  # AGR0005 後依券商指示暫停查詢
CANCEL_WAIT_SECONDS = 60.0  # 刪單後最多等待在途委託結束的秒數
FILL_WAIT_SECONDS = 90.0  # 送出回補後最多等待成交回報的秒數
LAST_COVER_TIME = (13, 30)  # 此時間（含）以後不送整股回補
MAX_LOTS_PER_ORDER = 499  # OrderObject 整股上限


def now_tpe():
    return datetime.now(TZ)


def log(message):
    print(f"[{now_tpe().strftime('%H:%M:%S')}] {message}", flush=True)


def shares(row, field):
    """委託明細的張數欄位換算股數；有 mat_qty_share 時以股數為準（同主程式）。"""
    if field == 'mat_qty' and row.get('mat_qty_share') is not None:
        value = Decimal(str(row['mat_qty_share']))
    else:
        value = Decimal(str(row.get(field, 0) or 0)) * 1000
    if not value.is_finite() or value < 0 or value != value.to_integral_value():
        raise ValueError(f'股數欄位異常 {field}={row.get(field)!r}')
    return int(value)


def query_order_results(sdk):
    """查詢今日委託明細；遇 AGR0005 依指示冷卻後重試。"""
    while True:
        try:
            results = sdk.get_order_results()
        except Exception as exc:
            if 'AGR0005' in str(exc):
                log(f'委託查詢頻率過高（AGR0005），{RATE_LIMIT_COOLDOWN_SECONDS:.0f} 秒後重試')
                time.sleep(RATE_LIMIT_COOLDOWN_SECONDS)
                continue
            raise
        if not isinstance(results, list) or any(not isinstance(row, dict) for row in results):
            raise ValueError(f'委託明細格式異常：{results!r}')
        return results


def is_day_short_sell(row):
    """專用放空帳戶：整股賣出即作空，不依查詢回傳的 trade 分類。"""
    return (str(row.get('buy_sell', '')) == Action.Sell.value
            and str(row.get('ap_code', '')) == APCode.Common.value)


def is_cash_buy(row):
    """專用放空帳戶：整股買進即回補，不依查詢回傳的 trade 分類。"""
    return (str(row.get('buy_sell', '')) == Action.Buy.value
            and str(row.get('ap_code', '')) == APCode.Common.value)


def working_shares(row):
    """仍在途（未成交也未刪除）的股數；被拒單或不可刪者視為 0。"""
    remaining = shares(row, 'org_qty') - shares(row, 'mat_qty') - shares(row, 'cel_qty')
    err = str(row.get('err_code', '') or '').strip()
    if remaining <= 0 or err.strip('0') or str(row.get('celable', '')) == '2':
        return 0
    return remaining


def summarize(results, *, include_completed=False):
    """回傳 {股票代號: dict(name, sold, bought, net_short, working=[row...])}，只含有當沖賣或在途委託的股票。"""
    book = {}
    for row in results:
        if not (is_day_short_sell(row) or is_cash_buy(row)):
            continue
        code = str(row.get('stock_no', '')).strip()
        item = book.setdefault(code, dict(name=str(row.get('stock_name', '') or '').strip() or STOCK_NAMES.get(code, ''),
                                          sold=0, bought=0, working=[], has_short=False))
        filled = shares(row, 'mat_qty')
        if is_day_short_sell(row):
            item['sold'] += filled
            item['has_short'] = True
        else:
            item['bought'] += filled
        if working_shares(row) > 0:
            item['working'].append(row)
    result = {}
    for code, item in book.items():
        if not item['has_short']:
            continue  # 今日沒有當沖賣的股票不處理（例如單純買進的現股）
        item['net_short'] = item['sold'] - item['bought']
        if (item['net_short'] > 0 or item['working']
                or (include_completed and item['sold'] > 0 and item['net_short'] == 0)):
            result[code] = item
    return result


def load_stock_names():
    """盡量從 stock_data.py 取股票名稱（委託明細若沒有 stock_name 時使用）；失敗則略過。"""
    names = {}
    try:
        import importlib.util
        spec = importlib.util.spec_from_file_location('stock_data', os.path.join(BASE_DIR, 'stock_data.py'))
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        for row in list(getattr(module, 'total_stocks', [])) + list(getattr(module, 'selected_stocks', [])):
            name, _, symbol = str(row[0]).partition(':')  # 例：'世界:5347.TWO'
            if symbol:
                names.setdefault(symbol.split('.')[0], name)
    except Exception:
        pass
    return names


STOCK_NAMES = {}


def describe_row(row):
    side = '當沖賣' if is_day_short_sell(row) else '現股買'
    return (f"書號={row.get('ord_no', '')} {side} 委託={shares(row, 'org_qty') // 1000}張 "
            f"成交={shares(row, 'mat_qty') // 1000}張 刪除={shares(row, 'cel_qty') // 1000}張 "
            f"在途={working_shares(row) // 1000}張")


def print_query_details(results):
    """列出查詢回傳及分類依據，避免被彙總篩選的委託無從核對。"""
    print('\n===== 今日券商委託明細（含未納入回補計算者） =====', flush=True)
    if not results:
        print('（無）', flush=True)
    for row in sorted(results, key=lambda r: (str(r.get('ord_date', '')), str(r.get('ord_time', '')))):
        code = str(row.get('stock_no', '')).strip()
        name = str(row.get('stock_name', '') or '').strip() or STOCK_NAMES.get(code, '')
        average_price = row.get('avg_price') if shares(row, 'mat_qty') > 0 else None
        average_text = str(average_price) if average_price not in (None, '', 0, '0') else '—'
        time_fields = {key: value for key, value in row.items()
                       if str(key).lower() != 'work_date' and (
                           any(token in str(key).lower() for token in ('time', 'date'))
                           or str(key).lower().endswith(('_dt', '_tm')))}
        print(
            f"股票={code} 名稱={name or '未知'} 書號={row.get('ord_no', '')} "
            f"成交均價={average_text} "
            f"buy_sell={row.get('buy_sell')!r} trade={row.get('trade')!r} "
            f"ap_code={row.get('ap_code')!r} org_qty={row.get('org_qty')!r} "
            f"時間欄位={time_fields if time_fields else '券商未回傳可辨識的時間欄位'}", flush=True)


def print_book(book, title):
    print(f'\n===== {title} =====', flush=True)
    if not book:
        print('（無）', flush=True)
        return
    for code, item in sorted(book.items()):
        print(f"{code} {item['name']}：當沖賣成交 {item['sold'] // 1000} 張，買進成交 {item['bought'] // 1000} 張，"
              f"淨空單 {max(item['net_short'], 0) // 1000} 張", flush=True)
        if item['net_short'] < 0:
            print(f"  [注意] 買進多於當沖賣 {-item['net_short'] // 1000} 張（可能有多單），本程式不處理", flush=True)
        if item['net_short'] % 1000:
            print(f"  [注意] 淨空單含零股 {item['net_short'] % 1000} 股，本程式只回補整張", flush=True)
        for row in item['working']:
            print(f"  在途委託 {describe_row(row)}", flush=True)
    print(flush=True)


def cancel_working(sdk, book):
    """刪除所有仍在途的委託；回傳是否有送出刪單。"""
    sent = False
    for code, item in sorted(book.items()):
        for row in item['working']:
            try:
                response = sdk.cancel_order(row)
                code_text = str((response or {}).get('ret_code', '') if isinstance(response, dict) else '')
                log(f"刪單 {code} 書號={row.get('ord_no', '')} 回應={code_text or response!r}")
                sent = True
            except Exception as exc:
                log(f"[錯誤] 刪單失敗 {code} 書號={row.get('ord_no', '')}：{exc!r}")
    return sent


def wait_until_no_working(sdk, codes):
    deadline = time.monotonic() + CANCEL_WAIT_SECONDS
    while True:
        time.sleep(QUERY_INTERVAL_SECONDS)
        book = summarize(query_order_results(sdk))
        pending = {code: item for code, item in book.items() if code in codes and item['working']}
        if not pending:
            return book
        if time.monotonic() >= deadline:
            log('[注意] 仍有在途委託未確認刪除：' + '、'.join(sorted(pending)) + '；以目前成交量計算回補')
            return book
        log('等待刪單確認：' + '、'.join(sorted(pending)))


def place_cover(sdk, code, lots, price_flag):
    request_id = 'ESC' + uuid.uuid4().hex[:20]
    order = OrderObject(buy_sell=Action.Buy, price_flag=price_flag,
                        price='' if price_flag == PriceFlag.Market else None,
                        stock_no=code, quantity=lots, user_def=request_id,
                        ap_code=APCode.Common, trade=Trade.Cash)
    response = sdk.place_order(order)
    if not isinstance(response, dict):
        return None, request_id, f'回應格式異常 {response!r}'
    ret_code = str(response.get('ret_code', '') or '').strip()
    order_no = str(response.get('ord_no', '') or '').strip()
    if ret_code == '000000' and order_no:
        return order_no, request_id, ''
    return None, request_id, f"ret_code={ret_code} ret_msg={response.get('ret_msg', '')} ord_no={order_no}"


def send_covers(sdk, book):
    """逐檔送出市價買進；市價明確遭拒改送漲停價。回傳 {code: [request_id...]}。"""
    sent = {}
    for code, item in sorted(book.items()):
        lots = item['net_short'] // 1000
        while lots > 0:
            batch = min(lots, MAX_LOTS_PER_ORDER)
            for flag, label in ((PriceFlag.Market, '市價'), (PriceFlag.LimitUp, '漲停價')):
                try:
                    order_no, request_id, error = place_cover(sdk, code, batch, flag)
                except Exception as exc:
                    # 結果未知：不重送，避免重複回補；之後以委託明細確認。
                    log(f"[錯誤] {code} {label}買進 {batch} 張送單結果未知：{exc!r}；不重送，請稍後核對")
                    sent.setdefault(code, [])
                    order_no, error = 'unknown', ''
                    break
                if order_no:
                    log(f"送出回補 {code} {item['name']} {label}買進 {batch} 張，書號={order_no}")
                    sent.setdefault(code, []).append(request_id)
                    break
                log(f"[錯誤] {code} {label}買進 {batch} 張遭拒：{error}")
            else:
                log(f"[錯誤] {code} 市價及漲停價買進都遭拒，請立即人工回補")
                break
            lots -= batch
    return sent


def wait_fills(sdk, codes):
    deadline = time.monotonic() + FILL_WAIT_SECONDS
    while True:
        time.sleep(QUERY_INTERVAL_SECONDS)
        results = query_order_results(sdk)
        book = summarize(results)
        remaining = {code for code in codes if book.get(code, {}).get('net_short', 0) >= 1000}
        if not remaining or time.monotonic() >= deadline:
            return results, book
        log('等待回補成交：' + '、'.join(sorted(remaining)))


def report(results, before, sent_codes):
    print('\n===== 平倉結果 =====', flush=True)
    for code in sorted(before):
        item = before[code]
        buys = [row for row in results if str(row.get('stock_no', '')).strip() == code and is_cash_buy(row)
                and str(row.get('user_def', '')).startswith('ESC')]
        filled = sum(shares(row, 'mat_qty') for row in buys)
        value = sum(float(row.get('avg_price', 0) or 0) * shares(row, 'mat_qty') for row in buys)
        avg = value / filled if filled else 0.0
        now_book = summarize(results).get(code)
        left = max(now_book['net_short'], 0) if now_book else 0
        status = '已全數回補' if left < 1000 else f'尚餘 {left // 1000} 張未回補，請人工處理'
        print(f"{code} {item['name']}：原淨空單 {item['net_short'] // 1000} 張，本程式回補成交 {filled // 1000} 張"
              f"{f'，均價 {avg:.2f}' if filled else ''}，{status}", flush=True)
        if now_book:
            for row in now_book['working']:
                print(f"  仍在途 {describe_row(row)}", flush=True)
    print(flush=True)


def main():
    parser = argparse.ArgumentParser(description='當沖作空逃生：全數市價買進平倉')
    parser.add_argument('--yes', action='store_true', help='不詢問確認，直接刪單並平倉')
    parser.add_argument('--dry-run', action='store_true', help='只列出持倉與在途委託，不刪單、不下單')
    args = parser.parse_args()
    try:
        sys.stdout.reconfigure(encoding='utf-8', errors='replace')
    except (AttributeError, ValueError):
        pass
    os.chdir(BASE_DIR)  # config.ini 內的憑證路徑相對於 Z_ORB_ONE

    print('===== 當沖作空逃生程式 =====', flush=True)
    print('請先確認 execute_strategy_broken_high_falling_singleton_v17.py 已停止（本機與 AWS），'
          '否則可能重複回補。', flush=True)
    config = ConfigParser()
    if not config.read(os.path.join(BASE_DIR, 'config.ini'), encoding='utf-8'):
        raise SystemExit('找不到 config.ini')
    STOCK_NAMES.update(load_stock_names())
    sdk = SDK(config)
    sdk.login()  # 本機模式：密碼由 keyring 提供，缺少時會詢問
    log('交易 SDK 登入成功')

    results = query_order_results(sdk)
    log(f'今日委託查詢成功：共 {len(results)} 筆委託明細')
    print_query_details(results)
    all_book = summarize(results, include_completed=True)
    completed = {code: item for code, item in all_book.items()
                 if item['sold'] > 0 and item['net_short'] == 0 and not item['working']}
    print_book(completed, '今日已完成當沖交易（賣出與買進成交股數相等，且無在途委託）')
    book = {code: item for code, item in all_book.items()
            if item['net_short'] > 0 or item['working']}
    print_book(book, '今日當沖作空未平倉（依券商成交計算）')
    targets = {code: item for code, item in book.items() if item['net_short'] >= 1000 or item['working']}
    if not targets:
        log('沒有需要回補的當沖空單，作業結束')
        return
    if args.dry_run:
        log('--dry-run：不刪單、不下單，作業結束')
        return
    hm = (now_tpe().hour, now_tpe().minute)
    if hm >= LAST_COVER_TIME:
        log('[錯誤] 已過 13:30，無法以整股回補；請依上表人工處理')
        return
    if not args.yes:
        answer = input('確認刪除上列在途委託，並將淨空單全數市價買進平倉？輸入 Y 執行：').strip().upper()
        if answer != 'Y':
            log('未確認，作業結束（未刪單、未下單）')
            return

    if cancel_working(sdk, targets):
        book = wait_until_no_working(sdk, set(targets))
    else:
        book = summarize(query_order_results(sdk))
    to_cover = {code: item for code, item in book.items() if item['net_short'] >= 1000}
    print_book(to_cover, '刪單後需回補')
    if not to_cover:
        log('刪單後沒有淨空單需要回補')
        report(query_order_results(sdk), book, set())
        return
    send_covers(sdk, to_cover)
    results, _ = wait_fills(sdk, set(to_cover))
    report(results, to_cover, set(to_cover))
    log('作業結束')


if __name__ == '__main__':
    main()
