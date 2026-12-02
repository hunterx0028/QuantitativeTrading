# 策略模組與 Docker 打包

本機與 Docker 現在使用同一份交易主流程。拆分只調整程式組織，策略判斷及共用委託流程維持既有規則。

## 檔案責任

| 檔案 | 責任 |
| --- | --- |
| `execute_strategy_broken_high_falling_singleton_v17.py` | 共用入口 `main()`、市場分流、股票歸屬、行情限流、下單、撤單、成交回報、對帳與共用持倉風控 |
| `strategies/fall.py` | FALL 訊號、候選註冊、當日狀態、篩選排程、報價輪詢與監控流程 |
| `strategies/avg.py` | AVG 股票池副本、設定驗證、分 K 解析、斜率、四階段訊號、候選與持倉報價排程 |
| `strategies/broken.py` | BROKEN 固定窗口、價差上限、low/close 連續確認及當分鐘 open 檢查 |
| `strategies/top.py` | TOP（v41）前一日資料建立與驗證、昨日窄幅名單、均價反壓訊號 |
| `strategies/dwn.py` | DWN（v44）前一日量比名單、開盤重挫判斷、09:30～09:35 跌破均價訊號 |
| `strategies/mid.py` | MID（v45）早盤大振幅上漲判斷、11:00～12:15 站回均價訊號 |
| `strategies/wav.py` | WAV（v46）逐棒確認轉折點、假突破後跌破前低訊號 |
| `strategies/candidate_flow.py` | 三策略共用背景分 K、獨立候選與淘汰、送單仲裁、即時報價及整輪耗時紀錄 |
| `runtime_environment.py` | 本機檔案／S3 準備、延後載入股票池、互動／非互動登入及登出清理 |
| `marketdata_transport.py` | 日內行情 HTTP 連線及讀取逾時；需與主程式放在同一層 |
| `docker_space/generate_docker_strategy.py` | 檢查語法、同步共用程式與策略檔案、產生小型 Docker 入口 |

各策略透過明確的設定、當日狀態及共用服務介面取得依賴，不反向匯入主程式。共用交易狀態及鎖仍由主程式協調。

實機執行 FALL、AVG、BROKEN，`STRATEGY_PRIORITY` 預設為 `["FALL", "AVG", "BROKEN"]`。`FALL_*`、`AVG_*`、`BROKEN_*` 參數仍在主程式。

同一股票的候選可並存，候選不取得交易歸屬、不寫入共用交易狀態檔。固定窗口失敗只停用對應策略；BROKEN 窗口通過後快取結果，不逐輪重算。三策略分K確認完成後保留進場資格至各自截止時間，每15秒以即時報價判斷入場，不因跨分鐘失效。AVG 首次確認棒的次分鐘若早於 AVG_ENTRY_START_TIME，當日只停用 AVG；剛好等於開始時間可通過。BROKEN 不再檢查次根 open；連續 low、close 確認後，只需等即時價嚴格低於跌破門檻。每檔每輪只抓一份分K及一份即時報價供所有候選使用；已確認候選不等待新分K，只有其他仍待確認的策略需要續查。跨分鐘回傳僅使用請求當時已完成的分K。BROKEN 沿用確認截止11:00、最晚入場11:01的設定。

完整進場條件同輪成立時依 `FALL > AVG > BROKEN` 選擇，較高順位候選尚未就緒不阻擋其他策略。送單前暫時註冊唯一狀態，供成交回報及對帳查找；若未送單（例如交易 API Busy），釋放暫時狀態並保留其他候選。已嘗試送單後固定當日歸屬，包含拒單、委託中、結果未知及已成交，不切換策略或重送。風控與平倉均依實際送單策略執行。`STRATEGY_CANDIDATE` 記錄候選，`STRATEGY_LOCKED` 僅在嘗試送單後記錄。

FALL 僅依 `FALL_ENTRY_CONFIRM_BARS` 連續確認根數判斷。只計訊號窗口結束後、low 嚴格低於昨收的完整分K；單根跌幅再大也不能提前確認。

FALL 已取消固定百分比停損及其入場空間篩選。確認成交後，持倉每分鐘繼續查詢分K，從首次成交確認時間所在分鐘的下一根起，僅檢查查詢開始時已完成的棒。若 high > 該根有效 average，記錄均價上方第一個合法 tick 為參考價並走既有市價平倉流程；實際成交以券商回報為準。缺少 average 不補算，行情查詢失敗會在後續輪次重試；獲利保護、追蹤停利、統一平倉及委託防重仍有效。`FALL_AVERAGE_STOP_TRIGGERED` 記錄觸發資料，`FALL_AVERAGE_STOP_ERROR` 記錄查詢或處理失敗。

TOP 對應回測 v41：昨日振幅（昨高−昨低）／前日收盤 <= `TOP_PREV_RANGE_MAX_PERCENT` 的股票，於 `TOP_SIGNAL_START_TIME` 起，完成分K收盤自當日最高價回落 >= `TOP_PULLBACK_FROM_HIGH_PERCENT`，且前一棒 close < average、本棒 high >= average 但 close < average（均價反壓）時建立候選，訊號棒下一分鐘起以即時報價入場。前一日資料由 aggregate v3 以已取得的日K產生，經 v3_re 寫入 `stock_data.top_history_by_symbol`／`top_history_reference_date`（位於 `vol_history_reference_date` 之後）；缺漏或昨收不一致只停用該檔 TOP。

TOP 大盤過濾（回測 v41 `MARKET_RISE_FROM_0915_MAX`）：`TOP_MARKET_RISE_FROM_0915_MAX` 不為 `None` 時，訊號棒當分鐘（含以前最後一根）IX0001 close 相對 `TOP_MARKET_REFERENCE_TIME`（含以前最後一根）close 漲幅 >= 門檻，該棒不進場並繼續找同檔下一個訊號；當日沒有基準棒或訊號棒以前沒有大盤分K時該棒也不進場。大盤分K於 `TOP_SIGNAL_START_TIME`～`TOP_ENTRY_DEADLINE` 每分鐘在 `AVG_CANDLE_POLL_SECOND` 取一次（`fetch_top_market_candles`，symbol 取自 `TOP_MARKET_KEY` 快照），失敗每 `TOP_MARKET_RETRY_SECONDS` 重試；大盤分K尚未涵蓋訊號棒分鐘時不建立候選，保存該次股票分K，大盤更新後立即重評。`TOP_MARKET_FILTERED` 記錄被過濾的訊號，`TOP_MARKET_CANDLE_ERROR` 記錄大盤分K失敗。

DWN 對應回測 v44：開盤前以 `stock_data.vol_history_by_symbol`（與 VOL 同一份五日分K量能）計算前一日量 ÷ 前 `DWN_VOLUME_AVERAGE_DAYS` 日（含前一日）平均量，>= `DWN_PREV_VOLUME_RATIO_MIN` 才保留 DWN（`DWN_VOLUME_FILTER` 記錄名單）；量能缺漏、日期或昨收不符只停用該檔 DWN，量能參考日與最近交易日不符時（VOL 或 DWN 任一啟用）程序終止。盤中 09:00～`DWN_EARLY_WINDOW_END`（不含）已完成分K最低價相對昨收跌幅 >= `DWN_EARLY_DROP_PERCENT`，且 `DWN_SIGNAL_START_TIME`～`DWN_SIGNAL_END_TIME`（含）間相鄰兩根 average 皆有效、前一棒 close > average、本棒 close < average 時建立候選，訊號棒下一分鐘起以即時報價入場，最晚 `DWN_ENTRY_DEADLINE`（回測為下一根 open）。入場前分K觸及漲跌停、開盤跌幅不足、訊號區間結束仍無訊號時當日停用 DWN，`DWN_REJECTED` 記錄原因（limit_touched／early_drop_insufficient／early_bars_missing／no_signal_in_window／entry_after_deadline）。停損、追蹤停利、平倉時間與張數使用 `DWN_*` 參數。

MID 對應回測 v45：09:00～`MID_MORNING_WINDOW_END`（不含）已完成分K振幅（最高−最低）／昨收 >= `MID_MORNING_RANGE_PERCENT`，且區間最後一根 close 相對昨收 >= `MID_MORNING_CLOSE_RISE_PERCENT`；`MID_SIGNAL_START_TIME`～`MID_SIGNAL_END_TIME`（含）間相鄰兩根 average 皆有效、前一棒 close < average、本棒 close > average（回落後站回均價）時建立候選，訊號棒下一分鐘起以即時報價放空，最晚 `MID_ENTRY_DEADLINE`。不需前一日資料。入場前分K觸及漲跌停、早盤條件不符、訊號區間結束仍無訊號時當日停用 MID，`MID_REJECTED` 記錄原因（limit_touched／morning_bars_missing／morning_condition_unmet／no_signal_in_window／entry_after_deadline）。**MID 平倉時間 `MID_FORCE_CLOSE_TIME` 為 13:00（其他策略 12:50）**，驗證不得晚於 13:15，以預留 13:25 收盤集合競價前的處理時間。

WAV 對應回測 v46：以昨收 × `WAV_PIVOT_PERCENT`% 為門檻逐棒確認轉折點（暫時高點之後 close 回落達門檻才確認高點，低點反之），型態為高點 H0 → 低點 L1 → 高點 H1（H1 ≥ H0，假突破，且已回落確認）→ 之後某根 close < L1；訊號棒需在 `WAV_SIGNAL_START_TIME`（含）～`WAV_SIGNAL_END_TIME`（不含）、H0 至訊號棒 ≤ `WAV_MAX_PATTERN_BARS` 根、close ≥ average ×(1+`WAV_MIN_CLOSE_VS_AVERAGE_PERCENT`/100)。第一次跌破 L1 不符合條件時放棄該組型態、繼續找之後的型態（同回測）。訊號棒下一分鐘起以即時報價放空，最晚 `WAV_ENTRY_DEADLINE`。不需前一日資料。`WAV_REJECTED` 記錄原因（limit_touched／no_signal_in_window／entry_after_deadline）。

`TOP_MAX_TRADES_PER_DAY`、`IND_MAX_TRADES_PER_DAY`、`DWN_MAX_TRADES_PER_DAY`、`MID_MAX_TRADES_PER_DAY`、`WAV_MAX_TRADES_PER_DAY` 為每日嘗試送單筆數上限（含拒單、委託中及結果未知），達到後該策略停止新候選與分K掃描，既有委託及持倉照常管理；`None` 表示不限。`STRATEGY_DAILY_CAP_REACHED` 記錄被上限擋下的候選，`STRATEGY_LOCKED` 另記錄當日累計嘗試數。

`stock_data.py` 不會在主程式或策略模組匯入時被讀取。只有呼叫 `main()` 後，完成環境準備才載入股票池。仍維持每日只啟動一次、不支援盤中恢復的原有前提。

## 本機執行

在 `Z_ORB_ONE` 目錄沿用原本的執行方式：

```powershell
python execute_strategy_broken_high_falling_singleton_v17.py
```

預設模式為 `local`，SDK 保留原本互動登入方式。`config.ini` 從主程式所在目錄讀取；本機憑證位置仍依 SDK 的設定處理。

## Docker 打包與部署

先在 `Z_ORB_ONE` 執行：

```powershell
python docker_space/generate_docker_strategy.py
```

產生器會將以下整套程式同步到 `docker_space/`：

```text
execute_strategy_broken_high_falling_docker_v17.py     # 小型入口
execute_strategy_broken_high_falling_singleton_v17.py  # 同一份交易主流程
runtime_environment.py
marketdata_transport.py
strategies/
    __init__.py
    fall.py
    avg.py
    broken.py
    candidate_flow.py
```

**必須將這整套程式放進實際 Docker build 目錄，不能只複製 Docker 入口或 strategies。** 若實際 Dockerfile 在其他目錄，請把上述檔案一起複製過去。`external/`、`wheels/`、`requirements.txt` 沿用原本配置。

既有 Dockerfile 的 `COPY . .` 及下列 CMD 可以維持：

```dockerfile
CMD ["python", "execute_strategy_broken_high_falling_docker_v17.py"]
```

Docker 入口只會呼叫共用的 `main(runtime_mode="docker")`。Docker 模式沿用 `QUANT_S3_BUCKET`、`QUANT_S3_PREFIX`、`QUANT_DOWNLOAD_FROM_S3`、`ESUN_PASSWORD`、`CERT_PASSWORD` 設定。

確認 `.dockerignore` 未排除共用主程式、環境模組或策略目錄後，在 Dockerfile 所在目錄沿用原本的 build、ECR 登入、tag、push 指令。

每次修改主程式或策略，都先重新執行產生器。不要直接修改 `docker_space/` 內的程式副本。

## 離線驗證

在專案根目錄使用專案 Python 執行：

```powershell
python -B -m unittest discover -s Z_ORB_ONE/tests -p "test_*.py"
```

測試使用假 SDK、行情與委託服務，不登入券商、不下單、不存取真實 S3。完整入口測試驗證本機與 Docker 共用啟動及清理流程；這不等同於券商 SDK 或 Linux 容器的實際整合驗證。
