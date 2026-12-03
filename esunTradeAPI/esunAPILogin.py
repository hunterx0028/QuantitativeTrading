# 換電腦時可在專案根目錄的 Terminal 執行，不必先切換目錄
# python esunTradeAPI\esunAPILogin.py

from configparser import ConfigParser
from pathlib import Path
import os
from esun_marketdata import EsunMarketdata
from esun_trade.sdk import SDK

BASE_DIR = Path(__file__).resolve().parent
os.chdir(BASE_DIR)  # SDK 其他相對路徑也以本程式目錄為基準。
config = ConfigParser()
config_path = BASE_DIR / 'config.ini'
if not config.read(config_path, encoding='utf-8-sig'):
    raise SystemExit(f'找不到設定檔：{config_path}')
cert_path = config.get('Cert', 'Path', fallback='').strip()
if not cert_path:
    raise SystemExit('config.ini 缺少 [Cert] Path 憑證路徑')
cert_path = Path(cert_path)
if not cert_path.is_absolute():
    cert_path = BASE_DIR / cert_path
cert_path = cert_path.resolve()
if not cert_path.is_file():
    raise SystemExit(f'找不到憑證檔：{cert_path}')
config.set('Cert', 'Path', str(cert_path))

realtime_sdk = EsunMarketdata(config)
try:
    realtime_sdk.logout()
except Exception as e:
    print(f"略過 realtime_sdk logout：{e}")
print("esun_marketdata 準備登入...")
realtime_sdk.login()
print("esun_marketdata 登入成功，可以使用")

sdk = SDK(config)
try:
    sdk.logout()
except Exception as e:
    print(f"略過 sdk logout：{e}")
print("esun_trade 準備登入...")
sdk.login()
print("esun_trade 登入成功，可以使用")
