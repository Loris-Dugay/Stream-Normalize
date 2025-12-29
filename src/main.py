from alpaca.trading.client import TradingClient
from alpaca.trading.requests import GetAssetsRequest

trading_client = TradingClient(
    "PKGAA2JT2JETTBO2GPG6T4NG5Z", "5yhCYSeqSG8b7MEhWHAdjSq7dKQ2Rr768QxbfqPvgozX"
)

# Get our account information.
account = trading_client.get_account()

# Check if our account is restricted from trading.
if account.trading_blocked:
    print("Account is currently restricted from trading.")

# Check how much money we can use to open new positions.
print("${} is available as buying power.".format(account.cash))
