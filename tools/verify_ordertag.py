"""
One-off check that Angel One's place-order endpoint ACCEPTS and ECHOES `ordertag`.
The recovery design uses the tag to find an order after a lost response; if the broker ignores it, recovery falls back to a
weaker heuristic (see docs/DESIGN.md section 7).

    python tools/verify_ordertag.py --symbol <TRADINGSYMBOL> --token <SYMBOLTOKEN>            # dry run: prints the plan
    python tools/verify_ordertag.py --symbol <TRADINGSYMBOL> --token <SYMBOLTOKEN> --live     # places + cancels a REAL order

--live places a 1-lot LIMIT BUY at Rs 0.05 (far below market, so it should rest unfilled), reads the order book, reports
whether the tag came back, then cancels it.  RMS may reject it - that is also informative.  Use a liquid option symbol.
"""
import argparse
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--symbol", required=True)
    ap.add_argument("--token", required=True)
    ap.add_argument("--qty", type=int, default=75)
    ap.add_argument("--live", action="store_true")
    a = ap.parse_args()
    tag = "TSVERIFY" + format(int(time.time()) % 10**6, "06d")
    params = {"variety": "NORMAL", "tradingsymbol": a.symbol, "symboltoken": a.token, "transactiontype": "BUY",
              "exchange": "NFO", "ordertype": "LIMIT", "producttype": "CARRYFORWARD", "duration": "DAY",
              "price": "0.05", "quantity": a.qty, "ordertag": tag}
    print("plan:", params)
    if not a.live:
        print("dry run - nothing sent. Re-run with --live to place and cancel a real order.")
        return
    from broker.smartapi_utils.smartapi_authenticator import SmartApiClient
    smart = SmartApiClient().login()
    oid = smart.placeOrder(params)
    print("order id:", oid)
    time.sleep(1.5)
    rows = (smart.orderBook() or {}).get("data") or []
    mine = next((r for r in rows if str(r.get("orderid")) == str(oid)), None)
    if mine is None:
        print("RESULT: order not visible in order book yet (retry later)")
    else:
        echoed = mine.get("ordertag")
        print(f"status={mine.get('status')!r} ordertag echoed={echoed!r}")
        print("RESULT:", "TAG SUPPORTED - tag-based recovery is exact" if echoed == tag
              else "TAG NOT ECHOED - recovery will use the weaker heuristic; keep `_baseline_ids` guard on")
    try:
        smart.cancelOrder(oid, "NORMAL")
        print("cancelled", oid)
    except Exception as e:
        print("cancel failed - cancel manually in the app!", e)


if __name__ == "__main__":
    main()
