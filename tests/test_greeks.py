import json
import random

import pytest

import broker.smartapi_utils.greeks_engine as ge


def fake_master(n=150000, seed=1):
    rnd = random.Random(seed)
    rows = []
    for i in range(n):
        seg = "NFO" if i % 4 == 0 else rnd.choice(["NSE", "BSE", "MCX"])
        rows.append({"token": str(10000 + i), "symbol": f"SYM{i % 60000}{rnd.choice(['CE','PE'])}", "exch_seg": seg})
    rows.append({"token": "777", "symbol": "NIFTY26DEC24000CE", "exch_seg": "NFO"})
    rows.append({"token": "888", "symbol": "NIFTY26DEC24000CE", "exch_seg": "NFO"})   # duplicate: first must win
    rows.append({"token": "999", "symbol": "NIFTY26DEC24000CE", "exch_seg": "NSE"})
    return rows


class Resp:
    def __init__(self, rows):
        self.content = json.dumps(rows).encode()
        self._rows = rows

    def json(self):
        return self._rows

    def raise_for_status(self):
        pass


@pytest.fixture
def engine(tmp_path, monkeypatch):
    monkeypatch.setattr(ge.GreeksEngine, "CACHE_DIR", str(tmp_path))
    calls = []
    rows = fake_master()
    monkeypatch.setattr(ge.requests, "get", lambda *a, **k: (calls.append(k), Resp(rows))[1])

    class B:
        def ltpData(self, **kw):
            return {"data": {"ltp": 12.5}}
    e = ge.GreeksEngine(B())
    e._calls = calls
    return e


def test_token_lookup_matches_original_semantics(engine):
    assert engine.get_token_from_symbol("NIFTY26DEC24000CE") == "777"      # first NFO match, not the NSE one
    assert engine.get_token_from_symbol("DOES_NOT_EXIST") is None
    for sym in ("SYM4CE", "SYM8PE", "SYM12CE"):                              # agrees with the pandas definition
        df = engine.master_df
        m = df[(df["symbol"] == sym) & (df["exch_seg"] == "NFO")]
        expected = None if m.empty else str(m.iloc[0]["token"])
        assert engine.get_token_from_symbol(sym) == expected


def test_master_is_cached_on_disk_and_download_has_a_timeout(engine, monkeypatch):
    assert len(engine._calls) == 1 and engine._calls[0].get("timeout")
    ge.GreeksEngine(engine.broker)                                           # second start (e.g. after a crash)
    assert len(engine._calls) == 1, "restart re-downloaded the 30MB master file"


def test_get_ltp_prefers_websocket_and_never_returns_a_fake_zero(engine):
    engine.ltp_source = lambda tok: 12345
    assert engine.get_ltp("X", "1") == 123.45
    engine.ltp_source = lambda tok: None
    assert engine.get_ltp("X", "1") == 12.5

    class Empty:
        def ltpData(self, **kw):
            return {"data": None}
    engine.broker = Empty()
    assert engine.get_ltp("X", "1") is None                                  # original returned 0 here
