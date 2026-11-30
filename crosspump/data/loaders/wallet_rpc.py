"""Wallet evidence WITHOUT an explorer API key: ERC-20 / BEP-20 Transfer logs from public JSON-RPC nodes.

Fetch (scripts/xp_fetch_wallets.py, run as a cq job with internet):
    1. symbols -> contracts with CoinGecko /coins/list?include_platform=true (one public call, no key);
       ambiguous tickers are recorded (n_candidates) and the candidate whose contract shows Transfer activity is kept.
    2. per symbol, merged time intervals over its pumps of [anchor - pre_window - control_span - 1 d,
       anchor + post_window + control_span + 1 d], so pump windows AND control windows of that coin are covered alike.
    3. timestamps -> blocks by binary search on eth_getBlockByNumber; eth_getLogs(Transfer topic, contract) in chunks that
       halve on node errors; decimals() via eth_call.
    Output: <root>/crosspump/onchain/by_symbol/<SYMBOL>.csv  (time_ns, block, from, to, amount)  and
            <root>/crosspump/onchain/coverage.csv  (symbol, chain, contract, lo_ns, hi_ns, n_transfers, status).

Join (episode_transfers): for EVERY episode (pumps and controls) whose window lies inside its symbol's covered span,
all transfers inside the window become wallet events (wallet_id = stable id of the RECEIVER: accumulation = tokens arriving
at a wallet); episodes outside coverage get no wallet modality (missing, never zeros). This symmetric rule is what keeps
"has wallet data" from leaking the label.
"""
from __future__ import annotations
import json
import os
import time
import urllib.request
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple
import numpy as np
import pandas as pd

TRANSFER_TOPIC = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
RPCS = {"ethereum": ["https://ethereum-rpc.publicnode.com", "https://eth.llamarpc.com", "https://cloudflare-eth.com", "https://eth.drpc.org"],
        "binance-smart-chain": ["https://bsc-rpc.publicnode.com", "https://bsc.drpc.org", "https://bsc-dataseed.binance.org"]}
COINGECKO_LIST = "https://api.coingecko.com/api/v3/coins/list?include_platform=true"
DAY_NS = 86400 * 10 ** 9


def _post(url: str, payload: Dict[str, Any], timeout: int = 60) -> Any:
    req = urllib.request.Request(url, data=json.dumps(payload).encode(), headers={"Content-Type": "application/json", "User-Agent": "crosspump-research/0.1"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode())


class RPC:
    """Round-robin over public endpoints with retries; raises after every endpoint failed `tries` times."""

    def __init__(self, chain: str, sleep: float = 0.15, tries: int = 3):
        self.urls = list(RPCS[chain]); self.i = 0; self.sleep = sleep; self.tries = tries; self.calls = 0; self.errors = 0

    def call(self, method: str, params: list) -> Any:
        last = None
        for _ in range(self.tries * len(self.urls)):
            url = self.urls[self.i % len(self.urls)]
            try:
                time.sleep(self.sleep); self.calls += 1
                d = _post(url, {"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
                if "error" in d:
                    last = d["error"]; self.errors += 1
                    msg = str(last).lower()
                    if any(s in msg for s in ("range", "too many", "limit", "exceed", "10000", "size")):
                        raise ValueError(f"range:{last}")
                    self.i += 1; continue
                return d.get("result")
            except ValueError:
                raise
            except Exception as e:  # noqa: BLE001  network error: next endpoint
                last = e; self.errors += 1; self.i += 1; time.sleep(1.0)
        raise RuntimeError(f"{method} failed on all endpoints: {last}")


def block_ts(rpc: RPC, n: int, cache: Dict[int, int]) -> int:
    if n not in cache:
        b = rpc.call("eth_getBlockByNumber", [hex(n), False])
        cache[n] = int(b["timestamp"], 16)
    return cache[n]


def block_at(rpc: RPC, ts_s: int, cache: Dict[int, int], latest: Optional[int] = None) -> int:
    """Largest block with timestamp <= ts_s (binary search)."""
    hi = latest if latest is not None else int(rpc.call("eth_blockNumber", []), 16)
    lo = 1
    if block_ts(rpc, hi, cache) <= ts_s:
        return hi
    while hi - lo > 1:
        mid = (lo + hi) // 2
        if block_ts(rpc, mid, cache) <= ts_s:
            lo = mid
        else:
            hi = mid
    return lo


def decimals(rpc: RPC, contract: str) -> int:
    try:
        r = rpc.call("eth_call", [{"to": contract, "data": "0x313ce567"}, "latest"])
        return int(r, 16) if r and r != "0x" else 18
    except Exception:  # noqa: BLE001
        return 18


def transfer_logs(rpc: RPC, contract: str, b0: int, b1: int, chunk: int = 5000, min_chunk: int = 50) -> List[Dict[str, Any]]:
    out: List[Dict[str, Any]] = []
    start = b0
    while start <= b1:
        end = min(b1, start + chunk - 1)
        try:
            logs = rpc.call("eth_getLogs", [{"address": contract, "topics": [TRANSFER_TOPIC], "fromBlock": hex(start), "toBlock": hex(end)}]) or []
        except ValueError:
            if chunk <= min_chunk:
                raise
            chunk = max(min_chunk, chunk // 2); continue
        out.extend(logs); start = end + 1
        if len(logs) < 2000 and chunk < 20000:
            chunk = int(chunk * 1.5)
    return out


def resolve_contracts(symbols: Iterable[str], cache_json: Optional[str] = None) -> Dict[str, List[Tuple[str, str, str]]]:
    """symbol -> list of (chain, contract, coingecko_id) candidates on ethereum / binance-smart-chain."""
    if cache_json and os.path.exists(cache_json):
        lst = json.load(open(cache_json))
    else:
        req = urllib.request.Request(COINGECKO_LIST, headers={"User-Agent": "crosspump-research/0.1"})
        with urllib.request.urlopen(req, timeout=120) as r:
            lst = json.loads(r.read().decode())
        if cache_json:
            os.makedirs(os.path.dirname(cache_json), exist_ok=True); json.dump(lst, open(cache_json, "w"))
    want = {str(s).upper() for s in symbols}
    out: Dict[str, List[Tuple[str, str, str]]] = {s: [] for s in want}
    for c in lst:
        s = str(c.get("symbol", "")).upper()
        if s in want:
            for chain in RPCS:
                addr = (c.get("platforms") or {}).get(chain)
                if addr:
                    out[s].append((chain, addr.lower(), str(c.get("id"))))
    return out


def symbol_spans(pumps: Sequence[Dict[str, Any]], pre_ns: int, post_ns: int, control_span_days: float) -> Dict[str, List[Tuple[int, int]]]:
    """Per symbol, the merged intervals [anchor - pre - control_span - 1 d, anchor + post + control_span + 1 d] over its pumps.
    Overlapping intervals are merged; distant pumps of the same coin stay separate (no multi-year spans)."""
    pad = int((control_span_days + 1.0) * DAY_NS)
    raw: Dict[str, List[Tuple[int, int]]] = {}
    for p in pumps:
        a = int(p["anchor_ns"])
        raw.setdefault(str(p["symbol"]).upper(), []).append((a - pre_ns - pad, a + post_ns + pad))
    out: Dict[str, List[Tuple[int, int]]] = {}
    for s, iv in raw.items():
        iv.sort(); merged = [list(iv[0])]
        for lo, hi in iv[1:]:
            if lo <= merged[-1][1]:
                merged[-1][1] = max(merged[-1][1], hi)
            else:
                merged.append([lo, hi])
        out[s] = [(int(a), int(b)) for a, b in merged]
    return out


def episode_transfers(onchain_dir: str, episodes: Sequence[Dict[str, Any]], pre_ns: int, post_ns: int, bar_ns: int,
                      adv_by_key: Optional[Dict[str, float]] = None) -> Tuple[pd.DataFrame, Dict[str, Any]]:
    """Wallet events for every episode inside coverage. Returns (DataFrame[key, time_ns, wallet_id, size_adv, size_raw], info)."""
    from .binance_fetch import stable_id
    cov_path = os.path.join(onchain_dir, "coverage.csv")
    if not os.path.exists(cov_path):
        return pd.DataFrame(columns=["key", "time_ns", "wallet_id", "size_adv", "size_raw"]), {"status": "no coverage.csv"}
    cov = pd.read_csv(cov_path)
    cov = cov[cov["status"] == "ok"]
    span: Dict[str, List[Tuple[int, int]]] = {}
    for r in cov.itertuples(index=False):
        span.setdefault(str(r.symbol).upper(), []).append((int(r.lo_ns), int(r.hi_ns)))
    cache: Dict[str, pd.DataFrame] = {}
    rows = []; covered_keys = []; n_pump = n_ctrl = 0
    for e in episodes:
        s = str(e["symbol"]).upper()
        if s not in span:
            continue
        a0 = (int(e["anchor_ns"]) // bar_ns) * bar_ns
        lo, hi = a0 - pre_ns, a0 + post_ns + bar_ns
        if not any(a <= lo and hi <= b for a, b in span[s]):
            continue
        if s not in cache:
            f = os.path.join(onchain_dir, "by_symbol", f"{s}.csv")
            cache[s] = pd.read_csv(f) if os.path.exists(f) else pd.DataFrame(columns=["time_ns", "from", "to", "amount"])
        df = cache[s]
        w = df[(df["time_ns"] >= lo) & (df["time_ns"] < hi)]
        covered_keys.append(e["key"])
        if e.get("is_pump", True):
            n_pump += 1
        else:
            n_ctrl += 1
        adv = (adv_by_key or {}).get(e["key"], np.nan)
        for r in w.itertuples(index=False):
            amt = float(r.amount)
            rows.append({"key": e["key"], "time_ns": int(r.time_ns), "wallet_id": stable_id(str(r.to)), "size_adv": amt / adv if np.isfinite(adv) and adv > 0 else np.nan, "size_raw": amt})
    info = {"status": "ok", "n_transfers": len(rows), "covered_episodes": covered_keys, "n_pump_episodes": n_pump, "n_control_episodes": n_ctrl,
            "rule": "every episode (pump or control) whose window lies inside its symbol's fetched span gets all its transfers; others: missing modality",
            "wallet_id": "stable id of the receiving address (tokens arriving = accumulation)"}
    return pd.DataFrame(rows, columns=["key", "time_ns", "wallet_id", "size_adv", "size_raw"]), info
