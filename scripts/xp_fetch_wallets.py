#!/usr/bin/env python3
"""Fetch ERC-20 / BEP-20 Transfer logs for every pumped Binance coin from PUBLIC RPC nodes (no API key).
Covers one continuous span per coin = its pump windows +- the control span, so pump and control episodes are treated alike.

    python scripts/xp_fetch_wallets.py --raw <data root that holds crosspump/> --out $CQ_OUTPUT_DIR [--datasets ardia_pd sapienza_pd hu_pd]
Writes OUT/crosspump/onchain/{by_symbol/<SYM>.csv, coverage.csv, contracts.csv, coingecko_list.json}, progress.log (n/N lines).
"""
from __future__ import annotations
import argparse, csv, json, os, sys, time
from datetime import datetime
import pandas as pd

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from crosspump.data.loaders import wallet_rpc as W

PRE_NS = 864 * 5 * 60 * 10 ** 9          # loader defaults: 864 five-minute bars before the anchor
POST_NS = 97 * 5 * 60 * 10 ** 9


def to_ns(s: str) -> int:
    return int(pd.Timestamp(s, tz="UTC").value) if pd.Timestamp(s).tzinfo is None else int(pd.Timestamp(s).tz_convert("UTC").value)


def read_pumps(R: str, datasets):
    out = []
    if "ardia_pd" in datasets:
        for r in csv.DictReader(open(os.path.join(R, "ardia/data/list_pd_events.csv"))):
            out.append({"symbol": r["Currency"].strip().upper(), "anchor_ns": to_ns(r["Date"].strip().replace("Z", "")), "src": "ardia_pd"})
    if "sapienza_pd" in datasets:
        for r in csv.DictReader(open(os.path.join(R, "sapienza_pd/pump_telegram.csv"))):
            if r["exchange"].strip().lower() == "binance":
                out.append({"symbol": r["symbol"].strip().upper(), "anchor_ns": to_ns(f"{r['date'].strip()} {r['hour'].strip()}"), "src": "sapienza_pd"})
    hu = os.path.join(R, "hu_pd/Data/Telegram/Labeled/PD_logs_cleaned.txt")
    if "hu_pd" in datasets and os.path.exists(hu):
        for r in csv.DictReader(open(hu), delimiter="\t"):
            if r["exchange"].strip().lower() == "binance" and r["pair"].strip().upper() == "BTC":
                out.append({"symbol": r["coin"].strip().upper(), "anchor_ns": to_ns(r["timestamp"].strip().replace("+00:00", "")), "src": "hu_pd"})
    return out


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--raw", required=True); ap.add_argument("--out", required=True)
    ap.add_argument("--datasets", nargs="*", default=["ardia_pd", "sapienza_pd", "hu_pd"]); ap.add_argument("--control-span-days", type=float, default=30.0)
    ap.add_argument("--max-symbols", type=int, default=None)
    a = ap.parse_args()
    R = os.path.join(a.raw, "crosspump"); O = os.path.join(a.out, "crosspump", "onchain"); os.makedirs(os.path.join(O, "by_symbol"), exist_ok=True)
    prog = open(os.path.join(a.out, "progress.log"), "a")
    pumps = read_pumps(R, a.datasets)
    spans = W.symbol_spans(pumps, PRE_NS, POST_NS, a.control_span_days)
    syms = sorted(spans)[: a.max_symbols] if a.max_symbols else sorted(spans)
    cands = W.resolve_contracts(syms, os.path.join(O, "coingecko_list.json"))
    rpcs = {c: W.RPC(c) for c in W.RPCS}; blk_cache = {c: {} for c in W.RPCS}; latest = {}
    cov_rows, con_rows = [], []
    for k, s in enumerate(syms, 1):
        status = "no_contract"; n = 0; chosen = None; parts = []
        for chain, addr, cid in cands.get(s, []):
            rpc = rpcs[chain]; rows = []; ok = True
            try:
                if chain not in latest:
                    latest[chain] = int(rpc.call("eth_blockNumber", []), 16)
                for lo, hi in spans[s]:
                    b0 = W.block_at(rpc, lo // 10 ** 9, blk_cache[chain], latest[chain]); b1 = W.block_at(rpc, hi // 10 ** 9, blk_cache[chain], latest[chain])
                    for lg in W.transfer_logs(rpc, addr, b0, b1):
                        rows.append(lg)
            except Exception as e:  # noqa: BLE001
                status = f"rpc_error:{type(e).__name__}"; ok = False
            if not ok:
                continue
            if not rows:
                status = "no_transfers"; continue            # wrong candidate for an ambiguous ticker, or token not on this chain then
            dec = W.decimals(rpc, addr)
            for lg in rows:
                bn = int(lg["blockNumber"], 16); ts = W.block_ts(rpc, bn, blk_cache[chain])
                amt = int(lg["data"], 16) / 10 ** dec if lg.get("data", "0x") not in ("0x", "") else 0.0
                tp = lg.get("topics", [])
                parts.append({"time_ns": ts * 10 ** 9, "block": bn, "from": "0x" + tp[1][-40:] if len(tp) > 2 else "", "to": "0x" + tp[2][-40:] if len(tp) > 2 else "", "amount": amt})
            pd.DataFrame(parts).sort_values("time_ns").to_csv(os.path.join(O, "by_symbol", f"{s}.csv"), index=False)
            n = len(parts); status = "ok"; chosen = (chain, addr, cid); break
        con_rows.append({"symbol": s, "n_candidates": len(cands.get(s, [])), "chain": chosen[0] if chosen else "", "contract": chosen[1] if chosen else "",
                         "coingecko_id": chosen[2] if chosen else "", "candidates": json.dumps(cands.get(s, []))})
        for lo, hi in spans[s]:
            cov_rows.append({"symbol": s, "chain": chosen[0] if chosen else "", "contract": chosen[1] if chosen else "", "lo_ns": lo, "hi_ns": hi, "n_transfers": n, "status": status})
        prog.write(f"{k}/{len(syms)} {s} {status} n={n} intervals={len(spans[s])}\n"); prog.flush()
        pd.DataFrame(cov_rows).to_csv(os.path.join(O, "coverage.csv"), index=False); pd.DataFrame(con_rows).to_csv(os.path.join(O, "contracts.csv"), index=False)
    st = pd.DataFrame(con_rows).assign(ok=lambda d: d["chain"] != "")["ok"].value_counts().to_dict()
    json.dump({"symbols": len(syms), "status": st, "rpc_calls": {c: r.calls for c, r in rpcs.items()}, "rpc_errors": {c: r.errors for c, r in rpcs.items()}},
              open(os.path.join(a.out, "wallet_summary.json"), "w"), indent=1)
    prog.write("done\n"); prog.close()


if __name__ == "__main__":
    main()
