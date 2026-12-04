# backtest/liquidacao_kis.py — Setup Atirador (SANDBOX, camada 2) — KIS final:
# liquidacao a 5x, margem isolada x cruzada. Briefing de 03/12/2026.
#
# SO MEDE. Sem pre-registro e sem regua de aceite: a leitura e do claude.ai.
#
# REUSO (nada reimplementado): entradas, gatilhos e velas de
# `kis_grade.coleta` (sem conferencia); trades de `kis_grade.trades_celula` SO
# da celula final k3_p3-6_f50-25_t0, 4h; liquidacao de `carteira.liquidacao`
# (margem isolada, MMR da carteira; regra no cabecalho dela); banca e marcas
# de `carteira.roda`. Periodos H1/H2/NOVO de `kis_refino`; --end default =
# ultima vela de 4h FECHADA do store.
#
# REGIMES: isolada = `res_isolada_usd` (com liquidacao, perda limitada a
# margem + custos); cruzada = `res_cruzada_usd` (o resultado sem liquidacao:
# quem fecha e o stop). delta = isolada - cruzada.
#
# DISTANCIA DE LIQUIDACAO: `dist_liq(L, mmr)` = 1/L - MMR (dono unico desta
# conta aqui; a de `carteira.liquidacao` e a mesma regra). Stop alem da
# liquidacao <=> k x atr_pct > 100 x dist_liq (> estrito); com k = 3, L = 5,
# MMR 1%: atr_pct > 6,33.
#
# FORWARD: se o store tiver velas de 4h com ts >= 2026-11-27 00:00, janela
# FORWARD de entradas (ts da barra) de 27/11 00:00 a --end, regra do NOVO.
# Sem essas velas: avisa e pula, sem baixar nada.
#
# Uso (VM): python -m backtest.liquidacao_kis [--nocional 450] [--alav 5]
from __future__ import annotations

import argparse
import csv
import random
import sys
import time
from bisect import bisect_right
from datetime import datetime, timezone
from pathlib import Path
from statistics import median

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from backtest import carteira as cart                                # noqa: E402
from backtest import kis_grade as kg                                 # noqa: E402
from backtest import kis_refino as kr                                # noqa: E402
from backtest.aio_graduado import _Log                               # noqa: E402
from backtest.kis_saida import TETO_ISO, _iso, _ms, conecta_com_teto  # noqa: E402
from backtest.kis_trail import add_teto_rss, define_teto_rss          # noqa: E402

CEL = kg._cel(3.0, (3.0, 6.0), (0.50, 0.25), 0)       # k3_p3-6_f50-25_t0
FWD_ISO = "2026-11-27 00:00"
FAIXAS_EXTRA = (10.0, 16.0)                            # atr_pct, alem do limiar
N_PLACEBO, SEMENTE = 500, 20261203
CAMPOS = ["periodo", "sym", "direcao", "entrada_ts", "atr_pct",
          "stop_dist_pct", "liq_dist_pct", "liquidado", "liq_ts",
          "res_cruzada_usd", "res_isolada_usd", "delta_usd"]


def dist_liq(alav: float, mmr: float) -> float:
    """Movimento contra (fracao do preco de entrada) que liquida a margem
    isolada: 1/L - MMR."""
    return 1.0 / alav - mmr


def liq_ts(tc: dict, cam: tuple, alav: float, mmr: float):
    """ts da barra da liquidacao (mesmas barras de `carteira.liquidacao`) ou
    None. O chamador confere contra o flag da carteira."""
    ts, hi, lo, cl = cam
    sg = 1.0 if tc["direcao"] == "LONG" else -1.0
    e, lim = tc["preco_entrada"], dist_liq(alav, mmr)
    fim_ts, fim_px = sorted(tc["saidas"], key=lambda x: x[0])[-1][:2]
    for k in range(bisect_right(ts, tc["ts_entrada"]), bisect_right(ts, fim_ts)):
        ext = lo[k] if sg > 0 else hi[k]
        if ts[k] == fim_ts and fim_px != cl[k]:
            ext = fim_px
        if sg * (e - ext) / e >= lim:
            return ts[k]
    return None


def linha(t: dict, per: str, cam: tuple, alav: float, mmr: float,
          nocional: float) -> dict:
    tc = kr.para_carteira(t)
    liq, real, iso = cart.liquidacao(tc, cam, alav, mmr, nocional)
    lts = liq_ts(tc, cam, alav, mmr)
    if (lts is not None) != liq:
        raise AssertionError(f"{t['sym']} {_iso(t['ts'])}: liq_ts diverge da "
                             "carteira.liquidacao")
    atr_pct = t["atr"] / t["entry"] * 100.0
    fim = max(x[0] for x in tc["saidas"])
    return {"periodo": per, "sym": t["sym"], "direcao": tc["direcao"],
            "entrada_ts": _iso(t["ts"]), "atr_pct": atr_pct,
            "stop_dist_pct": CEL["k"] * atr_pct,
            "liq_dist_pct": 100.0 * dist_liq(alav, mmr),
            "liquidado": int(liq), "liq_ts": _iso(lts) if liq else "",
            "res_cruzada_usd": real, "res_isolada_usd": iso,
            "delta_usd": iso - real, "_ts": t["ts"],
            "_fecha_cruz": fim, "_fecha_iso": lts if liq else fim}


def alem(r: dict) -> bool:
    """Stop alem da liquidacao (> estrito)."""
    return r["stop_dist_pct"] > r["liq_dist_pct"]


def placebo(rows: list, n_desc: int, semente: int, per: str,
            n: int = N_PLACEBO) -> dict:
    """n sorteios descartando n_desc trades ao acaso; soma do res_cruzada dos
    descartados. Semente por periodo derivada de `semente`."""
    rnd = random.Random(f"{semente}/{per}")
    vals = [r["res_cruzada_usd"] for r in rows]
    somas, tams = [], set()
    for _ in range(n):
        ix = rnd.sample(range(len(vals)), n_desc)
        tams.add(len(ix))
        somas.append(sum(vals[j] for j in ix))
    return {"somas": somas, "tams": tams}


def percentil_de(x: float, somas: list) -> float:
    """% dos sorteios abaixo de x (empate conta meio)."""
    return 100.0 * (sum(s < x for s in somas) +
                    0.5 * sum(s == x for s in somas)) / len(somas)


def _iso_dia(ts: int) -> str:
    return datetime.fromtimestamp(ts / 1000, timezone.utc).strftime("%Y-%m-%d")


def pior_dia(rows: list, col: str, chave: str) -> tuple:
    d = {}
    for r in rows:
        k = _iso_dia(r[chave])
        d[k] = d.get(k, 0.0) + r[col]
    return min(d.items(), key=lambda x: x[1]) if d else ("-", 0.0)


def risco_conta(rc: dict, mmr: float) -> dict:
    """Folga contra a manutencao da conta (cruzada): por marca, banca -
    MMR x nocional aberto; e a conta do briefing no vale do maior
    rebaixamento em USD."""
    mk, m = rc["marcas"], rc["metricas"]
    if not mk:
        return {}
    folga = min(mk, key=lambda x: x[1] - mmr * (x[6] + x[7]))
    vale = next(x for x in mk if x[0] == m["dd4_usd_vale"]) \
        if m["dd4_usd_vale"] is not None else mk[0]
    return {"dd": m["dd4_usd"], "vale": m["dd4_usd_vale"],
            "x_max": m["x_total"][0],
            "folga_brief": cart.BANCA_INICIAL - m["dd4_usd"]
            - mmr * (vale[6] + vale[7]),
            "folga_min": folga[1] - mmr * (folga[6] + folga[7]),
            "folga_ts": folga[0], "folga_banca": folga[1],
            "folga_noc": folga[6] + folga[7]}


def resumo_periodo(log, per: str, rows: list, n_alt: dict, rc: dict,
                   alav: float, mmr: float, semente: int) -> None:
    n = len(rows)
    log(f"\n===== {per} (n {n}) =====")
    if not n:
        log("  sem trades")
        return
    lim = 100.0 * dist_liq(alav, mmr) / CEL["k"]
    a = [r["atr_pct"] for r in rows]
    log(f"  ATR% na entrada: p50 {cart.percentil(a, 50):.2f} | p90 "
        f"{cart.percentil(a, 90):.2f} | p99 {cart.percentil(a, 99):.2f} | max "
        f"{max(a):.2f}")
    for x in (lim,) + FAIXAS_EXTRA:
        c = sum(v > x for v in a)
        log(f"    atr_pct > {x:.2f}: {c} ({100.0 * c / n:.2f}%)")
    lq = [r for r in rows if r["liquidado"]]
    ganho = [r for r in lq if r["res_cruzada_usd"] > 0]
    limit = [r for r in lq if r["res_cruzada_usd"] < r["res_isolada_usd"]]
    resto = [r for r in lq if r not in ganho and r not in limit]
    sd = lambda xs, c="delta_usd": sum(r[c] for r in xs)    # noqa: E731
    log(f"  liquidados a {alav:g}x: {len(lq)} ({100.0 * len(lq) / n:.2f}%) | "
        f"delta total {sd(lq):+,.2f} USD | com stop dentro da liquidacao "
        f"(gap): {sum(not alem(r) for r in lq)}")
    log(f"    cruzada > 0 (ganho perdido): {len(ganho)} | res_cruzada "
        f"{sd(ganho, 'res_cruzada_usd'):+,.2f} | delta {sd(ganho):+,.2f} USD")
    log(f"    cruzada pior que a liquidacao (perda limitada): {len(limit)} | "
        f"delta {sd(limit):+,.2f} USD")
    log(f"    entre os dois (perdeu menos que a margem na cruzada): "
        f"{len(resto)} | delta {sd(resto):+,.2f} USD")
    log("    outras alavancagens (so contagem): " + " | ".join(
        f"{L:g}x {c} ({100.0 * c / n:.2f}%)" for L, c in n_alt.items()))
    log(f"  total USD: isolada {sd(rows, 'res_isolada_usd'):+,.2f} | cruzada "
        f"{sd(rows, 'res_cruzada_usd'):+,.2f} | soma delta {sd(rows):+,.2f}")
    for nome, col, ch in (("isolada", "res_isolada_usd", "_fecha_iso"),
                          ("cruzada", "res_cruzada_usd", "_fecha_cruz")):
        w = min(rows, key=lambda r: r[col])
        d, v = pior_dia(rows, col, ch)
        log(f"    {nome}: pior trade {w[col]:+,.2f} USD ({w['sym']} "
            f"{w['direcao']} {w['entrada_ts']}) | pior dia {d} {v:+,.2f} USD")
    rk = risco_conta(rc, mmr)
    if rk:
        log(f"  risco de conta (cruzada, sem liquidacao): rebaixamento max "
            f"{rk['dd']:,.2f} USD (vale {_iso(rk['vale'])}) | exposicao max "
            f"{rk['x_max']:.2f}x | folga banca - dd - MMR x nocional no vale "
            f"{rk['folga_brief']:,.2f} USD | folga minima por marca (banca - "
            f"MMR x nocional aberto) {rk['folga_min']:,.2f} USD em "
            f"{_iso(rk['folga_ts'])} (banca {rk['folga_banca']:,.2f}, "
            f"nocional {rk['folga_noc']:,.2f})")
    desc = [r for r in rows if alem(r)]
    real = sd(desc, "res_cruzada_usd")
    if desc:
        pl = placebo(rows, len(desc), semente, per)
        s = sorted(pl["somas"])
        log(f"  pular a entrada (stop alem da liquidacao): descarta "
            f"{len(desc)} | descartados somam {real:+,.2f} USD (cruzada) | "
            f"restante {sd(rows, 'res_cruzada_usd') - real:+,.2f} USD")
        log(f"    placebo {N_PLACEBO} sorteios de {len(desc)} (semente "
            f"{semente}/{per}): p5 {cart.percentil(s, 5):+,.2f} | p50 "
            f"{median(s):+,.2f} | p95 {cart.percentil(s, 95):+,.2f} | real no "
            f"percentil {percentil_de(real, s):.1f} (baixo = descartados "
            f"piores que o acaso)")
    else:
        log("  pular a entrada: nenhum trade com stop alem da liquidacao")
    sy = {}
    for r in desc:
        c = sy.setdefault(r["sym"], [0, 0.0])
        c[0], c[1] = c[0] + 1, max(c[1], r["atr_pct"])
    top = sorted(sy.items(), key=lambda x: (-x[1][0], -x[1][1]))[:10]
    log("  por simbolo (atr_pct > limiar): " + (" | ".join(
        f"{s} {c[0]} (max {c[1]:.1f})" for s, c in top) or "nenhum"))
    ms = {}
    for r in rows:
        c = ms.setdefault(r["entrada_ts"][:7], [0, 0])
        c[0] += alem(r)
        c[1] += r["liquidado"]
    log("  por mes (alem / liquidados): " + (" | ".join(
        f"{m} {c[0]}/{c[1]}" for m, c in sorted(ms.items()) if c[0] or c[1])
        or "nenhum"))


def ultima_fechada(store: str) -> int:
    conn = conecta_com_teto(store, 2 ** 62)
    try:
        mx = conn.execute("SELECT MAX(ts) FROM candles WHERE timeframe = "
                          "'4h'").fetchone()[0]
    finally:
        conn.close()
    if mx is None:
        raise SystemExit("[liquidacao_kis] store sem velas de 4h")
    agora = int(time.time() * 1000)
    return mx + kr.BAR_4H_MS if mx + kr.BAR_4H_MS <= agora else mx


def trades_forward(conn, A: dict, symbols: list, esc: dict, fwd: tuple,
                   cont: dict) -> list:
    out = []
    for sym in symbols:
        d = A["dados"].get(sym)
        if d is None:
            continue
        cndl = kr.le_velas(conn, sym, esc, fwd[1] + 1)
        evs = [kg._ev_compacto(e) for e in
               kr.eventos(cndl, "novo", cont, fwd, esc=esc)]
        del cndl
        x = d["novo"]
        out.extend(kg.trades_celula(CEL, d["v"], evs, x["gL"], x["gS"], sym))
    return out


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="KIS final: liquidacao, margem "
                                 "isolada x cruzada (sandbox)")
    ap.add_argument("--store", default=str(ROOT / "backtest" / "candles_v9.db"))
    ap.add_argument("--end", default=None, help="exclusivo, UTC; default = "
                    "ultima vela de 4h fechada do store")
    ap.add_argument("--nocional", type=float, default=450.0)
    ap.add_argument("--alav", type=float, default=5.0)
    ap.add_argument("--mmr", type=float, default=cart.MMR)
    ap.add_argument("--semente", type=int, default=SEMENTE)
    ap.add_argument("--symbols", nargs="+", default=None)
    ap.add_argument("--logs", default=str(ROOT / "logs"))
    add_teto_rss(ap)
    args = ap.parse_args(argv)
    define_teto_rss(args.teto_rss)
    from v10.registro import SYMBOLS_KIS_3489
    symbols = args.symbols or list(SYMBOLS_KIS_3489)
    end_ms = _ms(args.end) if args.end else ultima_fechada(args.store)
    stamp = f"{datetime.now(timezone.utc):%Y%m%d_%H%M%S}"
    logs = Path(args.logs)
    logs.mkdir(parents=True, exist_ok=True)
    p_csv = logs / f"liquidacao_kis_{stamp}.csv"
    log = _Log(p_csv.with_suffix(".log"))
    t0, esc = time.monotonic(), kr.escala("4h")
    alts = [L for L in kg.ALAVS if L != args.alav]
    log(f"[liquidacao_kis] celula {CEL['nome']} 4h | universo {len(symbols)} "
        f"| --end {_iso(end_ms)} | nocional {args.nocional:g} USD | "
        f"{args.alav:g}x | MMR {args.mmr:g} | custo {cart.CUSTO_BPS:g} "
        f"bps/perna | stop alem da liquidacao <=> atr_pct > "
        f"{100 * dist_liq(args.alav, args.mmr) / CEL['k']:.4f}")
    conn = conecta_com_teto(args.store, end_ms)
    try:
        A = kg.coleta(conn, symbols, "4h", _ms(TETO_ISO), end_ms,
                      conferir=False, esc=esc)
        fwd_ini = _ms(FWD_ISO)
        tem_fwd = conn.execute("SELECT COUNT(*) FROM candles WHERE timeframe "
                               "= '4h' AND ts >= ?", (fwd_ini,)).fetchone()[0]
        fwd_tr, cont_f = [], kr.novo_cont()
        if tem_fwd:
            fwd_tr = trades_forward(conn, A, symbols, esc,
                                    (fwd_ini, end_ms - 1), cont_f)
    finally:
        conn.close()
    log(f"  coleta {time.monotonic() - t0:.0f} s, RSS {A['rss']:.0f} MiB | "
        f"sem candle: {' '.join(A['sem']) or 'nenhum'}")
    ordem = {s: k for k, s in enumerate(SYMBOLS_KIS_3489)}
    por = kg.por_periodo(CEL, A, ordem)
    ativos = list(kr.periodos_ativos(end_ms))
    if tem_fwd:
        por["FORWARD"] = sorted(fwd_tr, key=lambda t: (t["ts"], t["sym"]))
        ativos.append("FORWARD")
        log(f"  FORWARD: entradas {FWD_ISO}..{_iso(end_ms - 1)} (regra do "
            f"NOVO) | inversoes {cont_f['inversoes']} | vetadas "
            f"{cont_f['vetadas']} | trades {len(fwd_tr)}")
    else:
        log(f"  FORWARD: store sem velas de 4h >= {FWD_ISO}; janela pulada "
            "(nada baixado)")
    with p_csv.open("w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=CAMPOS, extrasaction="ignore")
        w.writeheader()
        for p in ativos:
            cam = A["cam"]["sandbox" if p in ("H1", "H2") else "novo"]
            tr = por[p]
            rows = [linha(t, p, cam[t["sym"]], args.alav, args.mmr,
                          args.nocional) for t in tr]
            n_alt = {}
            for L in alts:
                n_alt[L] = sum(cart.liquidacao(kr.para_carteira(t),
                                               cam[t["sym"]], L, args.mmr,
                                               args.nocional)[0] for t in tr)
            rc = cart.roda([kr.para_carteira(t) for t in tr], cam,
                           nocional=args.nocional)
            resumo_periodo(log, p, rows, n_alt, rc, args.alav, args.mmr,
                           args.semente)
            for r in rows:
                w.writerow({k: (f"{v:.4f}" if isinstance(v, float) else v)
                            for k, v in r.items()})
            if p == "FORWARD":
                pa = [r for r in rows if r["sym"] == "PARTIUSDT"
                      and r["direcao"] == "LONG"]
                ok = any(r["liquidado"] for r in pa)
                log(f"  CONFERENCIA PARTIUSDT LONG no FORWARD: "
                    + (" | ".join(f"{r['entrada_ts']} liquidado "
                                  f"{r['liquidado']} {r['liq_ts']}"
                                  for r in pa) or "nenhum trade")
                    + (" -> OK" if ok else " -> FALHOU (esperado liquidado=1)"))
            del rc, rows
    log(f"\n  CSV por trade: {p_csv} | {time.monotonic() - t0:.0f} s")
    log("caveat: so medicao. Cruzada = resultado sem liquidacao (o stop fecha);"
        " isolada = carteira.liquidacao (barras apos a entrada, na barra da "
        "saida so ate o preco de saida; parcial na barra da liquidacao nao "
        "conta). Risco de conta nas marcas de 4h (fechamento, nao intrabarra)."
        " Pior dia pela data da barra do ultimo fechamento (isolada: da "
        "liquidacao). Placebo descarta ao acaso o mesmo numero de trades por "
        "periodo.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
