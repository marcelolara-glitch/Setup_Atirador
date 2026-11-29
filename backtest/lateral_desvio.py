# backtest/lateral_desvio.py — Setup Atirador (SANDBOX, camada 2) — SETUP
# LATERAL: desvio da media no regime "sem tendencia". Briefing de 29/11/2026.
#
# PERGUNTA: um setup de reversao a media que so opera quando o portao do KIS
# diz "sem tendencia" ganha no mercado lateral, onde o KIS final perde? Leitura
# principal = complementaridade com o KIS final (k3_p3-6_f50-25_t0), nao o
# resultado isolado. O instrumento SO MEDE: sem veredito, sem celula escolhida.
#
# REGIME (sempre do 4h): barra de 4h em "lateral" se |inclinacao| < 0,02
# (`kis_regime.inclinacoes`: EMA21, 5 barras, ATR/barra; limiar =
# `kis_horizonte.PORTAO_LIMIAR`; sem ADX). Inclinacao None (warmup) = fora do
# regime. Barra do tf usa a ULTIMA barra de 4h ja FECHADA no fechamento dela
# (`regime_tf`): ts4 = floor((ts + bar_ms) / 4h) x 4h - 4h; em 4h e a propria
# barra. Barra de 4h ausente no store = fora do regime.
#
# SINAL (barras do tf): EMA(N) do close (`keepitsimple._ema`) e ATR14
# (`excursion._wilder_atr`, o do KIS). LONG se close <= EMA - k ATR, SHORT se
# close >= EMA + k ATR, e a barra em lateral. Entrada no fechamento da barra do
# sinal. Uma posicao por moeda (qualquer lado); reentrada a partir da barra
# seguinte a saida.
#
# SAIDAS (`simula`), dentro da barra: stop -> alvo. Stop = entrada -/+ S x ATR
# da barra do sinal, fixo, preenchido em min(stop, open) no LONG e max(stop,
# open) no SHORT. Alvo = EMA(N) do fechamento da barra anterior, preenchido no
# nivel ou no open se o open ja passou dele. No fechamento: regime (R = sai:
# barra fora da lateral; contra: inclinacao <= -0,02 no LONG / >= +0,02 no
# SHORT; mantem: nunca), depois teto (EXT_CAP de 4h na mesma duracao do tf).
# Fim do dado: marcado no ultimo fechamento (tipo fim).
#
# GRADE por tf: N {21, 50} x k {1,5; 2; 2,5} x S {2; 3} x R {sai, mantem,
# contra} = 36 celulas + 12 controles sem regime (ctl_: entrada sem olhar o
# regime, saida so stop, alvo e teto).
#
# PLACEBOS (20 sementes de `kis_knn.SEMENTES`, total @10, sem carteira):
# P-portao = trades do controle da mesma (N, k, S) vetados ao acaso ate a
# contagem por lado da celula (a conta de `kis_refino.placebo_t2`); lado em que
# a celula tem MAIS trades que o controle = sem placebo (nd). P-sinal =
# entradas em barras laterais sorteadas (mesma contagem por moeda e lado,
# mesmo periodo, mesmas saidas da celula), cada uma simulada sozinha (sem a
# guarda de uma posicao por moeda). Lado certo da media (29/11/2026): LONG so
# sorteia barra com close < EMA(N) da propria barra, SHORT so com close >
# EMA(N); pool menor que a contagem = reposicao so nesse (moeda, lado),
# contado em ps_reposicao.
#
# REUSO: periodos, escala, janela e leitura = `kis_refino` (`periodo`,
# `periodos_ativos`, `janela_tf`, `escala`, `le_velas`, `_trade`, `resumo`,
# `linha_csv`, `placebo_t2`); teto de leitura = `kis_saida.conecta_com_teto`
# com o detector de vazamento; velas compactas = `kis_grade.Velas`; carteira
# = `carteira` (`roda`, `DiarioUnico`, `liquidacao`, `_dd`); RSS =
# `kis_trail`.
#
# Uso (VM): python -m backtest.lateral_desvio --store <candles_v9.db>
#   --tf 4h --kis-diario logs/carteira_KIS_GRADE_<stamp>.csv
from __future__ import annotations

import argparse
import csv
import gc
import math
import random
import sys
import time
from array import array
from bisect import bisect_left
from datetime import datetime, timezone
from pathlib import Path
from statistics import mean

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from backtest import carteira as cart                                # noqa: E402
from backtest import kis_refino as kr                                # noqa: E402
from backtest.aio_graduado import _Log                               # noqa: E402
from backtest.excursion import _wilder_atr                           # noqa: E402
from backtest.holdout_2026 import END_ISO, JANELA, na_janela         # noqa: E402
from backtest.keepitsimple import _ema                               # noqa: E402
from backtest.kis_grade import Velas                                 # noqa: E402
from backtest.kis_horizonte import PORTAO_LIMIAR                     # noqa: E402
from backtest.kis_knn import SEMENTES                                # noqa: E402
from backtest.kis_regime import inclinacoes                          # noqa: E402
from backtest.kis_saida import (BAR_4H_MS, H1, H2, TETO_ISO,         # noqa: E402
                                _guarda_relogio, _iso, _ms,
                                conecta_com_teto)
from backtest.kis_trail import (_dentro, _rss_mib, add_teto_rss,   # noqa: E402
                                define_teto_rss, teto_rss)

# ----------------------------------------------------------- parametros -----
SETUP = "LATERAL"
NS = (21, 50)
KS = (1.5, 2.0, 2.5)
SS = (2.0, 3.0)
RS = ("sai", "mantem", "contra")
ATR_N = 14
LIMIAR = PORTAO_LIMIAR                      # 0,02 ATR/barra
KIS_FINAL = "k3_p3-6_f50-25_t0"
ALAV = 5
PERIODOS = kr.PERIODOS
TIPOS = ("stop", "alvo", "regime", "teto", "fim")
NAN = math.nan


def _n(x: float) -> str:
    return f"{x:g}"


def celulas() -> list:
    """Controles (12) primeiro, depois as 36 celulas com regime. Cada uma:
    {nome, N, k, S, R} com R None no controle."""
    out = [{"nome": f"ctl_n{N}_k{_n(k)}_s{_n(S)}", "N": N, "k": k, "S": S,
            "R": None} for N in NS for k in KS for S in SS]
    out += [{"nome": f"n{N}_k{_n(k)}_s{_n(S)}_{R}", "N": N, "k": k, "S": S,
             "R": R} for N in NS for k in KS for S in SS for R in RS]
    return out


def controle_de(cel: dict) -> str:
    return f"ctl_n{cel['N']}_k{_n(cel['k'])}_s{_n(cel['S'])}"


# ------------------------------------------------------------ series --------
def _arr(xs) -> array:
    return array("d", (NAN if x is None else x for x in xs))


def lateral(x: float) -> bool:
    """Barra em lateral: inclinacao definida e |incl| < LIMIAR."""
    return x == x and abs(x) < LIMIAR


def regime_tf(ts_tf, bar_ms: int, c4: list) -> array:
    """Inclinacao (EMA21 do 4h, `kis_regime.inclinacoes`) que vale para cada
    barra do tf: a da ULTIMA barra de 4h ja fechada no fechamento da barra do
    tf. nan = warmup ou barra de 4h ausente."""
    inc = inclinacoes(c4, [c["close"] for c in c4]) if c4 else []
    mapa = {c["ts"]: x for c, x in zip(c4, inc) if x is not None}
    out = array("d")
    for ts in ts_tf:
        k = (ts + bar_ms) // BAR_4H_MS * BAR_4H_MS - BAR_4H_MS
        out.append(mapa.get(k, NAN))
    return out


class Serie:
    """Um simbolo: velas compactas + ATR14 e EMA(N) por barra do tf +
    inclinacao do 4h que vale em cada barra. Tudo causal (barra i so le
    velas <= i e barras de 4h fechadas ate o fechamento de i)."""
    __slots__ = ("v", "atr", "ema", "incl", "n_sb")

    def __init__(self, cndl: list, c4: list, bar_ms: int, ns=NS):
        self.v = Velas(cndl)
        cl = [c["close"] for c in cndl]
        self.atr = array("d", (_wilder_atr(cndl[i - ATR_N:i + 1], ATR_N)
                               if i >= ATR_N else 0.0
                               for i in range(len(cndl))))
        self.ema = {N: _arr(_ema(cl, N)) for N in ns}
        self.incl = regime_tf(self.v.ts, bar_ms, c4)
        self.n_sb = len(cndl)


def sinal(c: float, e: float, a: float, k: float) -> int:
    """+1 LONG, -1 SHORT, 0 sem sinal (EMA ou ATR indefinidos = 0)."""
    if not (e == e and a > 0):
        return 0
    if c <= e - k * a:
        return 1
    if c >= e + k * a:
        return -1
    return 0


def candidatos(s: Serie, N: int, k: float, n: int = None) -> array:
    """Barras com sinal (sem olhar o regime): i+1 com sinal (+ LONG, -
    SHORT), em ordem."""
    n = s.v.n if n is None else n
    cl, e, a = s.v.c, s.ema[N], s.atr
    out = array("q")
    for i in range(n):
        d = sinal(cl[i], e[i], a[i], k)
        if d:
            out.append(d * (i + 1))
    return out


# ------------------------------------------------------------ motor ---------
def simula(v, i: int, fim: int, sg: float, en: float, atr: float, S: float,
           ema, incl, R, teto: int) -> tuple:
    """Barras i+1..min(fim, i+teto). Devolve ([(idx, r_atr, preco, 1.0,
    tipo)], mfe, mae) no formato do `kis_refino._trade`. Ordem: stop, alvo
    (dentro da barra), regime, teto (no fechamento); fim do dado no ultimo
    fechamento."""
    stop = en - sg * S * atr
    e = min(fim, i + teto)
    mfe = mae = 0.0
    o_, h_, l_, c_ = v.o, v.h, v.l, v.c
    for j in range(i + 1, e + 1):
        o, h, l, c = o_[j], h_[j], l_[j], c_[j]     # noqa: E741
        if sg > 0:
            if l <= stop:
                px = min(stop, o)
                return _fim(j, px, "stop", en, atr, sg, mfe,
                            max(mae, (en - px) / atr))
            fav, adv = (h - en) / atr, (en - l) / atr
        else:
            if h >= stop:
                px = max(stop, o)
                return _fim(j, px, "stop", en, atr, sg, mfe,
                            max(mae, (px - en) / atr))
            fav, adv = (en - l) / atr, (h - en) / atr
        alvo = ema[j - 1]
        if alvo == alvo and (h >= alvo if sg > 0 else l <= alvo):
            px = max(alvo, o) if sg > 0 else min(alvo, o)
            return _fim(j, px, "alvo", en, atr, sg,
                        max(mfe, sg * (px - en) / atr), mae)
        mfe, mae = max(mfe, fav), max(mae, adv)
        if R is not None:
            x = incl[j]
            if (R == "sai" and not lateral(x)) or \
                    (R == "contra" and x == x and sg * x <= -LIMIAR):
                return _fim(j, c, "regime", en, atr, sg, mfe, mae)
        if j == i + teto:
            return _fim(j, c, "teto", en, atr, sg, mfe, mae)
    return _fim(e, c_[e], "fim", en, atr, sg, mfe, mae)


def _fim(j, px, tipo, en, atr, sg, mfe, mae) -> tuple:
    return [(j, sg * (px - en) / atr, px, 1.0, tipo)], mfe, mae


def trades_serie(s: Serie, cand: array, cel: dict, modo: str, n: int,
                 esc: dict, jan, sym: str, cont: dict = None) -> list:
    """Trades de UMA celula num simbolo. modo sandbox: velas [0, n) e
    exclusao das entradas nas ultimas `borda` barras (contadas); modo novo:
    entradas so na janela, sem borda."""
    out, livre = [], 0
    R, ema = cel["R"], s.ema[cel["N"]]
    ult, ts = n - 1, s.v.ts
    for x in cand:
        i = abs(x) - 1
        if i >= n:
            break
        if i < livre:
            continue
        if modo == "novo" and not na_janela(ts[i], jan):
            continue
        if R is not None and not lateral(s.incl[i]):
            continue
        sg = 1.0 if x > 0 else -1.0
        en, atr = s.v.c[i], s.atr[i]
        sim = simula(s.v, i, ult, sg, en, atr, cel["S"], ema, s.incl, R,
                     esc["cap"])
        livre = sim[0][-1][0] + 1
        if modo == "sandbox" and ult - i < esc["borda"]:
            if cont is not None:
                cont["excl_borda"] += 1
            continue
        out.append(kr._trade(cel["nome"], sym, s.v, i, sg > 0, en, atr, sim,
                             teto_hold=esc["cap"]))
    return out


# ------------------------------------------------------------ placebos ------
def _sorteio_portao(ctrl: list, cel: list, rng) -> list:
    """Trades do controle mantidos (por lado, a contagem da celula), na
    mesma ordem de sorteio do `kis_refino.placebo_t2`. None se a celula tem
    mais trades que o controle num lado."""
    out = []
    for lado in (True, False):
        pop = [t for t in ctrl if t["long"] is lado]
        n_v = len(pop) - sum(1 for t in cel if t["long"] is lado)
        if n_v < 0:
            return None
        vet = set(rng.sample(range(len(pop)), n_v))
        out += [t for j, t in enumerate(pop) if j not in vet]
    return out


def placebo_portao(ctrl: list, cel: list, sementes=SEMENTES):
    """Totais @10 do P-portao, ou None (lado da celula maior que o do
    controle). A conta e a do `kis_refino.placebo_t2` (chamado direto);
    `_sorteio_portao` expoe o mesmo sorteio para conferencia."""
    for lado in (True, False):
        if sum(1 for t in cel if t["long"] is lado) > \
                sum(1 for t in ctrl if t["long"] is lado):
            return None
    return kr.placebo_t2(ctrl, cel, sementes)


def contagem(trades: list) -> dict:
    """{(sym, long): n}."""
    out = {}
    for t in trades:
        out[(t["sym"], t["long"])] = out.get((t["sym"], t["long"]), 0) + 1
    return out


def _sorteio_sinal(pools: dict, cnt: dict, rng) -> tuple:
    """([(sym, i, long)], n de casos com reposicao): por (sym, lado) em
    ordem, n barras sorteadas do pool de barras laterais DO LADO certo da
    media (`pool_lateral`: LONG close < EMA(N), SHORT close > EMA(N)). Sem
    reposicao; com reposicao so no (sym, lado) cujo pool e menor que a
    contagem (pool vazio: o caso fica sem sorteio e tambem conta)."""
    out, rep = [], 0
    for (sym, lg) in sorted(cnt, key=lambda x: (x[0], not x[1])):
        pool, n = pools.get((sym, lg), ()), cnt[(sym, lg)]
        if len(pool) >= n:
            idx = rng.sample(pool, n)
        else:
            rep += 1
            idx = rng.choices(pool, k=n) if pool else []
        out += [(sym, i, lg) for i in idx]
    return out, rep


def placebo_sinal(series: dict, pools: dict, cnt: dict, cel: dict, n_of: dict,
                  esc: dict, sementes=SEMENTES) -> tuple:
    """(totais @10 do P-sinal, casos com reposicao). pools = {(sym, long):
    barras} ja do N da celula; n_of = {sym: n de velas do modo}."""
    tots, rep = [], 0
    for sd in sementes:
        tot = 0.0
        sor, rep = _sorteio_sinal(pools, cnt, random.Random(sd))
        for sym, i, lg in sor:
            s = series[sym]
            sg, en, atr = (1.0 if lg else -1.0), s.v.c[i], s.atr[i]
            sim = simula(s.v, i, n_of[sym] - 1, sg, en, atr, cel["S"],
                         s.ema[cel["N"]], s.incl, cel["R"], esc["cap"])
            tot += sim[0][-1][1] * atr / en * 1e4 - kr.COST_BPS - kr.DELTA_10
        tots.append(tot)
    return tots, rep


def pool_lateral(s: Serie, modo: str, n: int, esc: dict, jan) -> dict:
    """{(periodo, N, long): array de barras laterais elegiveis a entrada} do
    modo: ATR > 0, EMA de todos os N definida, lateral; sandbox sem as
    ultimas `borda` barras. Lado certo da media da propria barra: LONG so
    com close < EMA(N), SHORT so com close > EMA(N) (29/11/2026)."""
    out = {}
    ini = max(NS) - 1
    lim = n - esc["borda"] if modo == "sandbox" else n
    for i in range(ini, lim):
        if not (s.atr[i] > 0 and lateral(s.incl[i])):
            continue
        if modo == "novo":
            if not na_janela(s.v.ts[i], jan):
                continue
            p = "NOVO"
        else:
            p = kr.periodo({"ts": s.v.ts[i]}, "sandbox")
            if p is None:
                continue
        c = s.v.c[i]
        for N in NS:
            e = s.ema[N][i]
            if c != e:
                out.setdefault((p, N, c < e), array("q")).append(i)
    return out


def percentil_real(real: float, tots) -> tuple:
    """(n placebos abaixo da celula, % abaixo)."""
    if not tots:
        return None, None
    a = sum(1 for x in tots if x < real)
    return a, 100.0 * a / len(tots)


# ------------------------------------------------------- complementaridade --
def deltas_diario(linhas: list, base: float = cart.BANCA_INICIAL) -> dict:
    """{data: variacao da banca no dia} de um diario (ordenado por data); o
    primeiro dia contra a banca inicial."""
    out, ant = {}, base
    for d, b in linhas:
        out[d] = b - ant
        ant = b
    return out


def _pearson(xs: list, ys: list):
    n = len(xs)
    if n < 2:
        return None
    mx, my = sum(xs) / n, sum(ys) / n
    sxy = sum((a - mx) * (b - my) for a, b in zip(xs, ys))
    sxx = sum((a - mx) ** 2 for a in xs)
    syy = sum((b - my) ** 2 for b in ys)
    return sxy / math.sqrt(sxx * syy) if sxx > 0 and syy > 0 else None


def _curva(base: float, dias: list, dx: list) -> dict:
    """Banca a partir de `base` com as variacoes diarias: retorno, maior
    queda (USD e %, `carteira._dd`, base como primeiro pico) e maior
    sequencia de dias abaixo do pico."""
    b, serie = base, [("inicio", base)]
    for d, x in zip(dias, dx):
        b += x
        serie.append((d, b))
    dd = cart._dd(serie)
    pico, cur, mx = base, 0, 0
    for _d, v in serie[1:]:
        pico = max(pico, v)
        cur = cur + 1 if pico - v > 1e-9 else 0
        mx = max(mx, cur)
    return {"ret_pct": 100.0 * (b - base) / base, "dd_usd": dd["usd"],
            "dd_pct": dd["pct"], "dias_abaixo": mx}


def complementa(cel_dia: dict, kis_dia: dict, faixa: tuple) -> dict:
    """cel_dia/kis_dia = {data: variacao}; faixa = (ini, fim) de datas
    ISO inclusivas. So a intersecao das duas series dentro da faixa."""
    dias = sorted(d for d in set(cel_dia) & set(kis_dia)
                  if faixa[0] <= d <= faixa[1])
    a = [cel_dia[d] for d in dias]
    b = [kis_dia[d] for d in dias]
    out = {"n_dias": len(dias), "dia_ini": dias[0] if dias else "",
           "dia_fim": dias[-1] if dias else "", "corr": _pearson(a, b)}
    if not dias:
        return out
    soma = _curva(2 * cart.BANCA_INICIAL, dias, [x + y for x, y in zip(a, b)])
    so = _curva(cart.BANCA_INICIAL, dias, b)
    out.update({f"soma_{k}": v for k, v in soma.items()})
    out.update({f"kis_{k}": v for k, v in so.items()})
    mes_k, mes_c = {}, {}
    for d, x, y in zip(dias, a, b):
        mes_k[d[:7]] = mes_k.get(d[:7], 0.0) + y
        mes_c[d[:7]] = mes_c.get(d[:7], 0.0) + x
    neg = sorted(m for m, v in mes_k.items() if v < 0)
    out.update({"meses_kis_neg": ";".join(neg), "n_meses_kis_neg": len(neg),
                "kis_usd_meses_neg": sum(mes_k[m] for m in neg),
                "cel_usd_meses_neg": sum(mes_c[m] for m in neg),
                "cel_meses_pos_quando_kis_neg":
                    sum(1 for m in neg if mes_c[m] > 0)})
    return out


def le_kis_diario(path: str, celula: str = KIS_FINAL) -> dict:
    """{periodo: {data: variacao}} da celula no CSV diario do kis_grade.
    Arquivo ou celula ausentes -> SystemExit com mensagem clara."""
    p = Path(path)
    if not p.is_file():
        raise SystemExit(f"[lateral_desvio] --kis-diario inexistente: {p}. "
                         "ABORTADO.")
    por = {}
    with p.open(newline="") as fh:
        rd = csv.DictReader(fh)
        falta = {"celula", "periodo", "data", "banca_usd"} - set(
            rd.fieldnames or ())
        if falta:
            raise SystemExit(f"[lateral_desvio] {p}: sem as colunas "
                             f"{sorted(falta)} (nao e o diario do kis_grade). "
                             "ABORTADO.")
        for r in rd:
            if r["celula"] == celula:
                por.setdefault(r["periodo"], []).append(
                    (r["data"], float(r["banca_usd"])))
    if not por:
        raise SystemExit(f"[lateral_desvio] celula {celula} ausente em {p}: "
                         "o diario precisa ser de uma rodada do kis_grade "
                         "que inclua a celula final. ABORTADO.")
    return {k: deltas_diario(sorted(v)) for k, v in por.items()}


def faixa_periodo(p: str, end_iso: str) -> tuple:
    if p == "H1":
        return H1
    if p == "H2":
        return H2
    return _iso(JANELA[0])[:10], end_iso[:10]


# ------------------------------------------------------------ coleta --------
def coleta(conn, symbols: list, esc: dict, teto_ms: int, end_ms: int,
           log=None) -> dict:
    """Uma leitura por simbolo (tf e 4h). Guarda a Serie, candidatos por
    (N, k) e pools laterais por modo e periodo. Frações de barras laterais
    por periodo e moeda."""
    from backtest.candle_store import read_candles
    jan = kr.janela_tf(esc)
    series, cands, pools, frac, sem = {}, {}, {}, {}, []
    rss = _rss_mib()
    for sym in symbols:
        cndl = kr.le_velas(conn, sym, esc, end_ms)
        if not cndl:
            sem.append(sym)
            continue
        c4 = cndl if esc["tf"] == "4h" else read_candles(
            conn, sym, "4h", start_ms=None, end_ms=end_ms - 1)
        n_sb = bisect_left([c["ts"] for c in cndl], teto_ms)
        if n_sb and cndl[n_sb - 1]["ts"] + esc["bar_ms"] > teto_ms:
            raise SystemExit(f"[lateral_desvio] {sym}: barra do sandbox "
                             f"termina depois do teto {TETO_ISO}; ABORTADO.")
        s = Serie(cndl, c4, esc["bar_ms"])
        s.n_sb = n_sb
        del cndl, c4
        series[sym] = s
        cands[sym] = {(N, k): candidatos(s, N, k) for N in NS for k in KS}
        pools[sym] = {"sandbox": pool_lateral(s, "sandbox", n_sb, esc, jan),
                      "novo": pool_lateral(s, "novo", s.v.n, esc, jan)}
        f = {p: [0, 0] for p in PERIODOS}
        for i in range(s.v.n):
            ts = s.v.ts[i]
            p = ("NOVO" if na_janela(ts, jan) else
                 kr.periodo({"ts": ts}, "sandbox") if i < n_sb else None)
            if p:
                f[p][1] += 1
                f[p][0] += lateral(s.incl[i])
        frac[sym] = f
        rss = _rss_mib()
        if rss > teto_rss():
            raise MemoryError(f"RSS {rss:.0f} MiB > teto {teto_rss():.0f} "
                              f"apos {sym}; PARANDO.")
    cam = {"sandbox": {s: x.v.prefixo(x.n_sb).caminho(_ms(H1[0]))
                       for s, x in series.items()},
           "novo": {s: x.v.caminho(jan[0]) for s, x in series.items()}}
    return {"series": series, "cands": cands, "pools": pools, "frac": frac,
            "sem": sem, "cam": cam, "rss": rss, "jan": jan}


def por_periodo(cel: dict, A: dict, esc: dict, ordem: dict,
                cont: dict = None) -> dict:
    por = {p: [] for p in PERIODOS}
    for sym, s in A["series"].items():
        cand = A["cands"][sym][(cel["N"], cel["k"])]
        for modo, n in (("sandbox", s.n_sb), ("novo", s.v.n)):
            for t in trades_serie(s, cand, cel, modo, n, esc, A["jan"], sym,
                                  cont[modo] if cont else None):
                p = kr.periodo(t, modo)
                if p:
                    por[p].append(t)
    for v in por.values():
        v.sort(key=lambda t: (t["ts"], ordem.get(t["sym"], 1e9), t["sym"]))
    return por


# ------------------------------------------------------------ resumo --------
CAMPOS_TRADES = kr.CAMPOS + ["N", "k", "S", "R"]
CAMPOS_RESUMO = (
    ["celula", "periodo", "N", "k", "S", "R", "n", "n_long", "n_short",
     "tot10", "bpt10", "tot6", "bpt6", "acerto", "tot10_long", "bpt10_long",
     "tot10_short", "bpt10_short"] + [f"pct_{x}" for x in TIPOS] +
    ["moedas_pos", "moedas_com_trade", "moedas_universo", "melhor_mes",
     "sem_melhor_mes", "tri_pos", "tri_total", "banca_final", "retorno_pct",
     "dd_pct_max", "dd_usd_max", "dias_abaixo_pico_max",
     f"liq{ALAV}_n", f"liq{ALAV}_usd"] +
    [f"pp_{x}" for x in ("media", "min", "max", "abaixo", "pct", "nd")] +
    [f"ps_{x}" for x in ("media", "min", "max", "abaixo", "pct",
                         "reposicao")])
CAMPOS_COMPL = ["celula", "periodo", "n_dias", "dia_ini", "dia_fim", "corr",
                "kis_ret_pct", "kis_dd_usd", "kis_dd_pct", "kis_dias_abaixo",
                "soma_ret_pct", "soma_dd_usd", "soma_dd_pct",
                "soma_dias_abaixo", "n_meses_kis_neg", "kis_usd_meses_neg",
                "cel_usd_meses_neg", "cel_meses_pos_quando_kis_neg",
                "meses_kis_neg"]


def _desc(cel: dict) -> dict:
    return {"N": cel["N"], "k": _n(cel["k"]), "S": _n(cel["S"]),
            "R": cel["R"] or "-"}


def _f(x, nd=2):
    if x is None:
        return ""
    if isinstance(x, float):
        return f"{x:.{nd}f}"
    return x


def para_carteira(t: dict) -> dict:
    return {"rotulo": f"{SETUP}/{t['cel']}", "sym": t["sym"],
            "direcao": "LONG" if t["long"] else "SHORT",
            "ts_entrada": t["ts"], "preco_entrada": t["entry"],
            "saidas": [(ts, px, f) for ts, px, f, _tp in t["execs"]]}


def linha_resumo(cel: dict, per: str, tr: list, rc: dict, cam: dict,
                 mmr: float, n_univ: int, pp, pp_nd: str, ps,
                 ps_rep=None) -> dict:
    row = {"celula": cel["nome"], "periodo": per, **_desc(cel), "n": len(tr),
           "moedas_universo": n_univ}
    if tr:
        r = kr.resumo(tr)
        fim = {x: 0 for x in TIPOS}
        for t in tr:
            fim[t["execs"][-1][3]] += 1
        por_sym = {}
        for t in tr:
            por_sym[t["sym"]] = por_sym.get(t["sym"], 0.0) + t["ret10"]
        (nl, tl, bl), (ns, ts_, bs) = r["lados"]["L"], r["lados"]["S"]
        row.update({
            "n_long": nl, "n_short": ns, "tot10": r["tot10"],
            "bpt10": r["bpt10"], "tot6": r["tot6"], "bpt6": r["bpt6"],
            "acerto": r["acerto"], "tot10_long": tl, "bpt10_long": bl,
            "tot10_short": ts_, "bpt10_short": bs,
            **{f"pct_{x}": 100.0 * fim[x] / len(tr) for x in TIPOS},
            "moedas_pos": sum(1 for v in por_sym.values() if v > 0),
            "moedas_com_trade": len(por_sym), "melhor_mes": r["melhor_mes"],
            "sem_melhor_mes": r["sem_mes"], "tri_pos": r["tri_pos"],
            "tri_total": r["tri_tot"]})
    m = rc["metricas"]
    row.update({"banca_final": m["banca_final"],
                "retorno_pct": m["retorno_pct"]})
    if m.get("n_marcas"):
        row.update({"dd_pct_max": m["dd4_pct"], "dd_usd_max": m["dd4_usd"],
                    "dias_abaixo_pico_max": m["dias_abaixo_pico_max"]})
    n = usd = 0
    for t in tr:
        liq, real, x = cart.liquidacao(para_carteira(t), cam[t["sym"]], ALAV,
                                       mmr)
        if liq:
            n += 1
            usd += x - real
    row[f"liq{ALAV}_n"], row[f"liq{ALAV}_usd"] = n, float(usd)
    real = row.get("tot10", 0.0)
    for pre, tots in (("pp", pp), ("ps", ps)):
        if tots:
            ab, pc = percentil_real(real, tots)
            row.update({f"{pre}_media": mean(tots), f"{pre}_min": min(tots),
                        f"{pre}_max": max(tots), f"{pre}_abaixo": ab,
                        f"{pre}_pct": pc})
    row["pp_nd"] = pp_nd
    row["ps_reposicao"] = ps_rep
    return {k: _f(row.get(k)) for k in CAMPOS_RESUMO}


def linha_trade(t: dict, per: str, cel: dict) -> dict:
    return {**kr.linha_csv(t, per), **_desc(cel)}


# ------------------------------------------------------------ main ----------
def _arg_tf(txt: str) -> str:
    """tf que divide 4h (o regime e lido do 4h fechado)."""
    txt = kr._arg_tf(txt)
    if kr.agregado(kr.escala(txt)):
        raise argparse.ArgumentTypeError(f"tf '{txt}': o regime vem do 4h "
                                         "fechado; use 15m, 1h ou 4h")
    return txt


def parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(description="Setup lateral: desvio da media "
                                 "no regime sem tendencia (sandbox)")
    ap.add_argument("--tf", default="4h", type=_arg_tf,
                    help="tempo grafico do sinal (15m, 1h, 4h); default 4h")
    ap.add_argument("--kis-diario", required=True,
                    help="CSV diario do kis_grade (carteira_KIS_GRADE_*.csv) "
                         f"com a celula {KIS_FINAL}")
    ap.add_argument("--end", default=END_ISO,
                    help='exclusivo, UTC; default "%(default)s"')
    ap.add_argument("--store", default=str(ROOT / "backtest" / "candles_v9.db"))
    ap.add_argument("--symbols", nargs="+", default=None,
                    help="default: SYMBOLS_KIS_3489 (65)")
    ap.add_argument("--mmr", type=float, default=cart.MMR,
                    help="manutencao, fracao; default %(default)s")
    ap.add_argument("--logs", default=str(ROOT / "logs"))
    ap.add_argument("--sem-guarda-relogio", action="store_true")
    add_teto_rss(ap)
    return ap


def main(argv=None) -> int:
    args = parser().parse_args(argv)
    define_teto_rss(args.teto_rss)
    kis = le_kis_diario(args.kis_diario)               # aborta antes do store
    esc = kr.escala(args.tf)
    teto_ms, end_ms = _ms(TETO_ISO), _ms(args.end)
    ativos = kr.periodos_ativos(end_ms)
    if not args.sem_guarda_relogio:
        _guarda_relogio()
    from v10.registro import SYMBOLS_KIS_3489
    symbols = args.symbols or list(SYMBOLS_KIS_3489)
    ordem = {s: k for k, s in enumerate(SYMBOLS_KIS_3489)}
    stamp = f"{datetime.now(timezone.utc):%Y%m%d_%H%M%S}"
    logs = Path(args.logs)
    logs.mkdir(parents=True, exist_ok=True)
    p_tr = logs / f"lateral_desvio_{stamp}.csv"
    p_rs = logs / f"lateral_desvio_resumo_{stamp}.csv"
    p_dia = logs / f"carteira_{SETUP}_{stamp}.csv"
    p_co = logs / f"lateral_desvio_compl_{stamp}.csv"
    log = _Log(p_tr.with_suffix(".log"))
    t0 = time.monotonic()
    todas = celulas()
    log(f"[lateral_desvio] desvio da media no regime sem tendencia | tf "
        f"{args.tf} | regime do 4h fechado: |incl EMA21 5 barras| < "
        f"{LIMIAR:g} ATR/barra (sem ADX) | sinal EMA(N) +/- k ATR{ATR_N} do "
        f"tf | universo {len(symbols)} | sandbox H1 {H1[0]}..{H1[1]}, H2 "
        f"{H2[0]}..{H2[1]} (velas < {TETO_ISO}, borda {esc['borda']}) | NOVO "
        f"entradas {_iso(JANELA[0])}..{_iso(JANELA[1])} (velas < {args.end})"
        f" | custo 10 e 6 bps/trade | KIS final {KIS_FINAL} de "
        f"{args.kis_diario}")
    log(f"  grade: N {NS} x k {KS} x S {SS} x R {RS} = "
        f"{len(todas) - 12} celulas + 12 controles sem regime | teto "
        f"{esc['cap']} barras do tf | placebos {len(SEMENTES)} sementes | "
        f"carteira {cart.BANCA_INICIAL:,.0f} USD por celula e periodo, "
        f"{cart.NOCIONAL:.0f} USD/trade, {cart.CUSTO_BPS:g} bps/perna | "
        f"liquidacao {ALAV}x MMR {args.mmr:g}")
    kr.log_vazios(log, ativos, args.end)
    for p in ativos:
        if p not in kis:
            log(f"  {p}: KIS final sem diario no arquivo -> sem "
                "complementaridade")
    conn = conecta_com_teto(args.store, end_ms)
    try:
        mx = conn.execute("SELECT MAX(ts) FROM candles").fetchone()[0]
        if mx is not None and mx >= end_ms:
            raise SystemExit("[lateral_desvio] view deixou passar candle >= "
                             "--end")
        A = coleta(conn, symbols, esc, teto_ms, end_ms)
    finally:
        conn.close()
    n_univ = len(symbols)
    log(f"  maior ts visivel {_iso(mx) if mx else '-'} | sem candle: "
        f"{' '.join(A['sem']) or 'nenhum'} | coleta "
        f"{time.monotonic() - t0:.0f} s, RSS {A['rss']:.0f} MiB")
    log("\n===== FRACAO DE BARRAS EM LATERAL (barras do tf; regime do 4h "
        "fechado) =====")
    tot = {p: [0, 0] for p in PERIODOS}
    for f in A["frac"].values():
        for p in PERIODOS:
            tot[p][0] += f[p][0]
            tot[p][1] += f[p][1]
    log("  universo: " + " | ".join(
        f"{p} {100.0 * tot[p][0] / tot[p][1]:.1f}% de {tot[p][1]}"
        if tot[p][1] else f"{p} -" for p in ativos))
    for sym, f in A["frac"].items():
        log(f"  {sym:>14}: " + " | ".join(
            f"{p} {100.0 * f[p][0] / f[p][1]:5.1f}%" if f[p][1]
            else f"{p}     -" for p in ativos))

    cont = {"sandbox": {"excl_borda": 0}, "novo": {"excl_borda": 0}}
    ctrl, rss, n_tr = {}, A["rss"], 0
    destaque = []
    with p_tr.open("w", newline="") as f_tr, \
            p_rs.open("w", newline="") as f_rs, \
            p_co.open("w", newline="") as f_co, \
            cart.DiarioUnico(p_dia) as dia:
        w_tr = csv.DictWriter(f_tr, fieldnames=CAMPOS_TRADES)
        w_rs = csv.DictWriter(f_rs, fieldnames=CAMPOS_RESUMO)
        w_co = csv.DictWriter(f_co, fieldnames=CAMPOS_COMPL)
        for w in (w_tr, w_rs, w_co):
            w.writeheader()
        for n_c, cel in enumerate(todas, 1):
            tc = time.monotonic()
            por = por_periodo(cel, A, esc, ordem,
                              cont if cel["R"] is None and cel["N"] == NS[0]
                              and cel["k"] == KS[0] and cel["S"] == SS[0]
                              else None)
            for p in ativos:
                modo = "novo" if p == "NOVO" else "sandbox"
                cam = A["cam"][modo]
                tr = por[p]
                pp = ps = ps_rep = None
                pp_nd = ""
                if cel["R"] is None:
                    ctrl[(cel["nome"], p)] = [{"long": t["long"],
                                               "ret10": t["ret10"]}
                                              for t in tr]
                else:
                    pp = placebo_portao(ctrl[(controle_de(cel), p)], tr)
                    if pp is None:
                        pp_nd = "celula>controle"
                    pools = {(s, lg): A["pools"][s][modo].get(
                        (p, cel["N"], lg), ()) for s in A["series"]
                        for lg in (True, False)}
                    n_of = {s: (x.n_sb if modo == "sandbox" else x.v.n)
                            for s, x in A["series"].items()}
                    ps, ps_rep = placebo_sinal(A["series"], pools, contagem(tr), cel,
                                       n_of, esc)
                rc = cart.roda([para_carteira(t) for t in tr], cam,
                               bar_ms=esc["bar_ms"])
                dia.anexa(cel["nome"], p, rc["diario"])
                row = linha_resumo(cel, p, tr, rc, cam, args.mmr, n_univ, pp,
                                   pp_nd, ps, ps_rep)
                w_rs.writerow(row)
                if p in kis:
                    cd = deltas_diario([(d["data"], d["banca_usd"])
                                        for d in rc["diario"]])
                    co = complementa(cd, kis[p], faixa_periodo(p, args.end))
                    w_co.writerow({k: _f(co.get(k), 4 if k == "corr" else 2)
                                   for k in CAMPOS_COMPL} |
                                  {"celula": cel["nome"], "periodo": p})
                    destaque.append((cel["nome"], p, row, co))
                for t in tr:
                    w_tr.writerow(linha_trade(t, p, cel))
                    n_tr += 1
                del rc, tr
            del por
            gc.collect()
            rss = max(rss, _rss_mib())
            if rss > teto_rss():
                raise MemoryError(f"RSS {rss:.0f} MiB > teto "
                                  f"{teto_rss():.0f} na celula "
                                  f"{cel['nome']}; PARANDO.")
            print(f"  [{n_c}/{len(todas)}] {cel['nome']} "
                  f"{time.monotonic() - tc:.1f} s | total "
                  f"{time.monotonic() - t0:.0f} s | RSS {rss:.0f} MiB",
                  flush=True)
        n_dia = dia.n

    log(f"\n  exclusao de borda (controle {todas[0]['nome']}): sandbox "
        f"{cont['sandbox']['excl_borda']} entradas nas ultimas "
        f"{esc['borda']} barras")
    log("\n===== POR CELULA E PERIODO (todos os numeros no CSV de resumo; "
        "aqui so o indice) =====")
    log("  celula periodo | n | tot@10 bpt@10 | ret% dd% | P-portao abaixo | "
        "P-sinal abaixo | corr c/ KIS | soma ret% dd% (KIS ret% dd%)")
    for nome, p, r, co in destaque:
        log(f"  {nome:>22} {p:>4} | {r['n']:>5} | {r['tot10'] or '-':>9} "
            f"{r['bpt10'] or '-':>7} | {r['retorno_pct']:>6} "
            f"{r['dd_pct_max'] or '-':>5} | {r['pp_abaixo'] or r['pp_nd'] or '-':>4}"
            f" | {r['ps_abaixo'] or '-':>3} | "
            f"{_f(co.get('corr'), 3) or '-':>6} | "
            f"{_f(co.get('soma_ret_pct')) or '-':>6} "
            f"{_f(co.get('soma_dd_pct')) or '-':>5} "
            f"({_f(co.get('kis_ret_pct')) or '-'} "
            f"{_f(co.get('kis_dd_pct')) or '-'})")
    log(f"\n  CSV de trades: {p_tr} ({n_tr} linhas)")
    log(f"  CSV de resumo: {p_rs} ({len(todas) * len(ativos)} linhas)")
    log(f"  CSV diario unico da carteira: {p_dia} ({n_dia} linhas)")
    log(f"  CSV de complementaridade: {p_co} ({len(destaque)} linhas)")
    log(f"  RSS de pico {max(rss, _rss_mib()):.0f} MiB (teto "
        f"{teto_rss():.0f}) | {time.monotonic() - t0:.0f} s")
    log("caveat: so medicao, sem veredito e sem celula escolhida. Regime do "
        "4h fechado no fechamento da barra do tf (inclinacao None ou barra de "
        "4h ausente = fora). Entrada no fechamento da barra do sinal; uma "
        "posicao por moeda; stop S x ATR14 da barra do sinal em min/max(stop,"
        " open); alvo = EMA(N) da barra anterior, no nivel ou no open; stop e "
        "alvo na mesma barra: stop; regime e teto no fechamento (regime antes"
        " do teto). Custo @10 = @6 - 4 bps. Sandbox com exclusao de borda "
        f"de {esc['borda']} barras; NOVO sem, aberto no fim marcado no ultimo"
        " fechamento. P-portao: celula com mais trades que o controle num "
        "lado = nd. P-sinal: entradas sorteadas simuladas uma a uma, sem a "
        "guarda de uma posicao por moeda, sorteadas do lado certo da media "
        "(LONG com close < EMA(N), SHORT com close > EMA(N) na barra); "
        "reposicao so onde o pool e menor que a contagem (ps_reposicao). "
        "Complementaridade so na intersecao dos "
        "dias das duas carteiras dentro do periodo (KIS sozinho tambem). "
        f"{len(todas)} celulas lidas juntas = comparacoes multiplas.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
