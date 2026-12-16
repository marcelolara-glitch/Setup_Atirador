# backtest/intraday_grade.py — Setup Atirador (SANDBOX, camada 2) — FASE 2 da
# frente intraday: GRADE DE SETUPS EM 15m. Briefing de 16/12/2026 (v2, com F7
# e F8). Sem regra de aceite e sem veredito: entrega a tabela para leitura
# (plato, periodos, direcao, moeda, placebo).
#
# FONTES (uma so cada): velas 15m do store (`candle_store.read_candles`); o 4h
# e REAMOSTRADO das 15m aqui (grade 00/04/../20 UTC); ATR = `espaco_custo.
# wilder_atr` (15m e 4h); custos = `espaco_custo.MAKER_BPS/TAKER_BPS`;
# periodos = `espaco_custo.faixas` (H1/H2 de kis_saida, NOVO 31/08/2026..
# --end); EMA = `keepitsimple._ema`; RSI = `kis_meta.rsi_wilder`.
#
# INSTANTE = FECHAMENTO da barra t (ts[t] + 15m; a OKX carimba pela abertura).
# Periodo e sessao de entrada contam por esse instante (= abertura de t+1).
#
# EXECUCAO (uma funcao: `tabela_lado`): ordem limite no close(t), valida so em
# t+1; executa se low(t+1) < preco (compra) / high(t+1) > preco (venda),
# ESTRITO. Em t+1 so o stop (pior caso, sai no stop). De t+2 em diante:
# abertura alem do stop -> sai na abertura; senao toca o stop -> stop; senao
# passa o alvo (estrito) -> alvo. Stop e alvo na mesma barra -> stop. Sem
# saida ate t+1+T: sai no close de t+1+T a mercado. Custos por perna: entrada
# MAKER; alvo MAKER; stop TAKER + --slip-stop; tempo TAKER. Sem funding.
#
# AMOSTRA: barra t elegivel se t+1..t+1+max(T) sao contiguas, ATR15(t) > 0,
# t >= WARMUP e o fechamento de t cai num periodo. A mesma amostra para as 36
# celulas e para o placebo. Sinal fora dela e descartado (contado no log).
#
# SINAL = EVENTO (transicao), nao estado: cruzamentos, rompimento novo de
# canal/banda, entrada na zona de fade. Indicadores atravessam buracos do
# store sem reiniciar (so o ATR reinicia); buracos sao raros e vao no caveat.
#
# TRAVA: uma posicao por moeda x variante x celula. Sinal aceito ocupa da
# barra t ate a barra de saida, inclusive; sinal que nao executou ocupa ate
# t+1 (a ordem viveu ali). Sinal que chega ocupado e ignorado.
#
# PLACEBO por variante x celula: 200 sorteios; em cada um, o mesmo numero de
# sinais ACEITOS da variante por (moeda, periodo, direcao, quintil de ATR15
# relativo), em barras elegiveis sorteadas (com reposicao) da mesma moeda,
# periodo e quintil, mesma execucao e mesma celula, sem trava. Quintil =
# ATR15 / close na barra t, cortes sobre as barras elegiveis de cada moeda x
# periodo (stop e alvo sao em ATR: o ATR muda a anatomia da saida e o custo;
# sem esse casamento o placebo descalibra ate em passeio aleatorio). Os
# indices sorteados por (variante, moeda, periodo, direcao, quintil) sao os
# mesmos nas 36 celulas (cada celula usa o prefixo do tamanho dela). Metrica comparada: bps liquidos medios por trade
# executado. Placebo so no agregado (TODAS / AMBAS / TODAS).
#
# FASE 2b (briefing de 16/12/2026): familia `hora` = controle do ORB dos EUA
# (sinal no fechamento da ultima barra da faixa, na direcao do portao 4h, sem
# olhar preco) e `--tempos` (default 4 16 32; a grade e STOPS x ALVOS x
# TEMPOS e a amostra exige t+1..t+1+max(T) contiguas, entao mudar os tempos
# muda a amostra). O `--dump` traz variante, mes, execucao e bps bruto.
#
# Uso (VM): python -m backtest.intraday_grade --store <candles_v9.db>
from __future__ import annotations

import argparse
import csv
import math
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
from numpy.lib.stride_tricks import sliding_window_view as _swv

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from backtest.aio_graduado import _Log                               # noqa: E402
from backtest.espaco_custo import (MAKER_BPS, NOMES_SES, NOVO_INI,   # noqa: E402
                                   PERIODOS, TAKER_BPS, corrida, faixas,
                                   sessao, wilder_atr)
from backtest.keepitsimple import _ema                               # noqa: E402
from backtest.kis_meta import rsi_wilder                             # noqa: E402
from backtest.kis_saida import (H1, H2, _guarda_relogio, _iso, _ms,  # noqa: E402
                                conecta_com_teto)
from backtest.kis_trail import (_rss_mib, add_teto_rss,             # noqa: E402
                                define_teto_rss, teto_rss)

# ----------------------------------------------------------- parametros -----
BAR = 900_000                       # 15m em ms
H4 = 4 * 3_600_000
DIA_MS = 86_400_000
SIMBOLOS = ("ETHUSDT", "SOLUSDT", "XRPUSDT", "DOGEUSDT")
STOPS = (1.0, 1.5, 2.0)             # x ATR15 da barra t
ALVOS = (1.0, 2.0, 3.0, None)       # x ATR15; None = sem alvo
TEMPOS = (4, 16, 32)                # barras depois da execucao
CELULAS = tuple((s, a, T) for s in STOPS for a in ALVOS for T in TEMPOS)
NC = len(CELULAS)                   # 36
JMAX = 1 + max(TEMPOS)              # barras a frente exigidas (t+1..t+1+T)
T_MAX = 125                         # jx e int8: 1 + T <= 126
WARMUP = 200                        # barras 15m desde o inicio da serie
SORTEIOS = 200
SEMENTE = 20261216
SLIP_STOP = 2.0
PORTAO_LIM, PORTAO_EMA, PORTAO_LOOK, PORTAO_ATR = 0.02, 21, 5, 14
ALVO, STOP, TEMPO = 0, 1, 2         # anatomia da saida
NOMES_SAIDA = ("alvo", "stop", "tempo")
NQ = 5                              # quintis de ATR15 relativo no placebo
PER_TODOS = 3                       # indice do agregado dos periodos
NOMES_PER = PERIODOS + ("TODOS",)
NAN = math.nan


def configura_tempos(tempos) -> None:
    """--tempos: refaz TEMPOS, CELULAS, NC e JMAX (globais do modulo). JMAX
    muda a amostra: t elegivel exige t+1..t+1+max(T) contiguas."""
    global TEMPOS, CELULAS, NC, JMAX
    ts_ = tuple(sorted(set(int(x) for x in tempos)))
    if not ts_ or ts_[0] < 1 or ts_[-1] > T_MAX:
        raise SystemExit(f"[intraday_grade] --tempos {tempos}: inteiros em "
                         f"1..{T_MAX}")
    TEMPOS = ts_
    CELULAS = tuple((s, a, T) for s in STOPS for a in ALVOS for T in TEMPOS)
    NC = len(CELULAS)
    JMAX = 1 + max(TEMPOS)


def nome_celula(cel) -> str:
    s, a, T = cel
    return f"{s:g}:{'sem' if a is None else f'{a:g}'}:{T}"


# ------------------------------------------------------------ execucao ------
def _janela(x: np.ndarray, n: int) -> np.ndarray:
    """W[t, k] = x[t + 1 + k], k = 0..JMAX-1 (NAN depois do fim). Vista."""
    xp = np.concatenate([x, np.full(JMAX, np.nan)])[1:]
    return _swv(xp, JMAX)[:n]


def tabela_lado(o, h, l, c, atr, valid, lado: int, slip: float):
    """Resultado se o sinal fosse no fechamento de cada barra t, para um lado
    (+1 compra, -1 venda), nas NC celulas. Devolve (ex, net, jx, tipo):
    ex (n,) executou; net (NC, n) float32 bps liquidos (NAN se nao executou
    ou t inelegivel); jx (NC, n) int8 deslocamento da barra de saida
    (t + jx); tipo (NC, n) int8 (ALVO/STOP/TEMPO). Venda = compra no espelho
    (precos negados, high <-> low)."""
    o, h, l, c = (np.asarray(x, float) for x in (o, h, l, c))
    if lado < 0:
        o, h, l, c = -o, -l, -h, -c
    a = np.asarray(atr, float)
    n = len(c)
    P = c
    Wo, Wh, Wl, Wc = (_janela(x, n) for x in (o, h, l, c))
    ex = (Wl[:, 0] < P) & valid                      # ESTRITO
    absP = np.abs(P)
    big = np.int16(JMAX + 1)
    js_by, S_by = {}, {}
    for k in STOPS:
        S = P - k * a
        hit = Wl <= S[:, None]                       # t+1 inclusive
        js_by[k] = np.where(hit.any(1), hit.argmax(1) + 1, big).astype(
            np.int16)
        S_by[k] = S
    jg_by, G_by = {}, {}
    for m in ALVOS:
        if m is None:
            continue
        G = P + m * a
        hit = Wh[:, 1:] > G[:, None]                 # so de t+2 em diante
        jg_by[m] = np.where(hit.any(1), hit.argmax(1) + 2, big).astype(
            np.int16)
        G_by[m] = G
    rows = np.arange(n)
    net = np.full((NC, n), np.nan, np.float32)
    jx = np.zeros((NC, n), np.int8)
    tipo = np.zeros((NC, n), np.int8)
    c_stop = TAKER_BPS + slip
    for ci, (k, m, T) in enumerate(CELULAS):
        jT = 1 + T
        js, S = js_by[k], S_by[k]
        jg = jg_by[m] if m is not None else np.full(n, big, np.int16)
        e_alvo = (jg <= jT) & (jg < js)              # empate -> stop
        e_stop = (js <= jT) & ~e_alvo
        j = np.where(e_alvo, jg, np.where(e_stop, js, jT)).astype(np.int16)
        ab = Wo[rows, np.clip(js, 1, JMAX) - 1]
        p_stop = np.where(js == 1, S, np.minimum(ab, S))   # gap: abertura
        p_tempo = Wc[:, jT - 1]
        if m is not None:
            preco = np.where(e_alvo, G_by[m], np.where(e_stop, p_stop,
                                                       p_tempo))
        else:
            preco = np.where(e_stop, p_stop, p_tempo)
        custo = MAKER_BPS + np.where(e_alvo, MAKER_BPS,
                                     np.where(e_stop, c_stop, TAKER_BPS))
        r = (preco - P) / absP * 1e4 - custo
        net[ci] = np.where(ex, r, np.nan)
        jx[ci] = j
        tipo[ci] = np.where(e_alvo, ALVO, np.where(e_stop, STOP, TEMPO))
    return ex, net, jx, tipo


def trava(S, D, fim_c, fim_v) -> np.ndarray:
    """Mascara dos sinais aceitos (S indices crescentes, D direcao). fim_c /
    fim_v: barra (indice absoluto) ate a qual um sinal em t ocupa a moeda,
    por lado. Sinal com t <= barra ocupada e ignorado."""
    S = np.asarray(S)
    E = np.where(np.asarray(D) > 0, fim_c[S], fim_v[S])
    keep = np.zeros(len(S), bool)
    ocupado = -1
    for k, (t, e) in enumerate(zip(S.tolist(), E.tolist())):
        if t <= ocupado:
            continue
        keep[k] = True
        ocupado = e
    return keep


# ------------------------------------------------------------ contexto 4h ---
def portao_4h(ts, o, h, l, c) -> np.ndarray:
    """Portao do projeto no 4h reamostrado, por barra 15m: +1 libera compra,
    -1 venda, 0 nada. Inclinacao = (EMA21[i] - EMA21[i-5]) / 5 / ATR14[i]
    (>= +0,02 / <= -0,02). Em t vale a ultima 4h FECHADA ate o fechamento de
    t: bucket b com (b+1) x 4h <= ts[t] + 15m."""
    ts = np.asarray(ts, np.int64)
    n = len(ts)
    if n == 0:
        return np.zeros(0, np.int8)
    b = ts // H4
    ub, first = np.unique(b, return_index=True)
    last = np.r_[first[1:] - 1, n - 1]
    h4 = np.maximum.reduceat(np.asarray(h, float), first)
    l4 = np.minimum.reduceat(np.asarray(l, float), first)
    c4 = np.asarray(c, float)[last]
    ts4 = ub * H4
    ema = _arr(_ema(c4.tolist(), PORTAO_EMA))
    atr4 = np.asarray(wilder_atr(ts4.tolist(), h4, l4, c4, H4, PORTAO_ATR),
                      float)
    incl = np.full(len(ub), np.nan)
    L = PORTAO_LOOK
    if len(ub) > L:
        with np.errstate(invalid="ignore", divide="ignore"):
            incl[L:] = (ema[L:] - ema[:-L]) / L / np.where(
                atr4[L:] > 0, atr4[L:], np.nan)
    g4 = np.where(incl >= PORTAO_LIM, 1, np.where(incl <= -PORTAO_LIM, -1, 0))
    bav = (ts + BAR) // H4 - 1                       # ultima 4h fechada
    idx = np.searchsorted(ub, bav, side="right") - 1
    return np.where(idx >= 0, g4[np.maximum(idx, 0)], 0).astype(np.int8)


# ------------------------------------------------------------ indicadores ---
def _arr(xs) -> np.ndarray:
    return np.array([np.nan if x is None else x for x in xs], float)


def _ant(x: np.ndarray) -> np.ndarray:
    """x[t-1] (NAN em t = 0)."""
    return np.r_[np.nan, x[:-1]]


def vwap_dia(ts, h, l, c, v) -> np.ndarray:
    """VWAP ancorada em 00:00 UTC: soma(preco tipico x volume) / soma(volume)
    das barras do dia ate t, inclusive. NAN se o volume acumulado e 0."""
    ts = np.asarray(ts, np.int64)
    tp = (np.asarray(h, float) + np.asarray(l, float) +
          np.asarray(c, float)) / 3.0
    v = np.asarray(v, float)
    pv = tp * v
    dia = ts // DIA_MS
    ini = np.r_[True, dia[1:] != dia[:-1]]
    seg = np.cumsum(ini) - 1
    cpv, cv = np.cumsum(pv), np.cumsum(v)
    bpv, bv = (cpv - pv)[ini][seg], (cv - v)[ini][seg]
    sv = cv - bv
    with np.errstate(invalid="ignore", divide="ignore"):
        return np.where(sv > 0, (cpv - bpv) / np.where(sv > 0, sv, 1), np.nan)


def sinais_orb(ts, h, l, c, gate, ini_ms: int, N: int, filtro: bool,
               busca: int = 16) -> np.ndarray:
    """Rompimento da faixa de abertura: faixa = maxima/minima das N barras a
    partir de ini_ms (ms desde 00:00 UTC) de cada dia; sinal no primeiro close
    acima (compra) / abaixo (venda) da faixa nas `busca` barras seguintes ao
    fim dela. Um sinal por dia e sessao. Com filtro, rompimento contra o
    portao nao conta (a busca segue). Faixa ou busca com buraco: o dia para
    ali."""
    ts = np.asarray(ts, np.int64)
    out = np.zeros(len(ts), np.int8)
    if not len(ts):
        return out
    for d in range(int(ts[0] // DIA_MS), int(ts[-1] // DIA_MS) + 1):
        st = d * DIA_MS + ini_ms
        i0 = int(np.searchsorted(ts, st))
        if i0 + N > len(ts) or ts[i0 + N - 1] - st != (N - 1) * BAR \
                or ts[i0] != st:
            continue
        hi = max(h[i0:i0 + N])
        lo = min(l[i0:i0 + N])
        for j in range(i0 + N, min(i0 + N + busca, len(ts))):
            if ts[j] - st != (j - i0) * BAR:
                break
            lado = 1 if c[j] > hi else (-1 if c[j] < lo else 0)
            if lado and (not filtro or gate[j] == lado):
                out[j] = lado
                break
    return out


def sinais_hora(ts, gate, ini_ms: int, N: int) -> np.ndarray:
    """Controle do ORB: no fechamento da ultima barra da faixa de N barras a
    partir de ini_ms (mesma faixa e mesma exigencia de contiguidade do
    `sinais_orb`), sinal na direcao do portao 4h daquela barra; portao
    neutro = sem sinal. Um por dia, sem olhar preco."""
    ts = np.asarray(ts, np.int64)
    out = np.zeros(len(ts), np.int8)
    if not len(ts):
        return out
    for d in range(int(ts[0] // DIA_MS), int(ts[-1] // DIA_MS) + 1):
        st = d * DIA_MS + ini_ms
        i0 = int(np.searchsorted(ts, st))
        if i0 + N > len(ts) or ts[i0 + N - 1] - st != (N - 1) * BAR \
                or ts[i0] != st:
            continue
        j = i0 + N - 1
        out[j] = gate[j]
    return out


def _sinal(longo, curto) -> np.ndarray:
    return np.where(longo, 1, np.where(curto, -1, 0)).astype(np.int8)


def _filtra(s, gate) -> np.ndarray:
    return np.where(s == gate, s, 0).astype(np.int8)


FAMILIAS = {
    "pullback": ("pullback_rsi30", "pullback_rsi40", "pullback_ema21"),
    "orb": tuple(f"orb_{se}_n{N}{f}" for se in ("eu", "eua") for N in (2, 4)
                 for f in ("", "_f4h")),
    "donchian": ("donchian20", "donchian20_f4h", "donchian48",
                 "donchian48_f4h"),
    "squeeze": ("squeeze", "squeeze_f4h"),
    "vwap": ("vwap_cruza", "vwap_fade2", "vwap_fade3"),
    "pavio": ("pavio2", "pavio3"),
    "rsi_extremo": ("rsi_extremo30", "rsi_extremo20"),
    "mm_cruza": ("mm_cruza", "mm_cruza_f4h"),
    "hora": ("hora_eua_n2_f4h", "hora_eua_n4_f4h"),     # controle do orb
}
ALIAS = {f"f{i}": k for i, k in enumerate(FAMILIAS, 1)}
ORB_INI = {"eu": 7 * 3_600_000, "eua": 13 * 3_600_000 + 30 * 60_000}


def gera_sinais(ts, o, h, l, c, v, atr, gate, variantes) -> dict:
    """Sinal por barra (+1/-1/0) de cada variante pedida, so com dados <= t."""
    ts = np.asarray(ts, np.int64)
    o, h, l, c, v = (np.asarray(x, float) for x in (o, h, l, c, v))
    atr = np.asarray(atr, float)
    n = len(c)
    out = {}
    pede = set(variantes)
    cl = c.tolist()
    rsi = _arr(rsi_wilder(cl)) if pede & {
        "pullback_rsi30", "pullback_rsi40", "rsi_extremo30",
        "rsi_extremo20"} else None
    with np.errstate(invalid="ignore"):
        def rsi_volta(lo, hi):
            r0 = _ant(rsi)
            return _sinal((r0 < lo) & (rsi >= lo), (r0 > hi) & (rsi <= hi))
        if "pullback_rsi30" in pede:
            out["pullback_rsi30"] = _filtra(rsi_volta(30, 70), gate)
        if "pullback_rsi40" in pede:
            out["pullback_rsi40"] = _filtra(rsi_volta(40, 60), gate)
        if "rsi_extremo30" in pede:
            out["rsi_extremo30"] = rsi_volta(30, 70)
        if "rsi_extremo20" in pede:
            out["rsi_extremo20"] = rsi_volta(20, 80)
        if "pullback_ema21" in pede:
            e = _arr(_ema(cl, 21))
            out["pullback_ema21"] = _filtra(
                _sinal((l <= e) & (c > e), (h >= e) & (c < e)), gate)
        if pede & {"mm_cruza", "mm_cruza_f4h"}:
            dd = _arr(_ema(cl, 12)) - _arr(_ema(cl, 26))
            d0 = _ant(dd)
            s = _sinal((d0 <= 0) & (dd > 0), (d0 >= 0) & (dd < 0))
            out["mm_cruza"] = s
            out["mm_cruza_f4h"] = _filtra(s, gate)
        for N in (20, 48):
            if not pede & {f"donchian{N}", f"donchian{N}_f4h"}:
                continue
            hi = np.full(n, np.nan)
            lo = np.full(n, np.nan)
            if n > N:
                hi[N:] = _swv(h, N).max(1)[:n - N]   # h[t-N..t-1]
                lo[N:] = _swv(l, N).min(1)[:n - N]
            up, dn = c > hi, c < lo
            s = _sinal(up & ~_ant(up).astype(bool) if n else up,
                       dn & ~_ant(dn).astype(bool) if n else dn)
            out[f"donchian{N}"] = s
            out[f"donchian{N}_f4h"] = _filtra(s, gate)
        if pede & {"squeeze", "squeeze_f4h"}:
            mid = np.full(n, np.nan)
            sd = np.full(n, np.nan)
            if n >= 20:
                w = _swv(c, 20)
                mid[19:] = w.mean(1)
                sd[19:] = w.std(1)
            up, dn = mid + 2 * sd, mid - 2 * sd
            larg = (up - dn) / mid
            pr = np.full(n, np.nan)
            if n > 96:
                W = _swv(larg, 97)
                ok = ~np.isnan(W).any(1)
                pr[96:] = np.where(ok, (W[:, :96] < W[:, 96:97]).mean(1),
                                   np.nan)
            sq0 = _ant(pr) <= 0.20                     # aperto em t-1
            c0 = _ant(c)
            s = _sinal(sq0 & (c > up) & (c0 <= _ant(up)),
                       sq0 & (c < dn) & (c0 >= _ant(dn)))
            out["squeeze"] = s
            out["squeeze_f4h"] = _filtra(s, gate)
        if pede & {"vwap_cruza", "vwap_fade2", "vwap_fade3"}:
            vw = vwap_dia(ts, h, l, c, v)
            mesmo = np.r_[False, ts[1:] // DIA_MS == ts[:-1] // DIA_MS]
            c0, vw0 = _ant(c), _ant(vw)
            out["vwap_cruza"] = _filtra(_sinal(
                mesmo & (c0 <= vw0) & (c > vw), mesmo & (c0 >= vw0) & (c < vw)),
                gate)
            dist = (c - vw) / np.where(atr > 0, atr, np.nan)
            d0 = _ant(dist)
            for k in (2, 3):
                out[f"vwap_fade{k}"] = _sinal(
                    mesmo & (dist < -k) & (d0 >= -k),
                    mesmo & (dist > k) & (d0 <= k))
        rng = h - l
        pinf = np.minimum(o, c) - l
        psup = h - np.maximum(o, c)
        for k in (2, 3):
            if f"pavio{k}" in pede:
                gr = (rng > 0) & (rng >= k * atr)
                out[f"pavio{k}"] = _sinal(gr & (pinf >= 0.6 * rng),
                                          gr & (psup >= 0.6 * rng))
    for se, ini in ORB_INI.items():
        for N in (2, 4):
            for f in ("", "_f4h"):
                nm = f"orb_{se}_n{N}{f}"
                if nm in pede:
                    out[nm] = sinais_orb(ts, h, l, c, gate, ini, N, bool(f))
            nm = f"hora_{se}_n{N}_f4h"
            if nm in pede:
                out[nm] = sinais_hora(ts, gate, ini, N)
    return {k: out[k] for k in variantes}


# ------------------------------------------------------------ metricas ------
def metricas(ex, net, fim_bar, tipo) -> dict:
    """Sinais aceitos de um recorte. Somas e medias sobre os executados.
    Dias pela data (UTC) do fechamento da barra de saida; curva da soma por
    ordem de saida."""
    ns = len(ex)
    m = {"n_sinais": ns}
    x = net[ex].astype(float)
    ne = len(x)
    m["n_exec"] = ne
    m["taxa_exec"] = ne / ns if ns else NAN
    if not ne:
        return m
    m["liq_med_bps"] = x.mean()
    m["liq_total_bps"] = x.sum()
    m["pct_vencedores"] = float((x > 0).mean())
    fb = fim_bar[ex]
    dia = (fb + 1) * BAR // DIA_MS
    ud, inv = np.unique(dia, return_inverse=True)
    pd_ = np.bincount(inv, weights=x)
    top2 = np.sort(pd_)[-2:]
    m["sem_2_melhores_dias_total_bps"] = x.sum() - top2[top2 > 0].sum()
    m["pct_dias_positivos"] = float((pd_ > 0).mean())
    ordem = np.argsort(fb, kind="stable")
    cum = np.cumsum(x[ordem])
    pico = np.maximum.accumulate(np.r_[0.0, cum])[1:]
    m["queda_max_bps"] = float((pico - cum).max())
    tp = tipo[ex]
    for i, nm in enumerate(NOMES_SAIDA):
        m[f"frac_{nm}"] = float((tp == i).mean())
    return m


def resumo_placebo(ps, pc, v: float) -> dict:
    """ps, pc: soma e contagem por sorteio. Percentil da variante: % dos
    sorteios com media menor (empate conta meio)."""
    with np.errstate(invalid="ignore", divide="ignore"):
        mm = np.where(pc > 0, ps / np.where(pc > 0, pc, 1), np.nan)
    mm = mm[~np.isnan(mm)]
    if not len(mm):
        return {}
    out = {"placebo_media": float(mm.mean()),
           "placebo_p5": float(np.percentile(mm, 5)),
           "placebo_p50": float(np.percentile(mm, 50)),
           "placebo_p95": float(np.percentile(mm, 95))}
    if v == v:
        out["percentil_placebo"] = float(
            100.0 * ((mm < v).sum() + 0.5 * (mm == v).sum()) / len(mm))
    return out


# ------------------------------------------------------------ leitura -------
BLOCO_MS = 30 * DIA_MS          # leitura em blocos: o pico de RSS nao paga a
                                # lista de dicts da moeda inteira de uma vez
CAMPOS_VELA = ("ts", "open", "high", "low", "close", "volume")


def le_moeda(conn, sym: str, end_ms: int) -> dict:
    """Velas 15m < end_ms em arrays numpy, por `read_candles` em blocos."""
    from backtest.candle_store import read_candles
    r = conn.execute("SELECT MIN(ts) FROM candles WHERE symbol = ? AND "
                     "timeframe = '15m'", (sym,)).fetchone()[0]
    partes = {k: [] for k in CAMPOS_VELA}
    a = r if r is not None else end_ms
    while a < end_ms:
        b = min(a + BLOCO_MS, end_ms)
        cn = read_candles(conn, sym, "15m", start_ms=a, end_ms=b - 1)
        for k in CAMPOS_VELA:
            partes[k].append(np.array([x[k] for x in cn],
                                      np.int64 if k == "ts" else float))
        del cn
        a = b
    return {k: (np.concatenate(v) if v else
                np.zeros(0, np.int64 if k == "ts" else float))
            for k, v in partes.items()}


# ------------------------------------------------------------ por moeda -----
def prepara_moeda(cols: dict, fx: dict) -> dict:
    """O que nao depende da variante: ATR15, periodo e sessao pelo
    fechamento de t, amostra elegivel, portao 4h, pools do placebo."""
    ts = cols["ts"]
    o, h, l, c = (cols[k] for k in ("open", "high", "low", "close"))
    n = len(c)
    atr = np.asarray(wilder_atr(ts.tolist(), h, l, c, BAR), float)
    run = np.frombuffer(corrida(ts.tolist(), BAR), np.int32).copy()
    fecha = ts + BAR
    per = np.full(n, -1, np.int8)
    for pi, p in enumerate(PERIODOS):
        a, b = fx[p]
        per[(fecha >= a) & (fecha < b)] = pi
    with np.errstate(invalid="ignore"):
        valid = (run >= JMAX) & (atr > 0)
    elig = valid & (np.arange(n) >= WARMUP) & (per >= 0)
    hora = (fecha // 3_600_000 % 24).astype(np.int64)
    ses_h = np.array([NOMES_SES.index(sessao(x * 3_600_000))
                      for x in range(24)], np.int8)
    qatr = quintis_atr(atr, c, elig, per)
    return {"atr": atr, "per": per, "valid": valid, "elig": elig,
            "ses": ses_h[hora], "gate": portao_4h(ts, o, h, l, c),
            "tbar": (ts // BAR).astype(np.int32), "qatr": qatr,
            "pools": [np.flatnonzero(elig & (per == pi))
                      for pi in range(len(PERIODOS))],
            "pools_q": [[np.flatnonzero(elig & (per == pi) & (qatr == qi))
                         for qi in range(NQ)]
                        for pi in range(len(PERIODOS))],
            "buracos": int((np.diff(ts) != BAR).sum())}


def quintis_atr(atr, c, elig, per) -> np.ndarray:
    """Quintil (0..NQ-1) do ATR15 relativo (ATR15 / close na barra t), com
    os cortes calculados sobre as barras elegiveis da moeda em cada periodo.
    -1 fora da amostra."""
    rel = np.asarray(atr, float) / np.asarray(c, float)
    q = np.full(len(rel), -1, np.int8)
    for pi in range(len(PERIODOS)):
        m = elig & (per == pi)
        if not m.any():
            continue
        cortes = np.quantile(rel[m], np.arange(1, NQ) / NQ)
        q[m] = np.searchsorted(cortes, rel[m], side="right")
    return q


def sorteia(pools_p: list, cmax_q, rng, sorteios: int) -> list:
    """Indices de barra do placebo de UM (periodo, direcao): para cada
    quintil de ATR15, matriz (sorteios, cmax_q[qi]) sorteada com reposicao
    so do pool daquele quintil (None se nenhum sinal caiu nele). Cada
    celula usa o prefixo do tamanho dela."""
    out = []
    for qi in range(NQ):
        k = int(cmax_q[qi])
        pool = pools_p[qi]
        if not k or not len(pool):
            out.append(None)
            continue
        out.append(pool[rng.integers(0, len(pool), size=(sorteios, k))])
    return out


def mede_familia(cols: dict, pre: dict, variantes, slip: float, rng,
                 sorteios: int, PS, PC, REC, mi: int) -> dict:
    """Uma moeda, as variantes de uma familia: tabela de resultados, sinais,
    trava, registros dos aceitos (REC[v][ci] recebe dicts de arrays) e
    placebo (PS/PC[v][ci, per, sorteio] +=). Devolve sinais elegiveis e
    descartados por variante."""
    o, h, l, c, v = (cols[k] for k in ("open", "high", "low", "close",
                                        "volume"))
    n = len(c)
    atr, per, ses, elig = pre["atr"], pre["per"], pre["ses"], pre["elig"]
    tbar, pools_q, qatr = pre["tbar"], pre["pools_q"], pre["qatr"]
    tab = {d: tabela_lado(o, h, l, c, atr, pre["valid"], d, slip)
           for d in (1, -1)}
    sig = gera_sinais(cols["ts"], o, h, l, c, v, atr, pre["gate"], variantes)
    idx = np.arange(n, dtype=np.int32)
    info = {}
    for vn in variantes:
        s = sig.pop(vn)
        bruto = s != 0
        S = np.flatnonzero(bruto & elig)
        D = s[S]
        info[vn] = (len(S), int((bruto & ~elig).sum()))
        lc_all = D > 0
        # sinais aceitos por celula x periodo x direcao (0 = compra) x quintil
        cont = np.zeros((NC, len(PERIODOS), 2, NQ), np.int64)
        for ci in range(NC):
            fim_c = idx + np.where(tab[1][0], tab[1][2][ci], 1)
            fim_v = idx + np.where(tab[-1][0], tab[-1][2][ci], 1)
            keep = trava(S, D, fim_c, fim_v)
            t = S[keep]
            lc = lc_all[keep]
            exa = np.where(lc, tab[1][0][t], tab[-1][0][t])
            REC[vn][ci].append({
                "moeda": np.full(len(t), mi, np.int8), "tbar": tbar[t],
                "dir": np.where(lc, 1, -1).astype(np.int8), "per": per[t],
                "ses": ses[t], "ex": exa,
                "net": np.where(lc, tab[1][1][ci][t], tab[-1][1][ci][t]),
                "jx": np.where(exa, np.where(lc, tab[1][2][ci][t],
                                             tab[-1][2][ci][t]), 1
                               ).astype(np.int8),
                "tipo": np.where(exa, np.where(lc, tab[1][3][ci][t],
                                               tab[-1][3][ci][t]), -1
                                 ).astype(np.int8)})
            np.add.at(cont[ci], (per[t], np.where(lc, 0, 1), qatr[t]), 1)
        # placebo: mesmos sinais aceitos por (periodo, direcao, quintil de
        # ATR15), barras sorteadas da mesma moeda, periodo e quintil, mesma
        # celula, sem trava
        for pi in range(len(PERIODOS)):
            for di, dd in ((0, 1), (1, -1)):
                Rq = sorteia(pools_q[pi], cont[:, pi, di].max(0), rng,
                             sorteios)
                netd = tab[dd][1]
                for qi, R in enumerate(Rq):
                    if R is None:
                        continue
                    for ci in range(NC):
                        k = int(cont[ci, pi, di, qi])
                        if not k:
                            continue
                        vals = netd[ci][R[:, :k]]
                        ok = ~np.isnan(vals)
                        PS[vn][ci, pi] += np.where(ok, vals, 0).sum(1)
                        PC[vn][ci, pi] += ok.sum(1)
                del Rq
    return info


# ------------------------------------------------------------ main ----------
def _variantes(fams) -> list:
    out = []
    for f in fams:
        k = ALIAS.get(f.lower(), f.lower())
        if k not in FAMILIAS:
            raise SystemExit(f"[intraday_grade] familia '{f}' desconhecida: "
                             f"{' '.join(FAMILIAS)} (ou f1..f{len(FAMILIAS)})")
        out.extend(x for x in FAMILIAS[k] if x not in out)
    return out


def _dump_alvo(txt: str):
    try:
        vn, s, a, T = txt.split(":")
        cel = (float(s), None if a.lower() in ("sem", "none", "0") else
               float(a), int(T))
    except ValueError:
        raise argparse.ArgumentTypeError(
            f"--dump '{txt}': VARIANTE:stop:alvo:T (alvo 'sem' = sem alvo)")
    return vn, cel


def parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(description="Fase 2 intraday: grade de "
                                 "setups em 15m (sandbox)")
    ap.add_argument("--store", required=True)
    ap.add_argument("--symbols", nargs="+", default=list(SIMBOLOS))
    ap.add_argument("--end", default=None,
                    help="exclusivo, UTC; default = ultima vela do store")
    ap.add_argument("--familias", nargs="+", default=list(FAMILIAS),
                    help=f"{' '.join(FAMILIAS)} (ou f1..f{len(FAMILIAS)}); "
                         "default todas")
    ap.add_argument("--tempos", nargs="+", type=int, default=list(TEMPOS),
                    help="barras depois da execucao (saida por tempo); "
                         "default %(default)s")
    ap.add_argument("--sorteios", type=int, default=SORTEIOS)
    ap.add_argument("--slip-stop", type=float, default=SLIP_STOP,
                    help="bps de slippage do stop a mercado; default "
                         "%(default)g")
    ap.add_argument("--semente", type=int, default=SEMENTE)
    ap.add_argument("--dump", action="append", type=_dump_alvo, default=[],
                    help="VARIANTE:stop:alvo:T (alvo 'sem' = sem alvo); pode "
                         "repetir")
    ap.add_argument("--logs", default=str(ROOT / "logs"))
    ap.add_argument("--sem-guarda-relogio", action="store_true")
    add_teto_rss(ap)
    return ap


def _f(x, nd=1) -> str:
    return "-" if x is None or x != x else f"{x:+.{nd}f}"


def _junta(lst: list) -> dict:
    if not lst:
        return {}
    R = {k: np.concatenate([d[k] for d in lst]) for k in lst[0]}
    R["fim_bar"] = R["tbar"].astype(np.int64) + R["jx"]
    return R


def _recortes(ok: list) -> list:
    """(moeda, i, direcao, lado, sessao, i): agregado; por moeda; moeda x
    direcao (com TODAS); por sessao de entrada."""
    out = [("TODAS", None, "AMBAS", None, "TODAS", None)]
    out += [(sy, mi, "AMBAS", None, "TODAS", None) for mi, sy in
            enumerate(ok)]
    for mo, mi in [("TODAS", None)] + [(sy, i) for i, sy in enumerate(ok)]:
        for dn, dv in (("compra", 1), ("venda", -1)):
            out.append((mo, mi, dn, dv, "TODAS", None))
    out += [("TODAS", None, "AMBAS", None, se, si) for si, se in
            enumerate(NOMES_SES)]
    return out


def custo_saida(tipo: int, slip: float) -> float:
    """Custo total do trade (bps) pelo motivo da saida; o mesmo de
    `tabela_lado`: entrada MAKER + (alvo MAKER | stop TAKER + slip | tempo
    TAKER)."""
    return MAKER_BPS + (MAKER_BPS if tipo == ALVO else
                        TAKER_BPS + slip if tipo == STOP else TAKER_BPS)


def grava_dump(path: Path, R: dict, ok: list, vn: str = "",
               slip: float = SLIP_STOP) -> int:
    """Um sinal aceito por linha. Horarios em UTC: sinal = fechamento da
    barra t; execucao = abertura da barra t+1 (a ordem limite so vale nela;
    o instante exato dentro da barra e desconhecido); saida = fechamento da
    barra de saida. bruto = liquido + custo da saida."""
    ordem = np.argsort(R["tbar"], kind="stable")
    with path.open("w", newline="") as fo:
        wt = csv.writer(fo)
        wt.writerow(["variante", "moeda", "sinal_fecha_utc", "mes",
                     "direcao", "periodo", "sessao_entrada", "executou",
                     "exec_barra_abre_utc", "saida", "saida_fecha_utc",
                     "barras_apos_sinal", "bruto_bps", "liq_bps"])
        for k in ordem:
            ex = bool(R["ex"][k])
            t = int(R["tbar"][k])
            sinal = _iso(int((t + 1) * BAR))
            net = float(R["net"][k])
            wt.writerow([
                vn, ok[R["moeda"][k]], sinal, sinal[:7],
                "compra" if R["dir"][k] > 0 else "venda",
                PERIODOS[R["per"][k]], NOMES_SES[R["ses"][k]], int(ex),
                sinal if ex else "",
                NOMES_SAIDA[R["tipo"][k]] if ex else "",
                _iso(int((int(R["fim_bar"][k]) + 1) * BAR)) if ex else "",
                int(R["jx"][k]) if ex else "",
                f"{net + custo_saida(int(R['tipo'][k]), slip):.4f}"
                if ex else "",
                f"{net:.4f}" if ex else ""])
    return len(ordem)


def main(argv=None) -> int:
    args = parser().parse_args(argv)
    define_teto_rss(args.teto_rss)
    if args.sorteios <= 0:
        raise SystemExit("[intraday_grade] --sorteios exige > 0")
    if not Path(args.store).is_file():
        raise SystemExit(f"[intraday_grade] store inexistente: {args.store}")
    configura_tempos(args.tempos)
    variantes = _variantes(args.familias)
    dump_ci = []
    for vn, cel in args.dump:
        if vn not in variantes:
            raise SystemExit(f"[intraday_grade] --dump: variante '{vn}' fora "
                             "das familias pedidas")
        if cel not in CELULAS:
            raise SystemExit(f"[intraday_grade] --dump: celula "
                             f"{nome_celula(cel)} fora da grade (--tempos "
                             f"{' '.join(map(str, TEMPOS))})")
        dump_ci.append((vn, CELULAS.index(cel)))
    if not args.sem_guarda_relogio:
        _guarda_relogio()
    syms = list(args.symbols)
    if args.end:
        end_ms = _ms(args.end)
    else:
        from backtest.candle_store import connect
        cx = connect(args.store)
        q = ("SELECT MAX(ts) FROM candles WHERE timeframe = '15m' AND symbol "
             f"IN ({','.join('?' * len(syms))})")
        mx = cx.execute(q, syms).fetchone()[0]
        cx.close()
        if mx is None:
            raise SystemExit("[intraday_grade] nenhuma vela 15m no store para "
                             f"{' '.join(syms)}")
        end_ms = mx + BAR              # a ultima vela entra (ts < end)
    fx = faixas(end_ms)
    stamp = f"{datetime.now(timezone.utc):%Y%m%d_%H%M%S}"
    logs = Path(args.logs)
    logs.mkdir(parents=True, exist_ok=True)
    log = _Log(logs / f"intraday_grade_{stamp}.log")
    t0 = time.monotonic()
    log(f"[intraday_grade] Fase 2 intraday: grade de setups 15m | "
        f"{' '.join(syms)} | H1 {H1[0]}..{H1[1]}, H2 {H2[0]}..{H2[1]}, NOVO "
        f"{NOVO_INI}.. (velas < {_iso(end_ms)}; periodo pelo fechamento da "
        f"barra do sinal) | {len(variantes)} variantes x {NC} celulas "
        f"(stop {STOPS} x alvo "
        f"{tuple('sem' if a is None else a for a in ALVOS)} x T {TEMPOS}) | "
        f"maker {MAKER_BPS:g} taker {TAKER_BPS:g} slip-stop "
        f"{args.slip_stop:g} bps | placebo {args.sorteios} sorteios, semente "
        f"{args.semente} | warmup {WARMUP} barras | teto RSS "
        f"{teto_rss():.0f} MiB")

    def confere_rss(onde: str):
        rss = _rss_mib()
        if rss > teto_rss():
            raise MemoryError(f"RSS {rss:.0f} MiB > teto {teto_rss():.0f} "
                              f"apos {onde}; PARANDO.")
        return rss

    # ---------------------------------------------------------- leitura ----
    conn = conecta_com_teto(args.store, end_ms)
    ok, sem, COLS, PRE = [], [], [], []
    try:
        for sy in syms:
            cols = le_moeda(conn, sy, end_ms)
            if not len(cols["ts"]):
                sem.append(sy)
                log(f"  {sy}: sem velas 15m")
                continue
            pre = prepara_moeda(cols, fx)
            ok.append(sy)
            COLS.append(cols)
            PRE.append(pre)
            g, el = pre["gate"], pre["elig"]
            ts = cols["ts"]
            log(f"  {sy}: {len(ts)} velas {_iso(int(ts[0]))}.."
                f"{_iso(int(ts[-1]))} | buracos {pre['buracos']} | barras "
                "elegiveis " + " ".join(
                    f"{p} {len(pre['pools'][i])}" for i, p in
                    enumerate(PERIODOS)) +
                f" | portao 4h nas elegiveis: compra {int((g[el] == 1).sum())}"
                f" nada {int((g[el] == 0).sum())} venda "
                f"{int((g[el] == -1).sum())} | RSS "
                f"{confere_rss(sy):.0f} MiB")
    finally:
        conn.close()

    # ------------------------------------------------- familia a familia ----
    rng = np.random.default_rng(args.semente)
    NP = len(PERIODOS)
    p_csv = logs / f"intraday_grade_resumo_{stamp}.csv"
    n_csv = [0]
    fh = p_csv.open("w", newline="")
    w = csv.writer(fh)
    w.writerow(["variante", "stop", "alvo", "T", "periodo", "moeda", "direcao",
                "sessao", "metrica", "valor"])

    def wr(vn, ci, p, mo, di, se, met: dict):
        s, a, T = CELULAS[ci]
        for k, x in met.items():
            if isinstance(x, float):
                x = "" if x != x else f"{x:.4f}"
            w.writerow([vn, f"{s:g}", "sem" if a is None else f"{a:g}", T, p,
                        mo, di, se, k, x])
            n_csv[0] += 1

    recortes = _recortes(ok)
    dumps = dict(((vn, ci), None) for vn, ci in dump_ci)
    positivas = {}
    ordem_log = ("TODOS",) + PERIODOS
    log(f"\n===== GRADE: por variante, {NC} celulas (liq = bps liquidos medios "
        "por trade executado; pct = percentil da variante no placebo casado; "
        "sinais = aceitos pela trava) =====")
    log("  stop:alvo:T | sinais exec taxa | liq TODOS H1 H2 NOVO | pct "
        "TODOS H1 H2 NOVO | placebo TODOS media [p5 p95]")
    for fam, vfam in FAMILIAS.items():
        vfam = [x for x in vfam if x in variantes]
        if not vfam:
            continue
        tf = time.monotonic()
        PS = {vn: np.zeros((NC, NP, args.sorteios)) for vn in vfam}
        PC = {vn: np.zeros((NC, NP, args.sorteios), np.int64) for vn in vfam}
        REC = {vn: [[] for _ in range(NC)] for vn in vfam}
        cont = {}
        for mi, sy in enumerate(ok):
            cont[sy] = mede_familia(COLS[mi], PRE[mi], vfam, args.slip_stop,
                                    rng, args.sorteios, PS, PC, REC, mi)
            confere_rss(f"{fam} {sy}")
        log(f"\n  ===== familia {fam}: sinais elegiveis (fora da amostra: "
            f"fora dos periodos, warmup, buraco ou fim da serie) | "
            f"{time.monotonic() - tf:.0f} s | RSS "
            f"{_rss_mib():.0f} MiB")
        for sy in ok:
            log(f"    {sy}: " + " ".join(
                f"{vn} {cont[sy][vn][0]}({cont[sy][vn][1]})" for vn in vfam))
        for vn in vfam:
            log(f"\n  --- {vn}")
            npos = 0
            for ci in range(NC):
                R = _junta(REC[vn][ci])
                REC[vn][ci] = None
                if not R:
                    continue
                ps_all = np.concatenate([PS[vn][ci], PS[vn][ci].sum(0)[None]])
                pc_all = np.concatenate([PC[vn][ci], PC[vn][ci].sum(0)[None]])
                linha = {}
                for pi, pn in enumerate(NOMES_PER):
                    mp = (R["per"] == pi) if pi < PER_TODOS else \
                        np.ones(len(R["per"]), bool)
                    for mo, mi, dn, dv, se, si in recortes:
                        mk = mp.copy()
                        if mi is not None:
                            mk &= R["moeda"] == mi
                        if dv is not None:
                            mk &= R["dir"] == dv
                        if si is not None:
                            mk &= R["ses"] == si
                        if not mk.any():
                            continue
                        met = metricas(R["ex"][mk], R["net"][mk],
                                       R["fim_bar"][mk], R["tipo"][mk])
                        if mi is None and dv is None and si is None:
                            met.update(resumo_placebo(
                                ps_all[pi], pc_all[pi],
                                met.get("liq_med_bps", NAN)))
                            linha[pn] = met
                        wr(vn, ci, pn, mo, dn, se, met)
                tt = linha.get("TODOS", {})
                g = [linha.get(p, {}).get("liq_med_bps", NAN)
                     for p in ordem_log]
                pc_ = [linha.get(p, {}).get("percentil_placebo", NAN)
                       for p in ordem_log]
                if all(x == x and x > 0 for x in g[1:]):
                    npos += 1
                log(f"  {nome_celula(CELULAS[ci]):>11} | "
                    f"{tt.get('n_sinais', 0):>6} {tt.get('n_exec', 0):>6} "
                    f"{tt.get('taxa_exec', NAN):.3f} | "
                    + " ".join(f"{_f(x):>7}" for x in g) + " | "
                    + " ".join(f"{'-':>5}" if x != x else f"{x:>5.1f}"
                               for x in pc_)
                    + f" | {_f(tt.get('placebo_media', NAN))} "
                    f"[{_f(tt.get('placebo_p5', NAN))} "
                    f"{_f(tt.get('placebo_p95', NAN))}]")
                if (vn, ci) in dumps:
                    s_, a_, T_ = CELULAS[ci]
                    tag = f"{vn}_{s_:g}_{'sem' if a_ is None else f'{a_:g}'}" \
                          f"_{T_}"
                    pd_ = logs / f"intraday_grade_trades_{tag}_{stamp}.csv"
                    dumps[(vn, ci)] = (pd_, grava_dump(pd_, R, ok, vn,
                                                       args.slip_stop))
                del R
            positivas[vn] = npos
        del PS, PC, REC
        confere_rss(f"relatorio {fam}")
    fh.close()
    log("\n===== CELULAS POSITIVAS NOS TRES PERIODOS AO MESMO TEMPO (liq medio "
        "> 0 em H1, H2 e NOVO), por variante =====")
    for vn in variantes:
        log(f"  {vn:>18}: {positivas.get(vn, 0):>2} / {NC}")
    for (vn, ci), r in dumps.items():
        log(f"  dump {vn} {nome_celula(CELULAS[ci])}: " +
            ("sem sinais" if r is None else f"{r[0]} ({r[1]} sinais aceitos)"))
    log(f"\n  CSV resumo: {p_csv} ({n_csv[0]} linhas) | sem velas: "
        f"{' '.join(sem) or 'nenhum'} | RSS de pico {_rss_mib():.0f} MiB "
        f"(teto {teto_rss():.0f}) | {time.monotonic() - t0:.0f} s")
    log("caveat: so sandbox, sem veredito. Execucao a limite simulada por OHLC "
        "(low < preco na compra, high > preco na venda, estrito; fila e livro "
        "desconhecidos: a taxa real de execucao e <= a medida); stop no pior "
        "caso na barra da execucao; sem funding. Placebo casa moeda, periodo, "
        "direcao e quintil de ATR15 relativo, e NAO casa sessao; sem trava de "
        f"sobreposicao, sorteio com reposicao, indices comuns as {NC} celulas. "
        "Indicadores atravessam buracos do store sem reiniciar. "
        f"{len(variantes)} variantes x {NC} celulas = {len(variantes) * NC} "
        f"celulas: o melhor de {len(variantes) * NC} e ruido ate prova em "
        "contrario.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
