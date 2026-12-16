# backtest/espaco_custo.py — Setup Atirador (SANDBOX, camada 2) — FASE 0 da
# frente intraday: ESPACO CONTRA CUSTO. Briefing de 16/12/2026.
#
# PERGUNTA: o movimento tipico em 15m deixa espaco depois do custo, e quanto
# custa (em selecao adversa) entrar a limite em vez de a mercado? O instrumento
# NAO procura setup e NAO da veredito: so mede e decompoe.
#
# INSTANTE DE DECISAO = FECHAMENTO da barra t (a OKX carimba pela abertura).
# Tudo o que e "conhecido em t" le so indices <= t (close, ATR14, range).
#
# A. ESCALA (bps sobre close(t)), h em HS barras: |close(t+h) - close(t)|
#    (mediana e p75); MFE/MAE de compra e de venda pelo high/low de t+1..t+h
#    (medianas; MFE compra = max high - close, MAE compra = close - min low,
#    venda espelhada); range (high - low) e ATR14 de Wilder da barra t
#    (medianas).
# B. ESPACO CONTRA CUSTO: razao mediana |move| / IDA_VOLTA_LIMITE e
#    |move| / (MAKER + TAKER + --slip-stop), por h. So a razao, sem limiar.
# C. EXECUCAO A LIMITE SEM SINAL: em cada t, ordem de COMPRA abaixo e de VENDA
#    acima do close(t), distancia d em DS, validade K em KS (barras t+1..t+K).
#    Executa so se low < preco (compra) / high > preco (venda), ESTRITO;
#    preco de execucao = preco da ordem. Retorno do preco da ordem ate
#    close(j + h), j = barra da execucao (o h conta do fechamento de j),
#    contra a entrada a mercado no close(t) ate close(t + h) nas MESMAS barras
#    t. Diferenca (limite - mercado) bruta e liquida da taxa de ENTRADA
#    (limite paga MAKER, mercado paga TAKER; a saida e a mesma nos dois e sai
#    da conta). Na parte C a estatistica e a MEDIA (expectativa), nao a
#    mediana: e o que soma no resultado.
# D. Tudo por moeda x periodo (H1, H2, NOVO) x sessao UTC da barra t (pela
#    hora de abertura: Asia 00-08, Europa 08-13, EUA 13-21, Noite 21-24); C
#    tambem por direcao. Agregado (TODAS / todas) depois. Uma linha por mes de
#    |move| h=4.
#
# AMOSTRA: barra t entra em A e C so se as FOLGA = max(KS) + max(HS) barras
# seguintes sao contiguas (passo constante = barra do tf) e anteriores a
# --end; a mesma amostra para todo h e K. ATR14 reinicia apos buraco
# (semente = media dos 14 primeiros TR); d em ATR exige ATR definido.
# Buraco nao para a rodada: contado por moeda e periodo.
#
# PERIODOS: H1 e H2 de `kis_saida` (datas inclusivas) e NOVO de NOVO_INI ate
# --end, por ts de abertura da barra t. Barra fora deles nao entra.
#
# CSV longo: moeda, periodo, sessao, direcao, bloco, h, d, K, metrica, valor.
# bloco A/B/C; MES (periodo = AAAA-MM); BURACO (metrica buracos /
# barras_faltando). Agregados com moeda TODAS e/ou sessao todas.
#
# Uso (VM): python -m backtest.espaco_custo --store <candles_v9.db> --tf 15m
from __future__ import annotations

import argparse
import csv
import math
import re
import sys
import time
from array import array
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from backtest.aio_graduado import _Log                               # noqa: E402
from backtest.kis_saida import (H1, H2, _guarda_relogio, _iso, _ms,  # noqa: E402
                                conecta_com_teto)
from backtest.kis_trail import (_rss_mib, add_teto_rss,             # noqa: E402
                                define_teto_rss, teto_rss)

# ----------------------------------------------------------- custos ---------
MAKER_BPS = 2.0     # OKX conta regular, perps USDT, ordem LIMITE (maker), por perna
TAKER_BPS = 5.0     # OKX conta regular, perps USDT, ordem a MERCADO (taker), por perna
IDA_VOLTA_LIMITE = 2 * MAKER_BPS   # entrada e saida a limite = 4 bps
# entrada a limite + saida no stop a mercado = MAKER + TAKER + --slip-stop

# ----------------------------------------------------------- parametros -----
HS = (1, 2, 4, 8, 16)                       # horizontes, em barras do tf
KS = (1, 2, 4)                              # validade da ordem, em barras
DS = (("0bps", "bps", 0.0), ("5bps", "bps", 5.0), ("10bps", "bps", 10.0),
      ("0.25atr", "atr", 0.25), ("0.5atr", "atr", 0.5))
ATR_N = 14
FOLGA = max(KS) + max(HS)                   # barras a frente exigidas
SESSOES = (("asia", 0, 8), ("europa", 8, 13), ("eua", 13, 21),
           ("noite", 21, 24))
NOMES_SES = tuple(s[0] for s in SESSOES)
PERIODOS = ("H1", "H2", "NOVO")
NOVO_INI = "2026-08-31"
LADOS = ((1, "compra"), (-1, "venda"))
SIMBOLOS = ("BTCUSDT", "ETHUSDT", "SOLUSDT", "XRPUSDT", "DOGEUSDT")
DIA_MS = 86_400_000
NAN = math.nan
# metricas cruas da parte A (por barra t); h = 0 nas que nao dependem de h
M_MOVE, M_ALTA, M_QUEDA = "move", "alta", "queda"


# ------------------------------------------------------------ tempo ---------
def bar_ms_de(tf: str) -> int:
    m = re.fullmatch(r"(\d+)([mhdHD])", tf.strip())
    if not m or int(m.group(1)) <= 0:
        raise ValueError(f"tf '{tf}': use <n>m, <n>h ou <n>d")
    return int(m.group(1)) * {"m": 60_000, "h": 3_600_000,
                              "d": DIA_MS}[m.group(2).lower()]


def sessao(ts: int) -> str:
    hora = ts // 3_600_000 % 24
    for nome, a, b in SESSOES:
        if a <= hora < b:
            return nome
    raise AssertionError(hora)


def faixas(end_ms: int) -> dict:
    """[ini, fim) em ms por periodo; H1/H2 com as datas inclusivas."""
    return {"H1": (_ms(H1[0]), _ms(H1[1]) + DIA_MS),
            "H2": (_ms(H2[0]), _ms(H2[1]) + DIA_MS),
            "NOVO": (_ms(NOVO_INI), end_ms)}


def periodo(ts: int, fx: dict):
    for p in PERIODOS:
        a, b = fx[p]
        if a <= ts < b:
            return p
    return None


def mes(ts: int) -> str:
    return datetime.fromtimestamp(ts / 1000, timezone.utc).strftime("%Y-%m")


# ------------------------------------------------------------ series --------
def corrida(ts, bar_ms: int) -> array:
    """corrida[i] = quantas barras seguintes a i sao contiguas (passo bar_ms)."""
    n = len(ts)
    out = array("i", [0]) * n
    for i in range(n - 2, -1, -1):
        out[i] = out[i + 1] + 1 if ts[i + 1] - ts[i] == bar_ms else 0
    return out


def wilder_atr(ts, h, l, c, bar_ms: int, n: int = ATR_N) -> array:
    """ATR de Wilder por barra, so com dados <= i. Semente = media dos n
    primeiros TR depois de um inicio (comeco da serie ou buraco); depois
    ATR = (ATR_ant x (n-1) + TR) / n. NAN ate a semente."""
    out = array("d", [NAN]) * len(c)
    trs, atr = [], NAN
    for i in range(len(c)):
        if i == 0 or ts[i] - ts[i - 1] != bar_ms:
            trs, atr = [], NAN                  # reinicia (inicio ou buraco)
            continue
        tr = max(h[i] - l[i], abs(h[i] - c[i - 1]), abs(l[i] - c[i - 1]))
        if atr != atr:
            trs.append(tr)
            if len(trs) == n:
                atr = sum(trs) / n
        else:
            atr = (atr * (n - 1) + tr) / n
        out[i] = atr
    return out


def preco_ordem(c, atr, t: int, lado: int, d: tuple) -> float:
    """Preco da ordem limite colocada no fechamento de t: compra (lado +1)
    ABAIXO e venda (lado -1) ACIMA do close(t), por d = (nome, 'bps'|'atr',
    x). So le c[t] e atr[t]. NAN se d em ATR e o ATR nao existe."""
    _, tipo, x = d
    if tipo == "bps":
        return c[t] * (1 - lado * x / 1e4)
    a = atr[t]
    return c[t] - lado * x * a if a == a else NAN


def primeira_execucao(h, l, t: int, preco: float, lado: int, kmax: int) -> int:
    """Deslocamento k (1..kmax) da primeira barra t+k que executa a ordem, 0
    se nenhuma. Regra CONSERVADORA: compra so se low < preco, venda so se
    high > preco (encostar nao executa)."""
    for k in range(1, kmax + 1):
        if (l[t + k] < preco) if lado > 0 else (h[t + k] > preco):
            return k
    return 0


def ret_bps(entrada: float, saida: float, lado: int) -> float:
    return lado * (saida - entrada) / entrada * 1e4


# ------------------------------------------------------------ medicao -------
def novo_c() -> list:
    """[n_elegiveis, n_executadas, soma ret limite por h, soma ret mercado
    por h]."""
    return [0, 0, [0.0] * len(HS), [0.0] * len(HS)]


def mede_moeda(ts, h, l, c, bar_ms: int, fx: dict) -> dict:
    """Mede uma moeda. A: valores crus por (periodo, sessao, metrica, h) em
    array('f'). C: acumuladores por (periodo, sessao, lado, d, K). Buracos
    por periodo. MES: |move| h=4 por mes."""
    n = len(c)
    run = corrida(ts, bar_ms)
    atr = wilder_atr(ts, h, l, c, bar_ms)
    A, C, MES = {}, {}, {}
    bur = {}
    fora = 0
    for i in range(n - 1):
        dt = ts[i + 1] - ts[i]
        if dt != bar_ms:
            p = periodo(ts[i], fx) or "fora"
            b = bur.setdefault(p, [0, 0])
            b[0] += 1
            b[1] += max(0, dt // bar_ms - 1)
    i4 = HS.index(4) if 4 in HS else None
    for t in range(n):
        p = periodo(ts[t], fx)
        if p is None:
            continue
        if run[t] < FOLGA:
            fora += 1
            continue
        s = sessao(ts[t])
        ct = c[t]

        def put(m, hh, v):
            k = (p, s, m, hh)
            a = A.get(k)
            if a is None:
                a = A[k] = array("f")
            a.append(v)

        # --- A: conhecido em t (range, ATR) e o que vem depois de t
        put("range", 0, (h[t] - l[t]) / ct * 1e4)
        if atr[t] == atr[t]:
            put("atr", 0, atr[t] / ct * 1e4)
        mx, mn = -math.inf, math.inf
        k0 = 0
        for hi, hh in enumerate(HS):
            for k in range(k0 + 1, hh + 1):
                if h[t + k] > mx:
                    mx = h[t + k]
                if l[t + k] < mn:
                    mn = l[t + k]
            k0 = hh
            mv = abs(c[t + hh] - ct) / ct * 1e4
            put(M_MOVE, hh, mv)
            put(M_ALTA, hh, (mx - ct) / ct * 1e4)
            put(M_QUEDA, hh, (ct - mn) / ct * 1e4)
            if hi == i4:
                MES.setdefault(mes(ts[t]), array("f")).append(mv)
        # --- C: ordem limite sem sinal
        kmax = max(KS)
        for lado, nl in LADOS:
            mkt = [ret_bps(ct, c[t + hh], lado) for hh in HS]
            for d in DS:
                po = preco_ordem(c, atr, t, lado, d)
                if po != po:
                    continue
                off = primeira_execucao(h, l, t, po, lado, kmax)
                lim = ([ret_bps(po, c[t + off + hh], lado) for hh in HS]
                       if off else None)
                for K in KS:
                    key = (p, s, nl, d[0], K)
                    acc = C.get(key)
                    if acc is None:
                        acc = C[key] = novo_c()
                    acc[0] += 1
                    if off and off <= K:
                        acc[1] += 1
                        sl, sm = acc[2], acc[3]
                        for j in range(len(HS)):
                            sl[j] += lim[j]
                            sm[j] += mkt[j]
    return {"A": A, "C": C, "MES": MES, "bur": bur, "fora": fora}


# ------------------------------------------------------------ estatistica ---
def quantil(xs, q: float) -> float:
    """Quantil com interpolacao linear (como numpy default). NAN se vazio."""
    v = sorted(xs)
    if not v:
        return NAN
    x = (len(v) - 1) * q
    a = int(x)
    b = min(a + 1, len(v) - 1)
    return v[a] + (v[b] - v[a]) * (x - a)


def junta_a(R: dict, syms, pers, sess, m: str, hh: int) -> array:
    out = array("f")
    for sy in syms:
        A = R[sy]["A"]
        for p in pers:
            for s in sess:
                a = A.get((p, s, m, hh))
                if a is not None:
                    out.extend(a)
    return out


def soma_c(R: dict, syms, pers, sess, nl: str, dn: str, K: int) -> list:
    tot = novo_c()
    for sy in syms:
        C = R[sy]["C"]
        for p in pers:
            for s in sess:
                a = C.get((p, s, nl, dn, K))
                if a is None:
                    continue
                tot[0] += a[0]
                tot[1] += a[1]
                for j in range(len(HS)):
                    tot[2][j] += a[2][j]
                    tot[3][j] += a[3][j]
    return tot


def _fmt(x, nd=1) -> str:
    return "-" if x is None or x != x else f"{x:.{nd}f}"


# ------------------------------------------------------------ leitura -------
def le_moeda(conn, sym: str, tf: str, end_ms: int):
    """Velas < end_ms em arrays de float; a lista de dicts e liberada aqui."""
    from backtest.candle_store import read_candles
    cn = read_candles(conn, sym, tf, start_ms=None, end_ms=end_ms - 1)
    ts = array("q", (x["ts"] for x in cn))
    o = array("d", (x["open"] for x in cn))
    h = array("d", (x["high"] for x in cn))
    l = array("d", (x["low"] for x in cn))
    c = array("d", (x["close"] for x in cn))
    del cn
    return ts, o, h, l, c


# ------------------------------------------------------------ saida ---------
def blocos(syms: list, ativos: tuple):
    """Ordem das linhas: por moeda primeiro, agregado (TODAS) depois; dentro,
    periodo e sessao (sessoes antes, 'todas' depois)."""
    for sy in list(syms) + ["TODAS"]:
        ss = syms if sy == "TODAS" else [sy]
        for p in ativos:
            for s in list(NOMES_SES) + ["todas"]:
                yield sy, ss, p, s, (NOMES_SES if s == "todas" else (s,))


def relatorio(R: dict, syms: list, ativos: tuple, slip: float, log, wr):
    custo_stop = MAKER_BPS + TAKER_BPS + slip
    log("\n===== A/B. ESCALA E ESPACO CONTRA CUSTO (bps sobre close(t); "
        "medianas, |move| tambem p75) =====")
    log(f"  B: razao = mediana |move| / {IDA_VOLTA_LIMITE:g} (ida e volta a "
        f"limite) e / {custo_stop:g} (limite + stop a mercado {TAKER_BPS:g} "
        f"+ slip {slip:g}). Range e ATR{ATR_N} sao da barra t (nao dependem "
        "de h).")
    log("  moeda periodo sessao | n | range atr | h: |move| med p75 | MFEc "
        "MAEc | MFEv MAEv | razao/4 razao/custo_stop")
    for sy, ss, p, s, sl in blocos(syms, ativos):
        rg = junta_a(R, ss, (p,), sl, "range", 0)
        if not rg:
            continue
        at = junta_a(R, ss, (p,), sl, "atr", 0)
        mr, ma = quantil(rg, .5), quantil(at, .5)
        log(f"  {sy:>8} {p:>4} {s:>6} | {len(rg):>6} | range {_fmt(mr)} "
            f"atr {_fmt(ma)}")
        for m, v in (("range_med", mr), ("atr_med", ma)):
            wr(sy, p, s, "", "A", 0, "", "", m, v)
        wr(sy, p, s, "", "A", 0, "", "", "n", len(rg))
        for hh in HS:
            mv = junta_a(R, ss, (p,), sl, M_MOVE, hh)
            al = junta_a(R, ss, (p,), sl, M_ALTA, hh)
            qd = junta_a(R, ss, (p,), sl, M_QUEDA, hh)
            med, p75 = quantil(mv, .5), quantil(mv, .75)
            mal, mqd = quantil(al, .5), quantil(qd, .5)
            r4, rs = med / IDA_VOLTA_LIMITE, med / custo_stop
            del mv, al, qd
            log(f"  {'':>20} h={hh:<2} | {_fmt(med)} {_fmt(p75)} | "
                f"{_fmt(mal)} {_fmt(mqd)} | {_fmt(mqd)} {_fmt(mal)} | "
                f"{_fmt(r4, 2)} {_fmt(rs, 2)}")
            wr(sy, p, s, "", "A", hh, "", "", "move_abs_med", med)
            wr(sy, p, s, "", "A", hh, "", "", "move_abs_p75", p75)
            wr(sy, p, s, "compra", "A", hh, "", "", "mfe_med", mal)
            wr(sy, p, s, "compra", "A", hh, "", "", "mae_med", mqd)
            wr(sy, p, s, "venda", "A", hh, "", "", "mfe_med", mqd)
            wr(sy, p, s, "venda", "A", hh, "", "", "mae_med", mal)
            wr(sy, p, s, "", "B", hh, "", "", "razao_ida_volta_limite", r4)
            wr(sy, p, s, "", "B", hh, "", "", "razao_limite_stop_mercado",
               rs)

    log("\n===== C. EXECUCAO A LIMITE SEM SINAL (medias em bps; sel. adversa "
        "= limite - mercado nas mesmas barras t) =====")
    log(f"  liquido = (ret limite - {MAKER_BPS:g}) - (ret mercado - "
        f"{TAKER_BPS:g}) = bruto + {TAKER_BPS - MAKER_BPS:g} (so a taxa de "
        "ENTRADA; a saida e igual nos dois)")
    hs = " ".join(f"h{hh}" for hh in HS)
    log(f"  moeda periodo sessao lado d K | elegiveis exec taxa | bruto "
        f"[{hs}] | liquido [{hs}] | ret limite [{hs}]")
    for sy, ss, p, s, sl in blocos(syms, ativos):
        for _, nl in LADOS:
            for d in DS:
                for K in KS:
                    el, ex, sml, smm = soma_c(R, ss, (p,), sl, nl, d[0], K)
                    if not el:
                        continue
                    tx = ex / el
                    ml = [x / ex if ex else NAN for x in sml]
                    mm = [x / ex if ex else NAN for x in smm]
                    br = [a - b for a, b in zip(ml, mm)]
                    lq = [x + TAKER_BPS - MAKER_BPS for x in br]
                    log(f"  {sy:>8} {p:>4} {s:>6} {nl:>6} {d[0]:>7} K{K} | "
                        f"{el:>6} {ex:>6} {tx:.3f} | "
                        f"{' '.join(_fmt(x) for x in br)} | "
                        f"{' '.join(_fmt(x) for x in lq)} | "
                        f"{' '.join(_fmt(x) for x in ml)}")
                    wr(sy, p, s, nl, "C", "", d[0], K, "n_elegiveis", el)
                    wr(sy, p, s, nl, "C", "", d[0], K, "n_executadas", ex)
                    wr(sy, p, s, nl, "C", "", d[0], K, "taxa_execucao", tx)
                    for j, hh in enumerate(HS):
                        for m, v in (("ret_limite_med", ml[j]),
                                     ("ret_mercado_med", mm[j]),
                                     ("sel_adversa_bruta", br[j]),
                                     ("sel_adversa_liquida", lq[j])):
                            wr(sy, p, s, nl, "C", hh, d[0], K, m, v)

    log("\n===== MES: mediana de |move| h=4 (bps), por moeda e agregado "
        "=====")
    meses = sorted({m for sy in syms for m in R[sy]["MES"]})
    log("  mes     | " + " ".join(f"{sy:>9}" for sy in syms) + " |     TODAS")
    for m in meses:
        vals, tudo = [], array("f")
        for sy in syms:
            a = R[sy]["MES"].get(m)
            v = quantil(a, .5) if a else NAN
            vals.append(v)
            if a:
                tudo.extend(a)
            wr(sy, m, "todas", "", "MES", 4, "", "", "move_abs_med", v)
        vt = quantil(tudo, .5)
        wr("TODAS", m, "todas", "", "MES", 4, "", "", "move_abs_med", vt)
        log(f"  {m} | " + " ".join(f"{_fmt(v):>9}" for v in vals) +
            f" | {_fmt(vt):>9}")


# ------------------------------------------------------------ main ----------
def _arg_tf(txt: str) -> str:
    try:
        bar_ms_de(txt)
    except ValueError as e:
        raise argparse.ArgumentTypeError(str(e))
    return txt


def parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(description="Fase 0 intraday: espaco contra "
                                 "custo e execucao a limite (sandbox)")
    ap.add_argument("--store", required=True)
    ap.add_argument("--tf", default="15m", type=_arg_tf)
    ap.add_argument("--symbols", nargs="+", default=list(SIMBOLOS))
    ap.add_argument("--end", default=None,
                    help="exclusivo, UTC; default = ultima vela do store")
    ap.add_argument("--slip-stop", type=float, default=2.0,
                    help="bps de slippage do stop a mercado; default "
                         "%(default)g")
    ap.add_argument("--logs", default=str(ROOT / "logs"))
    ap.add_argument("--sem-guarda-relogio", action="store_true")
    add_teto_rss(ap)
    return ap


def main(argv=None) -> int:
    args = parser().parse_args(argv)
    define_teto_rss(args.teto_rss)
    if not Path(args.store).is_file():
        raise SystemExit(f"[espaco_custo] store inexistente: {args.store}")
    if not args.sem_guarda_relogio:
        _guarda_relogio()
    tf, bar_ms = args.tf, bar_ms_de(args.tf)
    syms = list(args.symbols)
    if args.end:
        end_ms = _ms(args.end)
    else:
        from backtest.candle_store import connect
        cx = connect(args.store)
        q = ("SELECT MAX(ts) FROM candles WHERE timeframe = ? AND symbol IN "
             f"({','.join('?' * len(syms))})")
        mx = cx.execute(q, [tf, *syms]).fetchone()[0]
        cx.close()
        if mx is None:
            raise SystemExit(f"[espaco_custo] nenhuma vela {tf} no store para "
                             f"{' '.join(syms)}")
        end_ms = mx + 1
    fx = faixas(end_ms)
    ativos = tuple(p for p in PERIODOS if fx[p][0] < end_ms)
    stamp = f"{datetime.now(timezone.utc):%Y%m%d_%H%M%S}"
    logs = Path(args.logs)
    logs.mkdir(parents=True, exist_ok=True)
    p_csv = logs / f"espaco_custo_{stamp}.csv"
    log = _Log(p_csv.with_suffix(".log"))
    t0 = time.monotonic()
    log(f"[espaco_custo] Fase 0 intraday: espaco contra custo | tf {tf} | "
        f"{' '.join(syms)} | H1 {H1[0]}..{H1[1]}, H2 {H2[0]}..{H2[1]}, NOVO "
        f"{NOVO_INI}.. (velas < {_iso(end_ms)}) | h {HS} | K {KS} | d "
        f"{tuple(d[0] for d in DS)} | maker {MAKER_BPS:g} taker "
        f"{TAKER_BPS:g} slip-stop {args.slip_stop:g} bps | folga {FOLGA} "
        f"barras | teto RSS {teto_rss():.0f} MiB")
    for p in PERIODOS:
        if p not in ativos:
            log(f"  {p}: vazio (--end {_iso(end_ms)})")
    conn = conecta_com_teto(args.store, end_ms)
    R, sem = {}, []
    try:
        for sy in syms:
            ts, o, h, l, c = le_moeda(conn, sy, tf, end_ms)
            if not c:
                sem.append(sy)
                log(f"  {sy}: sem velas {tf}")
                continue
            del o
            ti = time.monotonic()
            r = mede_moeda(ts, h, l, c, bar_ms, fx)
            r["n"], r["ini"], r["fim"] = len(c), ts[0], ts[-1]
            del ts, h, l, c
            R[sy] = r
            rss = _rss_mib()
            bur = " ".join(f"{p} {r['bur'][p][0]} ({r['bur'][p][1]} barras)"
                           for p in sorted(r["bur"])) or "nenhum"
            log(f"  {sy}: {r['n']} velas {_iso(r['ini'])}..{_iso(r['fim'])} "
                f"| buracos: {bur} | fora da amostra por folga/buraco "
                f"{r['fora']} | {time.monotonic() - ti:.0f} s | RSS "
                f"{rss:.0f} MiB")
            if rss > teto_rss():
                raise MemoryError(f"RSS {rss:.0f} MiB > teto "
                                  f"{teto_rss():.0f} apos {sy}; PARANDO.")
    finally:
        conn.close()
    ok = [s for s in syms if s in R]
    n_csv = [0]
    with p_csv.open("w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(["moeda", "periodo", "sessao", "direcao", "bloco", "h",
                    "d", "K", "metrica", "valor"])

        def wr(*row):
            v = row[-1]
            if isinstance(v, float):
                v = "" if v != v else f"{v:.4f}"
            w.writerow([*row[:-1], v])
            n_csv[0] += 1

        for sy in ok:
            for p, (nb, nf) in sorted(R[sy]["bur"].items()):
                wr(sy, p, "todas", "", "BURACO", "", "", "", "buracos", nb)
                wr(sy, p, "todas", "", "BURACO", "", "", "", "barras_faltando",
                   nf)
        relatorio(R, ok, ativos, args.slip_stop, log, wr)
    log(f"\n  CSV longo: {p_csv} ({n_csv[0]} linhas) | sem velas: "
        f"{' '.join(sem) or 'nenhum'} | RSS de pico {_rss_mib():.0f} MiB "
        f"(teto {teto_rss():.0f}) | {time.monotonic() - t0:.0f} s")
    log("caveat: so medicao, sem sinal e sem veredito. Execucao a limite "
        "simulada por OHLC (low < preco na compra, high > preco na venda, "
        "estrito), sem fila nem livro: a taxa de execucao real a limite e "
        "MENOR ou igual a medida, e a selecao adversa real tende a ser pior. "
        f"Custos de conta regular OKX (maker {MAKER_BPS:g}, taker "
        f"{TAKER_BPS:g} bps; slip-stop {args.slip_stop:g} bps arbitrado). "
        "Liquido da parte C desconta so a taxa de entrada. Parte C em medias "
        "(barras t sobrepostas: nao sao amostras independentes); A em "
        f"medianas. Amostra = barras com {FOLGA} barras contiguas a frente.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
