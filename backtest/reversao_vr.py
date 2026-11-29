# backtest/reversao_vr.py — Setup Atirador (SANDBOX, camada 2) — MEDICAO de
# reversao por variance ratio. Briefing de 29/11/2026. So mede: nao simula
# trade nem carteira, sem veredito.
#
# PERGUNTA: existe reversao para colher em 1h? Em que escala (q = 4 e 24
# barras de 1h), em que meses, e ela aparece ANTES (persistencia mes a mes)?
# Meses de reversao sao os meses em que o KIS final perde?
#
# SERIES por moeda (velas de 1h, universo `v10.registro.SYMBOLS_KIS_3489`):
#   preco   = log-retorno de 1h da propria moeda (premissa do grid);
#   residuo = r_moeda - beta x r_cesta_sem_ela (premissa da reversao entre
#             moedas).
# RETORNO: log(close_t / close_{t-1}) so entre velas CONSECUTIVAS (ts - 1h);
# buraco = retorno descartado, contado no log. O retorno vale pelo ts da vela
# t (abertura), conhecido no fechamento dela.
# CESTA: media simples dos log-retornos das moedas com retorno valido naquela
# hora. Cesta sem a moeda i = (soma - r_i) / (n - 1); n - 1 = 0 -> fora.
# BETA: minimos quadrados com intercepto (cov / var) de r_i contra a cesta sem
# ela nas BETA_JANELA = 720 horas ANTERIORES [t-720, t-1] (causal, sem a hora
# corrente), somas moveis. Definido so se t - 720 >= primeira hora com
# retorno da moeda e a janela tem >= BETA_MIN_PARES = 360 pares validos.
# Hora sem beta = fora do residuo.
#
# VARIANCE RATIO (Lo-MacKinlay 1988, somas SOBREPOSTAS, variancias com
# correcao de vies): VR(q) = sigma_c^2(q) / sigma_a^2, sigma_a^2 =
# sum(x - mu)^2 / (T - 1), sigma_c^2 = sum_{k=q..T}(soma de q retornos - q mu)^2
# / m, m = q (T - q + 1)(1 - q/T). z* robusto a heterocedasticidade:
# (VR - 1) / sqrt(theta), theta = sum_{j=1..q-1} [2 (q - j)/q]^2 delta(j),
# delta(j) = T sum_{k>j} e_k^2 e_{k-j}^2 / (sum e_k^2)^2. Dentro de uma unidade
# os retornos validos sao concatenados em ordem (buraco nao vira soma de q
# atravessando o vazio: a soma ignora a hora ausente; ver caveat).
# VR < 1 = volta mais que o acaso; VR > 1 = tendencia. Unidade com menos de
# MIN_RET = 240 retornos (10 dias) = sem VR (contada no log).
# z* = sqrt(T) (VR - 1) / sqrt(theta) (Lo-MacKinlay eq. 20, T = nq).
#
# PERIODOS (pelo ts do retorno): H1/H2 = `kis_saida.H1/H2` (datas inclusivas,
# velas < TETO_ISO); NOVO = `holdout_2026.JANELA[0]` (2026-08-31 16:00) ate
# --end exclusivo (default 2026-11-14 16:00). Hora fora dos tres periodos =
# fora de toda unidade (inclusive do mes). Leitura por
# `kis_saida.conecta_com_teto(store, --end)` com detector de vazamento.
# P&L mensal do KIS final = `lateral_desvio.le_kis_diario` (celula
# k3_p3-6_f50-25_t0), cada periodo cortado na sua faixa
# (`lateral_desvio.faixa_periodo`), variacao diaria somada por mes.
#
# Uso (VM): python -m backtest.reversao_vr --store <candles_v9.db>
#   --kis-diario logs/carteira_KIS_GRADE_<stamp>.csv
from __future__ import annotations

import argparse
import csv
import gc
import math
import sys
import time
from array import array
from datetime import datetime, timezone
from pathlib import Path
from statistics import median

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from backtest import kis_refino as kr                                # noqa: E402
from backtest.aio_graduado import _Log                               # noqa: E402
from backtest.holdout_2026 import END_ISO, JANELA                    # noqa: E402
from backtest.kis_saida import (H1, H2, TETO_ISO, _guarda_relogio,   # noqa: E402
                                _iso, _ms, conecta_com_teto)
from backtest.kis_trail import (_dentro, _rss_mib, add_teto_rss,     # noqa: E402
                                define_teto_rss, teto_rss)
from backtest.lateral_desvio import (KIS_FINAL, _pearson,            # noqa: E402
                                     faixa_periodo, le_kis_diario)

# ----------------------------------------------------------- parametros -----
H_MS = 3_600_000
TF = "1h"
QS = (4, 24)
SERIES = ("preco", "residuo")
PERIODOS = ("H1", "H2", "NOVO")
BETA_JANELA = 720
BETA_MIN_PARES = 360
MIN_RET = 240
Z_CRIT = 1.96
NAN = math.nan


def _ok(x: float) -> bool:
    return x == x


# ------------------------------------------------------------ retornos ------
def log_retornos(cndl: list, h0: int, n: int) -> tuple:
    """(array de n log-retornos na grade horaria a partir de h0, buracos,
    desalinhadas). Retorno so entre velas consecutivas (ts anterior = ts - 1h)
    com close > 0; vela fora da grade ou desalinhada e ignorada."""
    r = array("d", [NAN]) * n
    buracos = desal = 0
    ts_ant = c_ant = None
    for c in cndl:
        ts = c["ts"]
        if (ts - h0) % H_MS:
            desal += 1
            continue
        cl = c["close"]
        if ts_ant is not None:
            if ts - ts_ant != H_MS:
                buracos += 1
            elif cl > 0 and c_ant > 0:
                i = (ts - h0) // H_MS
                if 0 <= i < n:
                    r[i] = math.log(cl / c_ant)
        ts_ant, c_ant = ts, cl
    return r, buracos, desal


# ------------------------------------------------------------ cesta ---------
def cesta(rets: list) -> tuple:
    """(soma, contagem) por hora das moedas com retorno valido."""
    n = len(rets[0]) if rets else 0
    soma, cont = array("d", [0.0]) * n, array("l", [0]) * n
    for r in rets:
        for i, x in enumerate(r):
            if x == x:
                soma[i] += x
                cont[i] += 1
    return soma, cont


def cesta_sem(r: array, soma: array, cont: array) -> array:
    """Cesta sem a moeda: (soma - r) / (n - 1) nas horas em que a moeda tem
    retorno e sobra ao menos uma outra moeda; senao nan."""
    out = array("d", [NAN]) * len(r)
    for i, x in enumerate(r):
        if x == x and cont[i] >= 2:
            out[i] = (soma[i] - x) / (cont[i] - 1)
    return out


def betas(y: array, x: array, janela: int = BETA_JANELA,
          min_pares: int = BETA_MIN_PARES) -> array:
    """Beta de y contra x na hora t por MQ com intercepto nas `janela` horas
    [t - janela, t - 1] (sem a hora t). nan se t - janela < primeira hora com
    y valido, se ha menos de `min_pares` pares validos ou var(x) = 0."""
    n = len(y)
    out = array("d", [NAN]) * n
    prim = next((i for i in range(n) if y[i] == y[i]), None)
    if prim is None:
        return out
    k = sx = sy = sxx = sxy = 0.0
    for t in range(n):
        a = t - 1                              # entra a hora anterior
        if a >= 0 and y[a] == y[a] and x[a] == x[a]:
            k += 1
            sx += x[a]
            sy += y[a]
            sxx += x[a] * x[a]
            sxy += x[a] * y[a]
        b = t - 1 - janela                     # sai a que ficou velha
        if b >= 0 and y[b] == y[b] and x[b] == x[b]:
            k -= 1
            sx -= x[b]
            sy -= y[b]
            sxx -= x[b] * x[b]
            sxy -= x[b] * y[b]
        if t - janela < prim or k < min_pares:
            continue
        vx = sxx - sx * sx / k
        if vx > 0:
            out[t] = (sxy - sx * sy / k) / vx
    return out


def residuo(r: array, bm: array, beta: array) -> array:
    out = array("d", [NAN]) * len(r)
    for i in range(len(r)):
        if r[i] == r[i] and bm[i] == bm[i] and beta[i] == beta[i]:
            out[i] = r[i] - beta[i] * bm[i]
    return out


# ------------------------------------------------------- variance ratio -----
def variance_ratio(xs, q: int) -> tuple:
    """(VR(q), z*) de Lo-MacKinlay com somas sobrepostas e correcao de vies;
    (nan, nan) se T < 2q ou variancia nula."""
    T = len(xs)
    if q < 2 or T < 2 * q:
        return NAN, NAN
    mu = math.fsum(xs) / T
    e = [v - mu for v in xs]
    e2 = [v * v for v in e]
    s_e2 = math.fsum(e2)
    if not s_e2 > 0:
        return NAN, NAN
    s2a = s_e2 / (T - 1)
    p = [0.0] * (T + 1)
    for k, v in enumerate(e):
        p[k + 1] = p[k] + v
    soma_q = math.fsum((p[k] - p[k - q]) ** 2 for k in range(q, T + 1))
    m = q * (T - q + 1) * (1 - q / T)
    vr = (soma_q / m) / s2a
    theta = 0.0
    for j in range(1, q):
        dj = T * math.fsum(a * b for a, b in zip(e2[j:], e2[:T - j])) / s_e2 ** 2
        theta += (2.0 * (q - j) / q) ** 2 * dj
    z = math.sqrt(T) * (vr - 1) / math.sqrt(theta) if theta > 0 else NAN
    return vr, z


# ------------------------------------------------------------ spearman ------
def _postos(v: list) -> list:
    ordem = sorted(range(len(v)), key=lambda i: v[i])
    out = [0.0] * len(v)
    i = 0
    while i < len(v):
        j = i
        while j + 1 < len(v) and v[ordem[j + 1]] == v[ordem[i]]:
            j += 1
        for k in range(i, j + 1):
            out[ordem[k]] = (i + j) / 2.0 + 1
        i = j + 1
    return out


def spearman(xs: list, ys: list):
    """rho de Spearman (postos medios nos empates); None se n < 3."""
    if len(xs) < 3:
        return None
    return _pearson(_postos(xs), _postos(ys))


def mes_seguinte(m: str) -> str:
    a, b = int(m[:4]), int(m[5:7])
    return f"{a + (b == 12)}-{b % 12 + 1:02d}"


# ------------------------------------------------------------ grade ---------
def rotulos(h0: int, n: int, teto_ms: int, end_ms: int) -> tuple:
    """(periodo, mes) por hora da grade; periodo None = fora."""
    per, mes = [None] * n, [None] * n
    for i in range(n):
        ts = h0 + i * H_MS
        if ts < teto_ms and _dentro(ts, H1):
            p = "H1"
        elif ts < teto_ms and _dentro(ts, H2):
            p = "H2"
        elif JANELA[0] <= ts < end_ms:
            p = "NOVO"
        else:
            continue
        per[i] = p
        mes[i] = datetime.fromtimestamp(ts / 1000, timezone.utc).strftime(
            "%Y-%m")
    return per, mes


def unidades(serie: array, per: list, mes: list, beta: array = None) -> dict:
    """{("mes", m) | ("per", p): ([retornos], soma_beta)} das horas validas."""
    out = {}
    for i, x in enumerate(serie):
        if x != x or per[i] is None:
            continue
        b = beta[i] if beta is not None else 0.0
        for chave in (("mes", mes[i]), ("per", per[i])):
            u = out.get(chave)
            if u is None:
                u = out[chave] = [[], 0.0]
            u[0].append(x)
            u[1] += b
    return out


def kis_mensal(kis: dict, end_iso: str) -> tuple:
    """({mes: P&L USD}, {mes: n_dias}, datas repetidas entre periodos)."""
    pnl, dias, vistos, rep = {}, {}, set(), 0
    for p, d in kis.items():
        if p not in PERIODOS:
            continue
        fx = faixa_periodo(p, end_iso)
        for data, v in d.items():
            if not fx[0] <= data <= fx[1]:
                continue
            rep += data in vistos
            vistos.add(data)
            pnl[data[:7]] = pnl.get(data[:7], 0.0) + v
            dias[data[:7]] = dias.get(data[:7], 0) + 1
    return pnl, dias, rep


# ------------------------------------------------------------ main ----------
CAMPOS_MES = ["moeda", "mes", "serie", "q", "vr", "z", "n_ret", "beta_medio"]
CAMPOS_PER = ["moeda", "periodo", "serie", "q", "vr", "z", "n_ret",
              "beta_medio"]
CAMPOS_AGG = ["mes", "serie", "q", "n_moedas", "vr_mediano", "frac_vr_lt1",
              "frac_z_lt", "frac_vr_gt1", "frac_z_gt", "kis_pnl_usd",
              "kis_dias"]


def _f(x, nd=4) -> str:
    return "" if x is None or (isinstance(x, float) and x != x) else \
        f"{x:.{nd}f}"


def agrega(vals: list) -> dict:
    """vals = [(vr, z)] -> mediana e fracoes."""
    n = len(vals)
    if not n:
        return {"n_moedas": 0}
    return {"n_moedas": n, "vr_mediano": median(v for v, _ in vals),
            "frac_vr_lt1": sum(v < 1 for v, _ in vals) / n,
            "frac_z_lt": sum(_ok(z) and z < -Z_CRIT for _, z in vals) / n,
            "frac_vr_gt1": sum(v > 1 for v, _ in vals) / n,
            "frac_z_gt": sum(_ok(z) and z > Z_CRIT for _, z in vals) / n}


def parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(description="Reversao por variance ratio "
                                 "(1h, preco e residuo contra a cesta)")
    ap.add_argument("--kis-diario", required=True,
                    help="CSV diario do kis_grade (carteira_KIS_GRADE_*.csv) "
                         f"com a celula {KIS_FINAL}")
    ap.add_argument("--end", default=END_ISO,
                    help='exclusivo, UTC; default "%(default)s"')
    ap.add_argument("--store", default=str(ROOT / "backtest" / "candles_v9.db"))
    ap.add_argument("--symbols", nargs="+", default=None,
                    help="default: SYMBOLS_KIS_3489 (65)")
    ap.add_argument("--logs", default=str(ROOT / "logs"))
    ap.add_argument("--sem-guarda-relogio", action="store_true")
    add_teto_rss(ap)
    return ap


def _checa_rss(onde: str) -> float:
    rss = _rss_mib()
    if rss > teto_rss():
        raise MemoryError(f"RSS {rss:.0f} MiB > teto {teto_rss():.0f} "
                          f"{onde}; PARANDO.")
    return rss


def main(argv=None) -> int:
    args = parser().parse_args(argv)
    define_teto_rss(args.teto_rss)
    kis = le_kis_diario(args.kis_diario)               # aborta antes do store
    teto_ms, end_ms = _ms(TETO_ISO), _ms(args.end)
    ativos = kr.periodos_ativos(end_ms)
    if not args.sem_guarda_relogio:
        _guarda_relogio()
    from v10.registro import SYMBOLS_KIS_3489
    symbols = args.symbols or list(SYMBOLS_KIS_3489)
    stamp = f"{datetime.now(timezone.utc):%Y%m%d_%H%M%S}"
    logs = Path(args.logs)
    logs.mkdir(parents=True, exist_ok=True)
    p_mes = logs / f"reversao_vr_{stamp}.csv"
    p_per = logs / f"reversao_vr_periodo_{stamp}.csv"
    p_agg = logs / f"reversao_vr_mes_{stamp}.csv"
    log = _Log(p_mes.with_suffix(".log"))
    t0 = time.monotonic()
    h0 = _ms(H1[0]) - (BETA_JANELA + 24) * H_MS       # aquecimento do beta
    n = max(0, (end_ms - h0) // H_MS)
    log(f"[reversao_vr] variance ratio (Lo-MacKinlay, somas sobrepostas, z* "
        f"robusto) | tf {TF} | q {QS} | series {SERIES} | universo "
        f"{len(symbols)} | sandbox H1 {H1[0]}..{H1[1]}, H2 {H2[0]}..{H2[1]} "
        f"(velas < {TETO_ISO}) | NOVO {_iso(JANELA[0])} .. < {args.end} | "
        f"beta MQ com intercepto, janela {BETA_JANELA} h anteriores, min "
        f"{BETA_MIN_PARES} pares | min {MIN_RET} retornos por unidade | "
        f"|z*| critico {Z_CRIT} | grade {_iso(h0)} .. {n} horas | KIS final "
        f"{KIS_FINAL} de {args.kis_diario}")
    kr.log_vazios(log, ativos, args.end)

    # --- coleta: uma leitura por simbolo, so o retorno fica ---
    from backtest.candle_store import read_candles
    conn = conecta_com_teto(args.store, end_ms)
    rets, sem, buracos, desal = {}, [], {}, 0
    try:
        mx = conn.execute("SELECT MAX(ts) FROM candles").fetchone()[0]
        if mx is not None and mx >= end_ms:
            raise SystemExit("[reversao_vr] view deixou passar candle >= "
                             "--end")
        for sym in symbols:
            cndl = read_candles(conn, sym, TF, start_ms=h0 - H_MS,
                                end_ms=end_ms - 1)
            if not cndl:
                sem.append(sym)
                continue
            r, b, d = log_retornos(cndl, h0, n)
            del cndl
            rets[sym], buracos[sym], desal = r, b, desal + d
            _checa_rss(f"apos ler {sym}")
    finally:
        conn.close()
    gc.collect()
    rss = _checa_rss("apos a coleta")
    log(f"  maior ts visivel {_iso(mx) if mx else '-'} | sem vela {TF}: "
        f"{' '.join(sem) or 'nenhum'} | coleta {time.monotonic() - t0:.0f} "
        f"s, RSS {rss:.0f} MiB")
    tot_b = sum(buracos.values())
    log(f"  buracos (vela sem a anterior a 1h; retorno descartado): {tot_b}"
        f" em {sum(1 for v in buracos.values() if v)} moedas | velas "
        f"desalinhadas da grade: {desal}" + ("" if not tot_b else " | maiores: "
        + " ".join(f"{s}={v}" for s, v in sorted(
            buracos.items(), key=lambda kv: -kv[1])[:5] if v)))

    soma, cont = cesta(list(rets.values()))
    per, mes = rotulos(h0, n, teto_ms, end_ms)
    res_mes = {(s, q): {} for s in SERIES for q in QS}
    res_per = {(s, q): {p: [] for p in PERIODOS} for s in SERIES for q in QS}
    curtas = {s: 0 for s in SERIES}
    sem_beta = 0
    with p_mes.open("w", newline="") as f_m, p_per.open("w", newline="") as f_p:
        w_m = csv.DictWriter(f_m, fieldnames=CAMPOS_MES)
        w_p = csv.DictWriter(f_p, fieldnames=CAMPOS_PER)
        w_m.writeheader()
        w_p.writeheader()
        for k_s, (sym, r) in enumerate(rets.items(), 1):
            bm = cesta_sem(r, soma, cont)
            bt = betas(r, bm)
            rs = residuo(r, bm, bt)
            sem_beta += sum(1 for i in range(n) if per[i] and r[i] == r[i]
                            and rs[i] != rs[i])
            del bm
            for s, serie, b in (("preco", r, None), ("residuo", rs, bt)):
                for (tipo, chave), (xs, sb) in sorted(
                        unidades(serie, per, mes, b).items()):
                    bmed = _f(sb / len(xs)) if b is not None else ""
                    for q in QS:
                        vr, z = (variance_ratio(xs, q) if len(xs) >= MIN_RET
                                 else (NAN, NAN))
                        if len(xs) < MIN_RET and q == QS[0]:
                            curtas[s] += 1
                        row = {"moeda": sym, "serie": s, "q": q, "vr": _f(vr),
                               "z": _f(z, 3), "n_ret": len(xs),
                               "beta_medio": bmed}
                        if tipo == "mes":
                            w_m.writerow(row | {"mes": chave})
                            if _ok(vr):
                                res_mes[(s, q)].setdefault(chave, []).append(
                                    (vr, z))
                        else:
                            w_p.writerow(row | {"periodo": chave})
                            if _ok(vr):
                                res_per[(s, q)][chave].append((vr, z))
            del bt, rs
            rss = max(rss, _checa_rss(f"apos {sym}"))
            print(f"  [{k_s}/{len(rets)}] {sym} | {time.monotonic() - t0:.0f}"
                  f" s | RSS {rss:.0f} MiB", flush=True)
    log(f"  residuo: {sem_beta} horas com retorno da moeda e sem beta/cesta "
        f"(inicio da serie ou janela curta) fora | unidades com menos de "
        f"{MIN_RET} retornos (sem VR): preco {curtas['preco']}, residuo "
        f"{curtas['residuo']}")

    # --- agregados por periodo ---
    log("\n===== POR PERIODO (VR mediano entre moedas; fracoes de moedas) "
        "=====")
    log(f"  periodo serie   q | moedas | VR med | VR<1  z*<-{Z_CRIT} | "
        f"VR>1  z*>+{Z_CRIT}")
    for p in ativos:
        for s in SERIES:
            for q in QS:
                a = agrega(res_per[(s, q)][p])
                if not a["n_moedas"]:
                    log(f"  {p:>4} {s:>7} {q:>3} |      0 | -")
                    continue
                log(f"  {p:>4} {s:>7} {q:>3} | {a['n_moedas']:>6} | "
                    f"{a['vr_mediano']:.3f} | {a['frac_vr_lt1']:.2f}  "
                    f"{a['frac_z_lt']:.2f}     | {a['frac_vr_gt1']:.2f}  "
                    f"{a['frac_z_gt']:.2f}")

    # --- por mes, com o KIS ---
    pnl, dias, rep = kis_mensal(kis, args.end)
    meses = sorted({m for d in res_mes.values() for m in d} | set(pnl))
    agg = {}
    with p_agg.open("w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=CAMPOS_AGG)
        w.writeheader()
        for m in meses:
            for s in SERIES:
                for q in QS:
                    a = agrega(res_mes[(s, q)].get(m, []))
                    agg[(m, s, q)] = a
                    w.writerow({"mes": m, "serie": s, "q": q,
                                "n_moedas": a["n_moedas"],
                                **{k: _f(a.get(k)) for k in CAMPOS_AGG[4:9]},
                                "kis_pnl_usd": _f(pnl.get(m), 2),
                                "kis_dias": dias.get(m, 0)})
    log("\n===== POR MES (VR mediano das moedas / fracao VR<1; P&L do KIS "
        "final no mes) =====")
    if rep:
        log(f"  aviso: {rep} datas do KIS aparecem em mais de um periodo "
            "(somadas)")
    cab = " | ".join(f"{s[:3]} q{q:<2}" for s in SERIES for q in QS)
    log(f"  mes     | {cab.replace(' | ', '         | ')}          | KIS USD")
    for m in meses:
        cel = []
        for s in SERIES:
            for q in QS:
                a = agg[(m, s, q)]
                cel.append(f"{a['vr_mediano']:.3f}/{a['frac_vr_lt1']:.2f} "
                           f"({a['n_moedas']:>2})" if a["n_moedas"]
                           else "     -          ")
        log(f"  {m} | " + " | ".join(cel) + f" | "
            f"{_f(pnl.get(m), 0) or '-':>7} ({dias.get(m, 0)} d)")

    # --- as duas perguntas ---
    log("\n===== PERGUNTAS (Spearman entre meses; |rho| critico a 5% ~ "
        "1,96/sqrt(n-1)) =====")
    for s in SERIES:
        for q in QS:
            vr_m = {m: agg[(m, s, q)]["vr_mediano"] for m in meses
                    if agg[(m, s, q)]["n_moedas"]}
            pares = [(vr_m[m], vr_m[mes_seguinte(m)]) for m in sorted(vr_m)
                     if mes_seguinte(m) in vr_m]
            rho_p = spearman(*zip(*pares)) if pares else None
            k0 = [(vr_m[m], pnl[m]) for m in sorted(vr_m) if m in pnl]
            rho_0 = spearman(*zip(*k0)) if k0 else None
            k1 = [(vr_m[m], pnl[mes_seguinte(m)]) for m in sorted(vr_m)
                  if mes_seguinte(m) in pnl]
            rho_1 = spearman(*zip(*k1)) if k1 else None

            def _r(rho, nn):
                if rho is None:
                    return f"- (n {nn})"
                crit = Z_CRIT / math.sqrt(nn - 1)
                return f"{rho:+.3f} (n {nn}, crit {crit:.2f})"
            log(f"  {s:>7} q{q:<2} | persistencia VR(m) x VR(m+1): "
                f"{_r(rho_p, len(pares))} | VR(m) x KIS(m): "
                f"{_r(rho_0, len(k0))} | VR(m) x KIS(m+1): "
                f"{_r(rho_1, len(k1))}")

    log(f"\n  CSV moeda x mes: {p_mes}")
    log(f"  CSV moeda x periodo: {p_per}")
    log(f"  CSV mes (agregado + KIS): {p_agg} ({len(meses) * 4} linhas)")
    log(f"  RSS de pico {max(rss, _rss_mib()):.0f} MiB (teto "
        f"{teto_rss():.0f}) | {time.monotonic() - t0:.0f} s")
    log("caveat: so medicao, sem veredito. VR de Lo-MacKinlay com somas "
        "sobrepostas sobre os retornos validos concatenados (buraco nao e "
        "preenchido: a soma de q que o atravessa junta horas nao contiguas); "
        "z* assintotico, sem correcao para 65 moedas x meses x 2 series x 2 q "
        "(comparacoes multiplas) nem para dependencia entre moedas (fracoes "
        "de z* significativo nao sao independentes). Residuo com beta causal "
        "de 720 h e cesta de media simples das moedas presentes na hora "
        "(composicao muda com listagens). Meses parciais (borda dos periodos"
        ", NOVO, novembro) entram com menos retornos; mes com menos de "
        f"{MIN_RET} retornos sem VR. Spearman com poucos meses: so indicio.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
