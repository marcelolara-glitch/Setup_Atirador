# tests/test_espaco_custo.py — sandbox, briefing de 16/12/2026 (Fase 0 da
# frente intraday: espaco contra custo). Testes de CORRECAO do codigo
# (execucao a limite, causalidade, amostra). Nenhum criterio de decisao.
#
# Mutacoes conferidas a mao (cada uma derruba o teste indicado):
# - `l[t + k] < preco` -> `<=` em primeira_execucao: test_encostar_nao_executa
#   (e test_serie_subindo_compra_nunca_executa, com d = 0).
# - `c[t]` -> `c[t + 1]` (ou `atr[t]` -> `atr[t + 1]`) em preco_ordem:
#   test_pico_em_t_mais_1_nao_muda_o_conhecido_em_t.
# - `c[t + off + hh]` -> `c[t + hh]` em mede_moeda: test_ret_limite_conta_do_
#   fechamento_da_execucao.
import csv
import math
import random
from array import array

import pytest

from backtest import espaco_custo as ec
from backtest.candle_store import connect, upsert_candles

BAR = 900_000
T0 = 1_735_689_600_000                      # 2025-01-01 00:00 UTC (H1)
D5 = ("5bps", "bps", 5.0)
D0 = ("0bps", "bps", 0.0)


def _arr(xs):
    return array("d", xs)


def _subindo(n=40, p0=100.0, tick=0.01):
    """Close sobe 1 tick por barra; open = low = close anterior, high =
    close."""
    c = [p0 + k * tick for k in range(n)]
    lo = [c[0]] + c[:-1]
    return _arr(c), _arr(c), _arr(lo)            # c, h, l


# ---- execucao a limite ------------------------------------------------------
def test_serie_subindo_compra_nunca_executa():
    c, h, l = _subindo()
    atr = _arr([0.05] * len(c))
    for t in range(0, 30):
        for d in ec.DS:
            po = ec.preco_ordem(c, atr, t, 1, d)
            assert ec.primeira_execucao(h, l, t, po, 1, 4) == 0, (t, d)


def test_serie_subindo_venda_executa_na_primeira_barra_que_passa():
    c, h, l = _subindo(tick=0.01)
    t = 5
    po = ec.preco_ordem(c, None, t, -1, D5)      # 5 bps acima de ~100,05
    assert po == pytest.approx(c[t] * 1.0005)
    k = ec.primeira_execucao(h, l, t, po, -1, 10)
    esperado = next(j for j in range(1, 11) if h[t + j] > po)
    assert k == esperado and k > 1
    assert h[t + k - 1] <= po < h[t + k]
    assert ec.primeira_execucao(h, l, t, po, -1, k - 1) == 0  # K curto: cancela


def test_encostar_nao_executa():
    c = _arr([100.0, 100.0, 100.0])
    h = _arr([100.0, 100.1, 100.1])
    po = ec.preco_ordem(c, None, 0, 1, D5)       # 99,95
    l = _arr([100.0, po, 100.0])                 # low da barra 1 == preco
    assert ec.primeira_execucao(h, l, 0, po, 1, 2) == 0
    l2 = _arr([100.0, po - 1e-9, 100.0])
    assert ec.primeira_execucao(h, l2, 0, po, 1, 2) == 1
    # venda espelhada: high == preco nao executa
    pv = ec.preco_ordem(c, None, 0, -1, D5)
    hv = _arr([100.0, pv, 100.0])
    assert ec.primeira_execucao(hv, _arr([99.9] * 3), 0, pv, -1, 2) == 0


# ---- causalidade ------------------------------------------------------------
def _serie(n=60, seed=1):
    rnd, p = random.Random(seed), 100.0
    ts, o, h, l, c = [], [], [], [], []
    for k in range(n):
        op = p
        p *= 1 + rnd.gauss(0, 0.003)
        ts.append(T0 + k * BAR)
        o.append(op)
        c.append(p)
        h.append(max(op, p) * 1.001)
        l.append(min(op, p) * 0.999)
    return ts, o, h, l, c


def test_pico_em_t_mais_1_nao_muda_o_conhecido_em_t():
    ts, o, h, l, c = _serie()
    t = 30
    h2, c2 = list(h), list(c)
    h2[t + 1] *= 1.10                              # pico em t+1
    c2[t + 1] *= 1.08
    tsa = array("q", ts)
    a1 = ec.wilder_atr(tsa, h, l, c, BAR)
    a2 = ec.wilder_atr(tsa, h2, l, c2, BAR)
    assert a1[t] == a2[t] and a1[t + 1] != a2[t + 1]
    for lado in (1, -1):
        for d in ec.DS:
            assert ec.preco_ordem(c, a1, t, lado, d) == \
                ec.preco_ordem(c2, a2, t, lado, d), (lado, d)


def test_wilder_atr_semente_e_reinicio_no_buraco():
    ts, o, h, l, c = _serie(n=40)
    tsa = array("q", ts)
    a = ec.wilder_atr(tsa, h, l, c, BAR)
    trs = [max(h[i] - l[i], abs(h[i] - c[i - 1]), abs(l[i] - c[i - 1]))
           for i in range(1, 16)]
    assert math.isnan(a[13]) and a[14] == pytest.approx(sum(trs[:14]) / 14)
    assert a[15] == pytest.approx((a[14] * 13 + trs[14]) / 14)
    tsb = array("q", ts[:20] + [x + BAR for x in ts[20:]])   # buraco em 20
    b = ec.wilder_atr(tsb, h, l, c, BAR)
    assert math.isnan(b[20]) and math.isnan(b[33]) and not math.isnan(b[34])


def test_corrida_e_folga_tiram_barras_antes_do_buraco():
    ts = [T0 + k * BAR for k in range(50)]
    ts = ts[:30] + [x + 2 * BAR for x in ts[30:]]
    r = ec.corrida(array("q", ts), BAR)
    assert r[29] == 0 and r[28] == 1 and r[30] == 19 and r[0] == 29
    _, _, h, l, c = _serie(n=50)
    fx = ec.faixas(T0 + 10 ** 12)
    m = ec.mede_moeda(array("q", ts), _arr(h), _arr(l), _arr(c), BAR, fx)
    assert m["bur"]["H1"] == [1, 2]
    n_a = sum(len(v) for (p, s, mm, hh), v in m["A"].items() if mm == "range")
    elegiveis = sum(1 for i in range(50) if r[i] >= ec.FOLGA)
    assert n_a == elegiveis and m["fora"] == 50 - elegiveis


# ---- retorno da parte C -----------------------------------------------------
def test_ret_limite_conta_do_fechamento_da_execucao():
    """Compra a 0 bps; a serie cai na barra t+1 (executa la) e sobe depois.
    O retorno limite conta de close(t+1+h); o de mercado de close(t+h)."""
    n = 60
    c = [100.0 + 0.5 * k for k in range(n)]
    c[1] = 99.0
    h = [x + 0.1 for x in c]
    l = [x - 0.1 for x in c]
    ts = array("q", [T0 + k * BAR for k in range(n)])
    fx = ec.faixas(T0 + 10 ** 12)
    m = ec.mede_moeda(ts, _arr(h), _arr(l), _arr(c), BAR, fx)
    s = ec.sessao(T0)
    acc = m["C"][("H1", s, "compra", "0bps", 1)]
    # t = 0 executa (low(1) = 98,9 < 100); nos demais t a serie sobe 0,5 por
    # barra com low = close - 0,1: compra a 0 bps nunca executa
    assert acc[0] == sum(1 for i in range(n) if n - 1 - i >= ec.FOLGA
                         and ec.sessao(ts[i]) == s)
    assert acc[1] == 1
    for j, hh in enumerate(ec.HS):
        assert acc[2][j] == pytest.approx((c[1 + hh] - 100.0) / 100.0 * 1e4)
        assert acc[3][j] == pytest.approx((c[hh] - 100.0) / 100.0 * 1e4)


def test_sessao_e_periodo():
    assert ec.sessao(T0) == "asia"
    assert ec.sessao(T0 + 7 * 3_600_000 + 45 * 60_000) == "asia"
    assert ec.sessao(T0 + 8 * 3_600_000) == "europa"
    assert ec.sessao(T0 + 13 * 3_600_000) == "eua"
    assert ec.sessao(T0 + 21 * 3_600_000) == "noite"
    fx = ec.faixas(ec._ms("2026-12-01"))
    assert ec.periodo(ec._ms("2025-08-25") + 86_399_000, fx) == "H1"
    assert ec.periodo(ec._ms("2025-08-26"), fx) == "H2"
    assert ec.periodo(ec._ms("2026-08-28"), fx) is None
    assert ec.periodo(ec._ms("2026-08-31"), fx) == "NOVO"
    assert ec.periodo(ec._ms("2026-12-01"), fx) is None


# ---- ponta a ponta ----------------------------------------------------------
def test_main_ponta_a_ponta(tmp_path):
    db = tmp_path / "c.db"
    conn = connect(db)
    rnd = random.Random(5)
    for sym in ("BTCUSDT", "ETHUSDT"):
        p, ks = 100.0, []
        for k in range(3000):
            ts = ec._ms("2026-08-20") + k * BAR
            if k == 1500:
                continue                            # um buraco
            op = p
            p *= 1 + rnd.gauss(0, 0.003)
            ks.append({"ts": ts, "open": op, "close": p, "volume": 1.0,
                       "high": max(op, p) * (1 + abs(rnd.gauss(0, .001))),
                       "low": min(op, p) * (1 - abs(rnd.gauss(0, .001)))})
        upsert_candles(conn, sym, "15m", ks)
    conn.close()
    logs = tmp_path / "logs"
    assert ec.main(["--store", str(db), "--symbols", "BTCUSDT", "ETHUSDT",
                    "--logs", str(logs), "--sem-guarda-relogio"]) == 0
    (lg,) = logs.glob("espaco_custo_*.log")
    (cs,) = logs.glob("espaco_custo_*.csv")
    linhas = lg.read_text().splitlines()
    assert linhas[-1].startswith("caveat:")
    rows = list(csv.DictReader(cs.open()))
    assert set(rows[0]) == {"moeda", "periodo", "sessao", "direcao", "bloco",
                            "h", "d", "K", "metrica", "valor"}
    blocos = {r["bloco"] for r in rows}
    assert {"A", "B", "C", "MES", "BURACO"} <= blocos
    assert {r["moeda"] for r in rows} == {"BTCUSDT", "ETHUSDT", "TODAS"}
    assert {r["periodo"] for r in rows if r["bloco"] == "C"} == {"H2", "NOVO"}
    tx = [float(r["valor"]) for r in rows if r["metrica"] == "taxa_execucao"]
    assert tx and all(0 <= x <= 1 for x in tx)
    # taxa nao diminui com K, nem aumenta com d (mesma moeda/periodo/sessao)
    tab = {(r["moeda"], r["periodo"], r["sessao"], r["direcao"], r["d"],
            int(r["K"])): float(r["valor"]) for r in rows
           if r["metrica"] == "taxa_execucao"}
    for (sy, p, s, nl, d, K), v in tab.items():
        if K == 1:
            assert v <= tab[(sy, p, s, nl, d, 2)] <= tab[(sy, p, s, nl, d, 4)]
        if d == "5bps":
            assert v <= tab[(sy, p, s, nl, "0bps", K)]
