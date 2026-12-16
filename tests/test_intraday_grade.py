# tests/test_intraday_grade.py — sandbox, briefing de 16/12/2026 (Fase 2 da
# frente intraday: grade de setups em 15m). Testes de CORRECAO do codigo
# (execucao, causalidade, trava). Nenhum criterio de decisao.
#
# Mutacoes conferidas a mao (cada uma derruba o teste indicado):
# - `Wl[:, 0] < P` -> `<=` em tabela_lado: test_execucao_estrita.
# - `Wh[:, 1:] > G[:, None]` -> `Wh > G[:, None]` em tabela_lado:
#   test_alvo_nao_vale_na_barra_da_execucao (e a simulacao escalar).
# - `hit.argmax(1) + 2` -> `+ 1` (rotulo da barra do alvo) em tabela_lado:
#   test_stop_e_alvo_na_mesma_barra_sai_no_stop e test_tabela_bate_com_
#   simulacao_escalar (que tambem derruba as mutacoes de prioridade e gap).
# - `(jg < js)` -> `(jg <= js)` em tabela_lado: test_stop_e_alvo_na_mesma_
#   barra_sai_no_stop.
# - `np.minimum(ab, S)` -> `S` em tabela_lado: test_gap_alem_do_stop_sai_na_
#   abertura.
# - `(ts + BAR) // H4 - 1` -> `(ts + BAR) // H4` em portao_4h (usa a 4h em
#   formacao): test_portao_4h_so_com_barra_fechada.
# - `(cpv - bpv)` -> `(np.r_[cpv[1:], cpv[-1]] - bpv)` em vwap_dia:
#   test_vwap_nao_le_barra_posterior.
# - `c[j] > hi` -> `c[j + 1] > hi` em sinais_orb: test_orb_nao_le_barra_
#   posterior; `h[i0:i0 + N]` -> `h[i0 + 1:i0 + N + 1]`: test_orb_faixa_so_
#   das_n_barras.
# - `if t <= ocupado: continue` removido em trava: test_trava_ignora_sinal_
#   com_posicao_aberta.
# - `pool = pools_p[qi]` -> `pool = np.concatenate(pools_p)` em sorteia
#   (placebo volta a sortear sem quintil de ATR15): test_placebo_sorteia_so_
#   do_quintil_de_atr_do_sinal.
# Fase 2b (familia `hora`, --tempos, dump):
# - `j = i0 + N - 1` -> `i0 + N` (barra deslocada) ou `i0 + N - 2` em
#   sinais_hora: test_hora_sinal_na_ultima_barra_da_faixa_na_direcao_do_portao.
# - `out[j] = gate[j]` -> `-gate[j]` (direcao invertida): idem.
# - `out[j] = gate[j]` -> `gate[j] or 1` (portao neutro vira compra): idem
#   (caso neutro).
# - `out[j] = gate[j]` -> `gate[j - 1]` (portao de outra barra): idem (caso
#   em que o portao muda na ultima barra da faixa).
# - `CELULAS = ... for T in TEMPOS` em configura_tempos trocado pelo TEMPOS
#   antigo, ou `JMAX = 1 + max(TEMPOS)` removido: test_tempos_refaz_a_grade.
# - `net + custo_saida(...)` -> `net` em grava_dump: test_dump_traz_bruto_
#   execucao_e_mes.
import math

import numpy as np
import pytest

from backtest import intraday_grade as ig

BAR = ig.BAR
T0 = 1_735_689_600_000                      # 2025-01-01 00:00 UTC
CEL = ig.CELULAS.index((1.0, 1.0, 4))       # stop 1 ATR, alvo 1 ATR, T 4


def _plano(n=ig.JMAX + 3, p=100.0):
    o = np.full(n, p)
    return o.copy(), o.copy(), o.copy(), o.copy()      # o, h, l, c


def _tab(o, h, l, c, lado=1, atr=1.0, slip=2.0):
    n = len(c)
    valid = np.zeros(n, bool)
    valid[0] = True
    return ig.tabela_lado(o, h, l, c, np.full(n, atr), valid, lado, slip)


# ---- execucao ---------------------------------------------------------------
def test_execucao_estrita():
    o, h, l, c = _plano()
    ex, net, _, _ = _tab(o, h, l, c, 1)          # low(t+1) == preco
    assert not ex[0] and math.isnan(net[CEL, 0])
    ex, _, _, _ = _tab(o, h, l, c, -1)           # high(t+1) == preco
    assert not ex[0]
    l[1] = 99.99
    assert _tab(o, h, l, c, 1)[0][0]
    h[1] = 100.01
    assert _tab(o, h, l, c, -1)[0][0]


def test_alvo_nao_vale_na_barra_da_execucao():
    o, h, l, c = _plano()
    l[1], h[1] = 99.5, 102.0                     # executa e passa o alvo 101
    ex, net, jx, tipo = _tab(o, h, l, c, 1)
    assert ex[0]
    assert tipo[CEL, 0] == ig.TEMPO and jx[CEL, 0] == 5
    assert net[CEL, 0] == pytest.approx(0 - ig.MAKER_BPS - ig.TAKER_BPS)


def test_stop_e_alvo_na_mesma_barra_sai_no_stop():
    o, h, l, c = _plano()
    l[1] = 99.5
    h[2], l[2] = 102.0, 98.9                     # alvo 101 e stop 99 em t+2
    ex, net, jx, tipo = _tab(o, h, l, c, 1)
    assert tipo[CEL, 0] == ig.STOP and jx[CEL, 0] == 2
    assert net[CEL, 0] == pytest.approx(-100 - ig.MAKER_BPS - ig.TAKER_BPS
                                        - 2.0)
    # espelho na venda: stop 101, alvo 99
    o, h, l, c = _plano()
    h[1] = 100.5
    h[2], l[2] = 101.1, 98.0
    ex, net, jx, tipo = _tab(o, h, l, c, -1)
    assert tipo[CEL, 0] == ig.STOP
    assert net[CEL, 0] == pytest.approx(-100 - ig.MAKER_BPS - ig.TAKER_BPS
                                        - 2.0)


def test_gap_alem_do_stop_sai_na_abertura():
    o, h, l, c = _plano()
    l[1] = 99.5
    o[2], h[2], l[2], c[2] = 98.0, 98.0, 97.9, 98.0     # abre abaixo do stop 99
    ex, net, jx, tipo = _tab(o, h, l, c, 1)
    assert tipo[CEL, 0] == ig.STOP and jx[CEL, 0] == 2
    assert net[CEL, 0] == pytest.approx(-200 - ig.MAKER_BPS - ig.TAKER_BPS
                                        - 2.0)


def test_stop_na_barra_da_execucao_sai_no_stop():
    o, h, l, c = _plano()
    o[1], l[1] = 98.0, 98.0                     # executa e ja toca o stop 99
    _, net, jx, tipo = _tab(o, h, l, c, 1)
    assert tipo[CEL, 0] == ig.STOP and jx[CEL, 0] == 1
    assert net[CEL, 0] == pytest.approx(-100 - ig.MAKER_BPS - ig.TAKER_BPS
                                        - 2.0)


def _referencia(o, h, l, c, atr, t, lado, cel, slip):
    """Simulacao escalar independente (barra a barra) de um sinal em t."""
    k, m, T = cel
    P = c[t]
    if not ((l[t + 1] < P) if lado > 0 else (h[t + 1] > P)):
        return None
    S = P - lado * k * atr[t]
    G = None if m is None else P + lado * m * atr[t]

    def r(x, custo):
        return lado * (x - P) / P * 1e4 - ig.MAKER_BPS - custo

    cs = ig.TAKER_BPS + slip
    for j in range(1, T + 2):
        b = t + j
        if j >= 2 and ((o[b] <= S) if lado > 0 else (o[b] >= S)):
            return r(o[b], cs), j, ig.STOP
        if (l[b] <= S) if lado > 0 else (h[b] >= S):
            return r(S, cs), j, ig.STOP
        if j >= 2 and G is not None and ((h[b] > G) if lado > 0
                                         else (l[b] < G)):
            return r(G, ig.MAKER_BPS), j, ig.ALVO
    return r(c[t + T + 1], ig.TAKER_BPS), T + 1, ig.TEMPO


def test_tabela_bate_com_simulacao_escalar():
    rng = np.random.default_rng(7)
    n = 400
    c = 100 * np.exp(np.cumsum(rng.normal(0, 0.004, n)))
    o = np.r_[100.0, c[:-1]] * (1 + rng.normal(0, 0.002, n))
    h = np.maximum(o, c) * (1 + np.abs(rng.normal(0, 0.002, n)))
    l = np.minimum(o, c) * (1 - np.abs(rng.normal(0, 0.002, n)))
    atr = np.full(n, 0.5)
    valid = np.arange(n) < n - ig.JMAX
    for lado in (1, -1):
        ex, net, jx, tipo = ig.tabela_lado(o, h, l, c, atr, valid, lado, 2.0)
        for t in range(0, n - ig.JMAX, 7):
            for ci, cel in enumerate(ig.CELULAS):
                ref = _referencia(o, h, l, c, atr, t, lado, cel, 2.0)
                if ref is None:
                    assert not ex[t]
                    continue
                assert ex[t]
                assert net[ci, t] == pytest.approx(ref[0], abs=1e-3)
                assert (jx[ci, t], tipo[ci, t]) == (ref[1], ref[2])


# ---- causalidade ------------------------------------------------------------
def test_portao_4h_so_com_barra_fechada():
    nb = 16 * 40                                  # 40 barras de 4h
    ts = T0 + np.arange(nb, dtype=np.int64) * BAR
    c = 100 + 0.05 * np.arange(nb)                # alta firme: portao +1
    o = np.r_[c[0], c[:-1]]
    h, l = c + 0.1, c - 0.1
    # ultima 4h: queda enorme a partir da 8a barra dela (ainda aberta antes)
    ini = nb - 16
    c[ini + 8:] = 50.0
    o[ini + 8:] = 50.0
    h[ini + 8:] = 50.1
    l[ini + 8:] = 49.9
    g = ig.portao_4h(ts, o, h, l, c)
    for t in range(ini, ini + 15):                # 4h ainda em formacao
        assert g[t] == 1, t
        gp = ig.portao_4h(ts[:t + 1], o[:t + 1], h[:t + 1], l[:t + 1],
                          c[:t + 1])
        assert gp[t] == g[t]
    assert g[nb - 1] == -1                        # fechou: ai a queda conta


def _serie(n=300, seed=3):
    rng = np.random.default_rng(seed)
    ts = T0 + 6 * 3_600_000 + np.arange(n, dtype=np.int64) * BAR
    c = 100 * np.exp(np.cumsum(rng.normal(0, 0.003, n)))
    o = np.r_[100.0, c[:-1]]
    h = np.maximum(o, c) * 1.001
    l = np.minimum(o, c) * 0.999
    v = rng.lognormal(5, 1, n)
    return ts, o, h, l, c, v


def test_vwap_nao_le_barra_posterior():
    ts, o, h, l, c, v = _serie()
    full = ig.vwap_dia(ts, h, l, c, v)
    for t in range(len(ts)):
        p = ig.vwap_dia(ts[:t + 1], h[:t + 1], l[:t + 1], c[:t + 1],
                        v[:t + 1])
        assert p[t] == pytest.approx(full[t], rel=1e-12)
    # ancorada no dia: primeira barra do dia = preco tipico dela
    i = int(np.flatnonzero(ts % ig.DIA_MS == 0)[0])
    assert full[i] == pytest.approx((h[i] + l[i] + c[i]) / 3)


def test_orb_nao_le_barra_posterior():
    ts, o, h, l, c, v = _serie(n=600, seed=5)
    gate = np.ones(len(ts), np.int8)
    for ini in ig.ORB_INI.values():
        for N in (2, 4):
            full = ig.sinais_orb(ts, h, l, c, gate, ini, N, False)
            assert full.any()
            for t in range(len(ts)):
                p = ig.sinais_orb(ts[:t + 1], h[:t + 1], l[:t + 1],
                                  c[:t + 1], gate[:t + 1], ini, N, False)
                assert p[t] == full[t], (ini, N, t)


def test_orb_faixa_so_das_n_barras():
    n = 200
    ts = T0 + np.arange(n, dtype=np.int64) * BAR      # dia comeca em 00:00
    i0 = 7 * 4                                         # 07:00 UTC
    c = np.full(n, 100.0)
    h, l = c + 0.5, c - 0.5
    h[i0 + 2], c[i0 + 2] = 101.0, 100.8                # rompe a faixa N=2
    s = ig.sinais_orb(ts, h, l, c, np.zeros(n, np.int8), ig.ORB_INI["eu"], 2,
                      False)
    assert s[i0 + 2] == 1 and s.sum() == 1
    # com filtro e portao contra: nada
    s = ig.sinais_orb(ts, h, l, c, np.full(n, -1, np.int8), ig.ORB_INI["eu"],
                      2, True)
    assert not s.any()


# ---- trava ------------------------------------------------------------------
def test_trava_ignora_sinal_com_posicao_aberta():
    n = 20
    fim_c = np.arange(n) + 1
    fim_v = np.arange(n) + 1
    fim_c[0] = 3                                  # sinal em 0 ocupa ate 3
    S = np.array([0, 2, 3, 4, 6])
    D = np.array([1, -1, 1, 1, -1])
    keep = ig.trava(S, D, fim_c, fim_v)
    assert keep.tolist() == [True, False, False, True, True]
    # sinal em 4 ocupa ate 5 (nao executou: t+1); 6 entra
    fim_v[6] = 10
    keep = ig.trava(np.array([4, 5, 6, 9, 10, 11]),
                    np.array([1, 1, -1, 1, 1, 1]), fim_c, fim_v)
    assert keep.tolist() == [True, False, True, False, False, True]


def test_metricas_basicas():
    ex = np.array([True, True, False, True])
    net = np.array([10.0, -30.0, np.nan, 50.0], np.float32)
    fb = np.array([1, 2, 3, 200], np.int64) + 20_000 * 96
    tipo = np.array([ig.ALVO, ig.STOP, -1, ig.TEMPO], np.int8)
    m = ig.metricas(ex, net, fb, tipo)
    assert (m["n_sinais"], m["n_exec"]) == (4, 3)
    assert m["liq_total_bps"] == pytest.approx(30)
    assert m["queda_max_bps"] == pytest.approx(30)
    assert m["frac_alvo"] == pytest.approx(1 / 3)
    # dias: {10-30 = -20} e {50}: tira os dois melhores (so os positivos)
    assert m["sem_2_melhores_dias_total_bps"] == pytest.approx(-20)
    assert m["pct_dias_positivos"] == pytest.approx(0.5)


def test_grade_tem_28_variantes_e_36_celulas():
    assert len(ig._variantes(list(ig.FAMILIAS))) == 28
    assert ig.NC == 36


# ---- placebo casado por quintil de ATR15 ------------------------------------
def test_placebo_sorteia_so_do_quintil_de_atr_do_sinal():
    rng = np.random.default_rng(11)
    n = 4000
    ts = T0 + np.arange(n, dtype=np.int64) * BAR            # tudo em H1
    vol = np.where((np.arange(n) // 400) % 2, 0.008, 0.001)  # calmo/agitado
    c = 100 * np.exp(np.cumsum(rng.normal(0, 1, n) * vol))
    o = np.r_[100.0, c[:-1]]
    h = np.maximum(o, c) * (1 + vol / 2)
    l = np.minimum(o, c) * (1 - vol / 2)
    cols = {"ts": ts, "open": o, "high": h, "low": l, "close": c,
            "volume": np.ones(n)}
    fx = ig.faixas(int(ts[-1]) + BAR)
    pre = ig.prepara_moeda(cols, fx)
    q, pools = pre["qatr"], pre["pools_q"][0]
    tam = [len(p) for p in pools]
    assert min(tam) > 0.18 * sum(tam) and max(tam) < 0.22 * sum(tam)
    # sinais so em barras de ATR alto (quintil 4)
    sinais = rng.choice(pools[4], 60, replace=False)
    cmax = np.bincount(q[sinais], minlength=ig.NQ)
    assert cmax.tolist() == [0, 0, 0, 0, 60]
    Rq = ig.sorteia(pools, cmax, np.random.default_rng(1), 200)
    assert all(R is None for R in Rq[:4])
    assert Rq[4].shape == (200, 60)
    assert (q[Rq[4]] == 4).all()
    rel = pre["atr"] / c
    assert rel[Rq[4]].min() >= rel[pools[3]].max()


# ---- Fase 2b: familia hora (controle do ORB) ---------------------------------
def _dia_eua(gate_val, n=24 * 4 * 2):
    """Dois dias de barras 15m desde 00:00 UTC; portao constante."""
    ts = T0 + np.arange(n, dtype=np.int64) * BAR
    return ts, np.full(n, gate_val, np.int8)


@pytest.mark.parametrize("N,hh,mm", [(2, 13, 45), (4, 14, 15)])
def test_hora_sinal_na_ultima_barra_da_faixa_na_direcao_do_portao(N, hh, mm):
    ini = ig.ORB_INI["eua"]
    for g in (1, -1):
        ts, gate = _dia_eua(g)
        s = ig.sinais_hora(ts, gate, ini, N)
        idx = np.flatnonzero(s)
        assert len(idx) == 2                            # um por dia
        for i in idx:
            assert ts[i] % ig.DIA_MS == (hh * 60 + mm) * 60_000
            assert s[i] == g
    # portao neutro: nada
    ts, gate = _dia_eua(0)
    assert not ig.sinais_hora(ts, gate, ini, N).any()
    # o portao que vale e o da propria barra do sinal
    ts, gate = _dia_eua(0)
    j = int(np.flatnonzero(ts % ig.DIA_MS == (hh * 60 + mm) * 60_000)[0])
    gate[j] = -1
    s = ig.sinais_hora(ts, gate, ini, N)
    assert s[j] == -1 and np.count_nonzero(s) == 1
    # faixa com buraco: o dia nao conta
    ts, gate = _dia_eua(1)
    k = int(np.flatnonzero(ts % ig.DIA_MS == ini)[0])
    ts2, g2 = np.delete(ts, k + 1), np.delete(gate, k + 1)
    assert np.count_nonzero(ig.sinais_hora(ts2, g2, ini, N)) == 1


def test_hora_e_familia_via_gera_sinais():
    ts, gate = _dia_eua(-1)
    n = len(ts)
    p = np.full(n, 100.0)
    out = ig.gera_sinais(ts, p, p + 1, p - 1, p, np.ones(n), np.ones(n),
                         gate, list(ig.FAMILIAS["hora"]))
    for N, nm in ((2, "hora_eua_n2_f4h"), (4, "hora_eua_n4_f4h")):
        ref = ig.sinais_hora(ts, gate, ig.ORB_INI["eua"], N)
        assert (out[nm] == ref).all() and ref.any()


@pytest.fixture
def tempos_restaurados():
    yield
    ig.configura_tempos((4, 16, 32))


def test_tempos_refaz_a_grade(tempos_restaurados):
    ig.configura_tempos([96, 32, 64])
    assert ig.TEMPOS == (32, 64, 96)
    assert ig.NC == 36 and ig.JMAX == 97
    assert {T for _, _, T in ig.CELULAS} == {32, 64, 96}
    # tabela usa os tempos novos: saida por tempo em t + 1 + T
    n = ig.JMAX + 3
    o, h, l, c = _plano(n)
    l[1] = 99.5
    c[1 + 96] = 101.0
    ci = ig.CELULAS.index((1.0, None, 96))
    _, net, jx, tipo = _tab(o, h, l, c, 1)
    assert tipo[ci, 0] == ig.TEMPO and jx[ci, 0] == 97
    assert net[ci, 0] == pytest.approx(100 - ig.MAKER_BPS - ig.TAKER_BPS)
    with pytest.raises(SystemExit):
        ig.configura_tempos([200])
    with pytest.raises(SystemExit):
        ig.configura_tempos([0])


def test_dump_traz_bruto_execucao_e_mes(tmp_path):
    t = int(T0 // BAR) + 13 * 4 + 3                    # barra das 13:45
    R = {"moeda": np.array([0, 0], np.int8),
         "tbar": np.array([t, t + 96], np.int32),
         "dir": np.array([1, -1], np.int8), "per": np.array([0, 0], np.int8),
         "ses": np.array([0, 0], np.int8), "ex": np.array([True, False]),
         "net": np.array([10.0, np.nan], np.float32),
         "jx": np.array([33, 1], np.int8),
         "tipo": np.array([ig.STOP, -1], np.int8)}
    R["fim_bar"] = R["tbar"].astype(np.int64) + R["jx"]
    p = tmp_path / "d.csv"
    assert ig.grava_dump(p, R, ["ETHUSDT"], "hora_eua_n2_f4h", 2.0) == 2
    import csv
    rows = list(csv.DictReader(p.open()))
    r = rows[0]
    assert r["variante"] == "hora_eua_n2_f4h" and r["moeda"] == "ETHUSDT"
    assert r["sinal_fecha_utc"] == "2025-01-01 14:00"
    assert r["exec_barra_abre_utc"] == "2025-01-01 14:00"
    assert r["saida_fecha_utc"] == "2025-01-01 22:15"
    assert r["mes"] == "2025-01" and r["saida"] == "stop"
    assert float(r["liq_bps"]) == pytest.approx(10.0)
    assert float(r["bruto_bps"]) == pytest.approx(
        10.0 + ig.MAKER_BPS + ig.TAKER_BPS + 2.0)
    assert rows[1]["executou"] == "0" and rows[1]["bruto_bps"] == ""
