# tests/test_lateral_desvio.py — sandbox, briefing de 29/11/2026 (setup
# lateral: desvio da media no regime sem tendencia). Testes de CORRECAO do
# codigo (causalidade, preenchimento, regras de regime, placebos,
# complementaridade). Nenhum criterio de decisao mora aqui.
import csv
import random

import pytest

from backtest import kis_refino as kr
from backtest import lateral_desvio as ld
from backtest.candle_store import connect
from tests.test_kis_saida import _store
from tests.test_sem_travas_de_estudo import _store_1h

H4 = 14_400_000
H = 3_600_000
T0 = 1_704_067_200_000                     # 2024-01-01 00:00 UTC
NAN = float("nan")


def _cn(n, bar, seed=3, vol=0.01):
    rnd, p, out = random.Random(seed), 100.0, []
    for k in range(n):
        o = p
        p = max(1.0, p * (1 + rnd.gauss(0.0, vol)))
        out.append({"ts": T0 + k * bar, "open": o, "close": p,
                    "high": max(o, p) * (1 + abs(rnd.gauss(0, vol / 3))),
                    "low": min(o, p) * (1 - abs(rnd.gauss(0, vol / 3)))})
    return out


def _agrega_4h(c1):
    """4h a partir do 1h (blocos completos alinhados)."""
    out = []
    for a in range(0, len(c1) - 3, 4):
        b = c1[a:a + 4]
        out.append({"ts": b[0]["ts"], "open": b[0]["open"],
                    "close": b[-1]["close"], "high": max(x["high"] for x in b),
                    "low": min(x["low"] for x in b)})
    return out


def _eq(a, b):
    """Igualdade com nan == nan."""
    return all((x == y) or (x != x and y != y) for x, y in zip(a, b)) and \
        len(a) == len(b)


ESC = {"4h": kr.escala("4h"), "1h": kr.escala("1h")}


def _dados(tf, n4=900, seed=3):
    c1 = _cn(n4 * 4, H, seed=seed, vol=0.006)
    c4 = _agrega_4h(c1)
    return (c4 if tf == "4h" else c1), c4


def _prefixo(cndl, c4, m, bar):
    """As m primeiras barras do tf e o 4h FECHADO ate o fechamento da
    barra m-1."""
    fecha = cndl[m - 1]["ts"] + bar
    return cndl[:m], [c for c in c4 if c["ts"] + H4 <= fecha]


# ---- 1. prefixo: sinal, regime e saidas causais ------------------------------
@pytest.mark.parametrize("tf", ["4h", "1h"])
def test_prefixo_sinal_regime_e_saidas_identicos(tf):
    cndl, c4 = _dados(tf)
    esc = ESC[tf]
    bar = esc["bar_ms"]
    cheia = ld.Serie(cndl, c4, bar)
    n = len(cndl)
    assert sum(ld.lateral(x) for x in cheia.incl) > 50      # ha lateral
    jan = (T0, T0 + 10 ** 13)
    cels = [{"nome": "x", "N": 21, "k": 1.5, "S": 2.0, "R": R}
            for R in (None, "sai", "contra")]
    tr_cheia = [ld.trades_serie(cheia, ld.candidatos(cheia, 21, 1.5), c,
                                "novo", n, esc, jan, "X") for c in cels]
    assert len(tr_cheia[0]) > 10
    rnd = random.Random(5)
    for m in sorted(rnd.sample(range(300, n), 12)) + [n - 1]:
        cv, c4v = _prefixo(cndl, c4, m, bar)
        p = ld.Serie(cv, c4v, bar)
        assert _eq(p.incl, cheia.incl[:m]), f"regime difere no prefixo {m}"
        assert _eq(p.atr, cheia.atr[:m])
        for N in ld.NS:
            assert _eq(p.ema[N], cheia.ema[N][:m])
        for N in ld.NS:
            for k in ld.KS:
                cp = list(ld.candidatos(p, N, k))
                cc = [x for x in ld.candidatos(cheia, N, k) if abs(x) <= m]
                assert cp == cc, f"sinal difere no prefixo {m} (N {N} k {k})"
        ult = cv[-1]["ts"]
        for cel, tc in zip(cels, tr_cheia):
            tp = ld.trades_serie(p, ld.candidatos(p, 21, 1.5), cel, "novo",
                                 m, esc, jan, "X")
            A = {t["ts"]: (t["execs"], t["ret6"]) for t in tp
                 if t["execs"][-1][3] != "fim"}
            B = {t["ts"]: (t["execs"], t["ret6"]) for t in tc
                 if t["execs"][-1][0] <= ult and t["execs"][-1][3] != "fim"}
            assert A == B, f"saidas diferem no prefixo {m} ({cel['R']})"


def test_regime_le_o_4h_fechado():
    """1h das 00:00..02:00 usa o 4h das 20:00 da vespera; o 1h das 03:00
    (fecha 04:00) ja usa o 4h das 00:00; 4h usa a propria barra."""
    c4 = _cn(60, H4, seed=2)
    inc = ld.inclinacoes(c4, [c["close"] for c in c4])
    ts = [c4[40]["ts"] + h * H for h in range(8)]
    r = ld.regime_tf(ts, H, c4)
    assert list(r) == [inc[39]] * 3 + [inc[40]] * 4 + [inc[41]]
    assert len(set(r)) == 3
    r4 = ld.regime_tf([c["ts"] for c in c4], H4, c4)
    assert _eq(r4, [NAN if x is None else x for x in inc])


# ---- 2. preenchimento ------------------------------------------------------------
def _v(barras):
    return ld.Velas([{"ts": T0 + k * H4, "open": o, "high": h, "low": l,
                      "close": c} for k, (o, h, l, c) in enumerate(barras)])


def _sim(barras, sg, ema_val, S=2.0, R=None, incl=None, teto=256):
    v = _v(barras)
    ema = ld.array("d", [ema_val] * len(barras))
    incl = incl or ld.array("d", [0.0] * len(barras))
    return ld.simula(v, 0, len(barras) - 1, sg, 100.0, 1.0, S, ema, incl, R,
                     teto)


def test_gap_alem_do_stop_preenche_no_open():
    # LONG em 100, ATR 1, S 2 -> stop 98; abre em 97 (gap) -> preenche 97
    ex, _mfe, mae = _sim([(100, 100, 100, 100), (97, 97.5, 96, 97)], 1.0,
                         150.0)
    assert ex[0][2] == 97 and ex[0][4] == "stop" and ex[0][1] == -3.0
    assert mae == 3.0
    # SHORT: stop 102; abre em 103.5 -> preenche 103.5
    ex, _a, _b = _sim([(100, 100, 100, 100), (103.5, 104, 103, 103.8)], -1.0,
                      50.0)
    assert ex[0][2] == 103.5 and ex[0][4] == "stop"
    # sem gap: no nivel
    ex, _a, _b = _sim([(100, 100, 100, 100), (99, 99.5, 97, 98.5)], 1.0,
                      150.0)
    assert ex[0][2] == 98.0


def test_stop_e_alvo_na_mesma_barra_sai_no_stop():
    ex, _a, _b = _sim([(100, 100, 100, 100), (100, 103, 97, 101)], 1.0, 102.0)
    assert ex[0][4] == "stop" and ex[0][2] == 98.0


def test_alvo_no_nivel_ou_no_open():
    ex, _a, _b = _sim([(100, 100, 100, 100), (100.5, 102.5, 100, 101)], 1.0,
                      102.0)
    assert (ex[0][4], ex[0][2]) == ("alvo", 102.0)
    ex, _a, _b = _sim([(100, 100, 100, 100), (103, 104, 102.5, 103)], 1.0,
                      102.0)
    assert (ex[0][4], ex[0][2]) == ("alvo", 103.0)      # open ja passou
    ex, _a, _b = _sim([(100, 100, 100, 100), (99, 99.5, 97.5, 98)], -1.0,
                      98.0)
    assert (ex[0][4], ex[0][2]) == ("alvo", 98.0)


def test_alvo_e_a_ema_da_barra_anterior():
    v = _v([(100, 100, 100, 100), (100, 101, 99.5, 100.5),
            (100.5, 101.6, 100, 101)])
    ema = ld.array("d", [101.5, 101.8, 90.0])
    incl = ld.array("d", [0.0] * 3)
    ex, _a, _b = ld.simula(v, 0, 2, 1.0, 100.0, 1.0, 3.0, ema, incl, None,
                           256)
    # barra 1: alvo = ema[0] 101.5 (high 101: nao); barra 2: alvo = ema[1]
    # 101.8 (high 101.6: nao) -> fim. Ler ema[j] daria alvo 90 na barra 2.
    assert ex[0][4] == "fim" and ex[0][0] == 2


# ---- 3. regime: tres regras -----------------------------------------------------
def test_tres_regras_de_regime_saem_em_indices_diferentes():
    n = 20
    barras = [(100, 100.2, 99.8, 100)] * n
    # LONG: lateral ate 4, sai da lateral A FAVOR em 5..7 (+0,03), CONTRA em
    # 8.. (-0,03)
    incl = ld.array("d", [0.0] * 5 + [0.03] * 3 + [-0.03] * (n - 8))
    res = {R: _sim(barras, 1.0, 150.0, S=5.0, R=R, incl=incl, teto=15)[0][0]
           for R in ld.RS}
    assert (res["sai"][0], res["sai"][4]) == (5, "regime")
    assert (res["contra"][0], res["contra"][4]) == (8, "regime")
    assert (res["mantem"][0], res["mantem"][4]) == (15, "teto")
    # SHORT espelhado: contra = inclinacao >= +0,02
    incl = ld.array("d", [0.0] * 5 + [-0.03] * 3 + [0.03] * (n - 8))
    res = {R: _sim(barras, -1.0, 50.0, S=5.0, R=R, incl=incl, teto=15)[0][0]
           for R in ld.RS}
    assert [res[R][0] for R in ld.RS] == [5, 15, 8]
    # warmup (nan) fora do regime: sai sai, contra nao
    incl = ld.array("d", [0.0] * 3 + [NAN] * (n - 3))
    res = {R: _sim(barras, 1.0, 150.0, S=5.0, R=R, incl=incl)[0][0]
           for R in ld.RS}
    assert res["sai"][0] == 3 and res["contra"][4] == "fim"


def test_uma_posicao_por_moeda_e_reentrada_na_barra_seguinte():
    cndl, c4 = _dados("4h", n4=700, seed=9)
    s = ld.Serie(cndl, c4, H4)
    cel = {"nome": "x", "N": 21, "k": 1.5, "S": 3.0, "R": None}
    tr = ld.trades_serie(s, ld.candidatos(s, 21, 1.5), cel, "novo", s.v.n,
                         ld.kr.escala("4h"), (T0, T0 + 10 ** 13), "X")
    idx = {c["ts"]: i for i, c in enumerate(cndl)}
    sai_ant = -1
    for t in tr:
        i = idx[t["ts"]]
        assert i > sai_ant                       # nunca sobrepoe
        sai_ant = idx[t["execs"][-1][0]]
    assert len(tr) > 20


# ---- 4. placebos -----------------------------------------------------------------
def _tr(n, seed):
    rnd = random.Random(seed)
    return [{"long": rnd.random() < 0.5, "ret10": rnd.gauss(0, 50),
             "sym": f"S{rnd.randrange(4)}"} for _ in range(n)]


def test_placebo_portao_preserva_lado_e_e_o_placebo_t2():
    ctrl, cel = _tr(200, 1), _tr(60, 2)
    for sd in range(5):
        kept = ld._sorteio_portao(ctrl, cel, random.Random(sd))
        for lado in (True, False):
            assert sum(t["long"] is lado for t in kept) == \
                sum(t["long"] is lado for t in cel)
    tots = ld.placebo_portao(ctrl, cel)
    assert tots == kr.placebo_t2(ctrl, cel)
    for sd, tot in zip(ld.SEMENTES, tots):         # mesmo sorteio exposto
        kept = ld._sorteio_portao(ctrl, cel, random.Random(sd))
        assert sum(t["ret10"] for t in kept) == pytest.approx(tot, abs=1e-9)
    assert ld.placebo_portao(ctrl, cel) == ld.placebo_portao(ctrl, cel)
    assert ld.placebo_portao(cel, ctrl) is None       # celula > controle


def test_placebo_sinal_preserva_moeda_e_lado_e_reproduz():
    cndl, c4 = _dados("4h", n4=700, seed=4)
    s = ld.Serie(cndl, c4, H4)
    esc = kr.escala("4h")
    jan = (T0, T0 + 10 ** 13)
    pl = ld.pool_lateral(s, "novo", s.v.n, esc, jan)
    pL, pS = pl[("NOVO", 21, True)], pl[("NOVO", 21, False)]
    assert len(pL) > 20 and len(pS) > 20
    cnt = {("A", True): 7, ("A", False): 5, ("B", True): 3}
    pools = {("A", True): pL, ("A", False): pS, ("B", True): pL,
             ("B", False): pS}
    for sd in range(4):
        sor, rep = ld._sorteio_sinal(pools, cnt, random.Random(sd))
        got = {}
        for sym, i, lg in sor:
            got[(sym, lg)] = got.get((sym, lg), 0) + 1
            assert i in (pL if lg else pS)
        assert got == cnt and rep == 0
    cel = {"nome": "x", "N": 21, "k": 2.0, "S": 2.0, "R": "sai"}
    args = ({"A": s, "B": s}, pools, cnt, cel, {"A": s.v.n, "B": s.v.n}, esc)
    a, ra = ld.placebo_sinal(*args)
    b, rb = ld.placebo_sinal(*args)
    assert a == b and ra == rb == 0
    assert len(a) == len(ld.SEMENTES) and len(set(a)) > 1


@pytest.mark.parametrize("tf", ["4h", "1h"])
def test_placebo_sinal_sorteia_do_lado_certo_da_media(tf):
    """Nenhum LONG sorteado com close >= EMA(N), nenhum SHORT com close <=
    EMA(N). Mutacao: o pool antigo (sem lado) reprova."""
    cndl, c4 = _dados(tf, n4=700, seed=6)
    s = ld.Serie(cndl, c4, ESC[tf]["bar_ms"])
    pl = ld.pool_lateral(s, "novo", s.v.n, ESC[tf], (T0, T0 + 10 ** 13))
    for N in ld.NS:
        pools = {("A", lg): pl.get(("NOVO", N, lg), ()) for lg in (True,
                                                                   False)}
        cnt = {("A", True): len(pools[("A", True)]),
               ("A", False): len(pools[("A", False)])}
        assert min(cnt.values()) > 5
        for sd in range(3):
            sor, rep = ld._sorteio_sinal(pools, cnt, random.Random(sd))
            assert rep == 0 and len(sor) == sum(cnt.values())
            for _sym, i, lg in sor:
                c, e = s.v.c[i], s.ema[N][i]
                assert (c < e) if lg else (c > e), (N, i, lg)


def test_placebo_sinal_repoe_so_onde_o_pool_e_menor():
    pools = {("A", True): ld.array("q", [10, 11]), ("A", False):
             ld.array("q", [20, 21, 22, 23])}
    cnt = {("A", True): 5, ("A", False): 3}
    sor, rep = ld._sorteio_sinal(pools, cnt, random.Random(1))
    assert rep == 1
    lng = [i for _s, i, lg in sor if lg]
    sht = [i for _s, i, lg in sor if not lg]
    assert len(lng) == 5 and set(lng) <= {10, 11}
    assert len(sht) == 3 and len(set(sht)) == 3      # sem reposicao


# ---- 5. complementaridade --------------------------------------------------------
def _d(k):
    return f"2025-01-{k:02d}"


def test_correlacao_conhecida_e_intersecao():
    a = {_d(k + 1): x for k, x in enumerate([1, 0, -1, 0])}
    b = {_d(k + 1): x for k, x in enumerate([1, 1, -1, -1])}
    a["2024-12-30"] = 99.0                     # so em A: fora da intersecao
    b["2025-01-20"] = -77.0                    # so em B
    co = ld.complementa(a, b, ("2024-01-01", "2026-01-01"))
    assert co["n_dias"] == 4 and co["dia_ini"] == _d(1)
    assert co["corr"] == pytest.approx(2 / 8 ** 0.5)
    b2 = {k: 2 * v + 3 for k, v in a.items()}
    assert ld.complementa(a, b2, ("2024-01-01", "2026-01-01"))["corr"] == \
        pytest.approx(1.0)
    b3 = {k: -v for k, v in a.items()}
    assert ld.complementa(a, b3, ("2024-01-01", "2026-01-01"))["corr"] == \
        pytest.approx(-1.0)
    # faixa do periodo corta o comeco
    co = ld.complementa(a, b, (_d(2), _d(31)))
    assert co["n_dias"] == 3


def test_banca_somada_e_meses_em_que_o_kis_perdeu():
    a = {"2025-01-01": 10.0, "2025-01-02": -5.0, "2025-02-01": 20.0}
    b = {"2025-01-01": -30.0, "2025-01-02": 10.0, "2025-02-01": 5.0}
    co = ld.complementa(a, b, ("2025-01-01", "2025-12-31"))
    assert co["meses_kis_neg"] == "2025-01" and co["n_meses_kis_neg"] == 1
    assert co["kis_usd_meses_neg"] == -20.0 and co["cel_usd_meses_neg"] == 5.0
    assert co["soma_ret_pct"] == pytest.approx(100 * 10 / 20000)
    assert co["soma_dd_usd"] == pytest.approx(20.0)      # 20000 -> 19980
    assert co["kis_dd_usd"] == pytest.approx(30.0)
    assert co["kis_dias_abaixo"] == 3 and co["soma_dias_abaixo"] == 2


def test_deltas_do_diario_comecam_na_banca_inicial():
    d = ld.deltas_diario([("2025-01-01", 10010.0), ("2025-01-02", 10000.0)])
    assert d == {"2025-01-01": 10.0, "2025-01-02": -10.0}


# ---- 6. ponta a ponta --------------------------------------------------------------
SYMS = ["BTCUSDT", "ETHUSDT"]


@pytest.fixture(scope="module")
def db(tmp_path_factory):
    p = tmp_path_factory.mktemp("ld") / "c.db"
    _store(p, SYMS, "2026-11-20")
    _store_1h(p, SYMS, "2026-11-20")
    return str(p)


def _kis_csv(path, celula=ld.KIS_FINAL):
    from backtest import carteira as cart
    rnd = random.Random(1)
    with open(path, "w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=cart.DiarioUnico.CAMPOS)
        w.writeheader()
        for per, ini, n in (("H1", "2024-08-27", 360), ("H2", "2025-08-27",
                                                        360),
                            ("NOVO", "2026-09-01", 70)):
            b = 10000.0
            d0 = ks_ms(ini)
            for k in range(n):
                b += rnd.gauss(0, 20)
                w.writerow({"celula": celula, "periodo": per,
                            "data": ld._iso(d0 + k * 86_400_000)[:10],
                            "banca_usd": f"{b:.4f}"})


def ks_ms(iso):
    return ld._ms(iso)


@pytest.mark.parametrize("tf", ["4h", "1h"])
def test_ponta_a_ponta(tf, db, tmp_path):
    kis = tmp_path / "kis.csv"
    _kis_csv(kis)
    assert ld.main(["--tf", tf, "--store", db, "--symbols", *SYMS,
                    "--kis-diario", str(kis), "--logs", str(tmp_path),
                    "--sem-guarda-relogio"]) == 0
    log = next(tmp_path.glob("lateral_desvio_2*.log")).read_text()
    assert f"| tf {tf} |" in log
    assert log.rstrip().splitlines()[-1].startswith("caveat")
    rs = list(csv.DictReader(open(next(tmp_path.glob(
        "lateral_desvio_resumo_*.csv")))))
    assert len(rs) == 48 * 3
    reg = [r for r in rs if r["R"] != "-"]
    assert all(r["ps_media"] for r in reg if r["n"] != "0")
    co = list(csv.DictReader(open(next(tmp_path.glob(
        "lateral_desvio_compl_*.csv")))))
    assert len(co) == 48 * 3 and any(r["corr"] for r in co)
    assert next(tmp_path.glob("carteira_LATERAL_*.csv")).stat().st_size > 0
    assert sum(int(r["n"]) for r in rs) > 0


def test_aborta_sem_a_celula_final(db, tmp_path):
    kis = tmp_path / "kis.csv"
    _kis_csv(kis, celula="k2_p0_t0")
    with pytest.raises(SystemExit, match="k3_p3-6_f50-25_t0 ausente"):
        ld.main(["--store", db, "--kis-diario", str(kis), "--logs",
                 str(tmp_path), "--sem-guarda-relogio"])
    assert not list(tmp_path.glob("lateral_desvio_*"))


def test_detector_de_vazamento(db, tmp_path, monkeypatch):
    kis = tmp_path / "kis.csv"
    _kis_csv(kis)
    monkeypatch.setattr(ld, "conecta_com_teto", lambda s, t: connect(s))
    with pytest.raises(SystemExit, match="view deixou passar candle"):
        ld.main(["--end", "2026-10-01", "--store", db, "--symbols", *SYMS,
                 "--kis-diario", str(kis), "--logs", str(tmp_path),
                 "--sem-guarda-relogio"])


def test_tf_agregado_recusado():
    with pytest.raises(SystemExit):
        ld.parser().parse_args(["--tf", "12h", "--kis-diario", "x"])
