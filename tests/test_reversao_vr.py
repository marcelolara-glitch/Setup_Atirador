# tests/test_reversao_vr.py — sandbox, briefing de 29/11/2026 (reversao por
# variance ratio). Testes de CORRECAO do instrumento (VR e z* de Lo-MacKinlay,
# beta causal, cesta sem a moeda, ponta a ponta). Nenhum criterio de decisao
# mora aqui.
import csv
import math
import random

import pytest

from backtest import reversao_vr as rv
from backtest.candle_store import connect, upsert_candles
from tests.test_lateral_desvio import _kis_csv

H = 3_600_000
NAN = float("nan")


def _rw(n=20_000, seed=3):
    rnd = random.Random(seed)
    return [rnd.gauss(0.0, 0.01) for _ in range(n)]


def _ar1(phi, n=20_000, seed=7):
    rnd, x, out = random.Random(seed), 0.0, []
    for _ in range(n):
        x = phi * x + rnd.gauss(0.0, 0.01)
        out.append(x)
    return out


# ------------------------------------------------------- variance ratio -----
@pytest.mark.parametrize("q", [4, 24])
def test_passeio_aleatorio_vr_perto_de_1(q):
    vr, z = rv.variance_ratio(_rw(), q)
    assert abs(vr - 1) < 0.05
    assert abs(z) < 1.96


def test_z_calibrado_no_passeio_aleatorio():
    """Teste a 95%: em 100 passeios de 2.000 passos, |z*| > 1,96 em ~5%.
    (Uma semente isolada reprova 5% das vezes por construcao: a semente 7
    da z*(4) = -2,17. Este teste nao depende da semente.)"""
    for q in (4, 24):
        rej = sum(abs(rv.variance_ratio(_rw(2_000, 1_000 + s), q)[1]) > 1.96
                  for s in range(100))
        assert 1 <= rej <= 12, (q, rej)


def test_ar1_negativo_reverte():
    vr, z = rv.variance_ratio(_ar1(-0.2), 4)
    assert vr < 0.9
    assert z < -1.96


def test_ar1_positivo_tende():
    vr, z = rv.variance_ratio(_ar1(+0.2), 4)
    assert vr > 1.1
    assert z > 1.96


def _vr_oraculo(x, q):
    """Lo-MacKinlay escrito ao pe da letra sobre o log-preco p_0..p_T."""
    T = len(x)
    p = [0.0]
    for v in x:
        p.append(p[-1] + v)
    mu = (p[T] - p[0]) / T
    sa = sum((p[k] - p[k - 1] - mu) ** 2 for k in range(1, T + 1)) / (T - 1)
    m = q * (T - q + 1) * (1 - q / T)
    sc = sum((p[k] - p[k - q] - q * mu) ** 2 for k in range(q, T + 1)) / m
    vr = sc / sa
    den = sum((p[k] - p[k - 1] - mu) ** 2 for k in range(1, T + 1)) ** 2
    th = 0.0
    for j in range(1, q):
        d = T * sum((p[k] - p[k - 1] - mu) ** 2 *
                    (p[k - j] - p[k - j - 1] - mu) ** 2
                    for k in range(j + 1, T + 1)) / den
        th += (2 * (q - j) / q) ** 2 * d
    return vr, math.sqrt(T) * (vr - 1) / math.sqrt(th)


@pytest.mark.parametrize("q", [4, 24])
def test_vr_bate_com_oraculo(q):
    x = _ar1(-0.1, n=300, seed=3)
    vr, z = rv.variance_ratio(x, q)
    vo, zo = _vr_oraculo(x, q)
    assert vr == pytest.approx(vo, rel=1e-9)
    assert z == pytest.approx(zo, rel=1e-9)


def test_z_homocedastico_bate_com_a_variancia_assintotica():
    """Ruido iid: z* ~ sqrt(T)(VR-1)/sqrt(2(2q-1)(q-1)/(3q)) (Lo-MacKinlay
    eq. 14), conta independente da do theta robusto."""
    x, q = _rw(), 24
    vr, z = rv.variance_ratio(x, q)
    z_hom = math.sqrt(len(x)) * (vr - 1) / math.sqrt(
        2 * (2 * q - 1) * (q - 1) / (3 * q))
    assert z == pytest.approx(z_hom, rel=0.1)


def test_vr_serie_curta_ou_constante():
    assert all(v != v for v in rv.variance_ratio([0.01] * 7, 4))
    assert all(v != v for v in rv.variance_ratio([0.01] * 100, 4))


# ------------------------------------------------------------ beta ----------
def _xy(n=1_500, seed=5, beta=1.3):
    rnd = random.Random(seed)
    x = [rnd.gauss(0, 0.01) for _ in range(n)]
    y = [beta * a + rnd.gauss(0, 0.005) for a in x]
    for i in (800, 801, 1_100):                       # buracos
        y[i] = NAN
    return rv.array("d", y), rv.array("d", x)


@pytest.mark.parametrize("t", [720, 721, 900, 1_101, 1_499])
def test_beta_causal(t):
    """Beta da hora t na serie inteira = no prefixo ate t (exclusivo) com o
    resto (hora t inclusive) trocado por lixo."""
    y, x = _xy()
    cheio = rv.betas(y, x)
    rnd = random.Random(t)
    y2, x2 = rv.array("d", y), rv.array("d", x)
    for i in range(t, len(y)):
        y2[i], x2[i] = rnd.gauss(0, 1), rnd.gauss(0, 1)
    assert rv.betas(y2, x2)[t] == cheio[t]
    assert cheio[t] == pytest.approx(1.3, abs=0.1)


def test_beta_inicio_da_serie_fora():
    y, x = _xy()
    b = rv.betas(y, x)
    assert all(v != v for v in b[:720]) and b[720] == b[720]
    y[:100] = rv.array("d", [NAN] * 100)             # moeda lista mais tarde
    b = rv.betas(y, x)
    assert all(v != v for v in b[:820]) and b[820] == b[820]


def test_beta_poucos_pares_fora():
    y, x = _xy()
    for i in range(300, 720):                       # sobram 300 < 360
        y[i] = NAN
    assert rv.betas(y, x)[720] != rv.betas(y, x)[720]


# ------------------------------------------------------------ cesta ---------
def test_residuo_da_copia_da_cesta_e_zero():
    rnd = random.Random(2)
    n = 1_000
    a = rv.array("d", (rnd.gauss(0, .01) for _ in range(n)))
    b = rv.array("d", (rnd.gauss(0, .01) for _ in range(n)))
    c = rv.array("d", ((u + v) / 2 for u, v in zip(a, b)))
    soma, cont = rv.cesta([a, b, c])
    bm = rv.cesta_sem(c, soma, cont)
    bt = rv.betas(c, bm)
    rs = rv.residuo(c, bm, bt)
    ok = [x for x in rs if x == x]
    assert len(ok) == n - 720
    assert max(abs(x) for x in ok) < 1e-12


def test_cesta_ignora_moeda_sem_retorno():
    a = rv.array("d", [0.01, NAN, 0.03])
    b = rv.array("d", [0.03, 0.02, NAN])
    soma, cont = rv.cesta([a, b])
    assert list(cont) == [2, 1, 1]
    bm = rv.cesta_sem(a, soma, cont)
    assert bm[0] == pytest.approx(0.03) and bm[1] != bm[1] and bm[2] != bm[2]


def test_log_retornos_buraco_descartado():
    c = [{"ts": k * H, "close": 100.0 + k} for k in (0, 1, 2, 4, 5)]
    r, bur, des = rv.log_retornos(c, 0, 6)
    assert bur == 1 and des == 0
    assert r[0] != r[0] and r[3] != r[3] and r[4] != r[4]
    assert r[1] == pytest.approx(math.log(101 / 100))
    assert r[5] == pytest.approx(math.log(105 / 104))


def test_spearman_e_mes_seguinte():
    assert rv.spearman([1, 2, 3, 4], [10, 20, 30, 40]) == pytest.approx(1)
    assert rv.spearman([1, 2, 3, 4], [4, 3, 2, 1]) == pytest.approx(-1)
    assert rv._postos([5, 1, 5, 3]) == [3.5, 1.0, 3.5, 2.0]
    assert rv.mes_seguinte("2025-12") == "2026-01"
    assert rv.mes_seguinte("2026-08") == "2026-09"


# ------------------------------------------------------- ponta a ponta ------
SYMS = ["BTCUSDT", "ETHUSDT", "SOLUSDT"]


@pytest.fixture(scope="module")
def db(tmp_path_factory):
    p = tmp_path_factory.mktemp("rv") / "c.db"
    conn = connect(p)
    rnd = random.Random(11)
    ini, fim = rv._ms("2024-07-01"), rv._ms("2026-11-20")
    for k, s in enumerate(SYMS):
        px, ts, cs = 100.0, ini, []
        while ts < fim:
            if not (s == "ETHUSDT" and rv._ms("2025-03-01") <= ts <
                    rv._ms("2025-03-01") + 3 * H):        # buraco de 3 h
                px *= math.exp(rnd.gauss(0, 0.01))
                cs.append({"ts": ts, "open": px, "high": px, "low": px,
                           "close": px, "volume": 1.0})
            ts += H
        upsert_candles(conn, s, "1h", cs)
    conn.close()
    return str(p)


def test_ponta_a_ponta(db, tmp_path):
    kis = tmp_path / "kis.csv"
    _kis_csv(kis)
    assert rv.main(["--store", db, "--symbols", *SYMS, "--kis-diario",
                    str(kis), "--logs", str(tmp_path),
                    "--sem-guarda-relogio"]) == 0
    log = next(tmp_path.glob("reversao_vr_2*.log")).read_text()
    assert log.rstrip().splitlines()[-1].startswith("caveat")
    assert "buracos (vela sem a anterior a 1h; retorno descartado): 1" in log
    assert "persistencia VR(m) x VR(m+1)" in log
    um = list(csv.DictReader(open(next(tmp_path.glob("reversao_vr_2*.csv")))))
    assert set(um[0]) == set(rv.CAMPOS_MES)
    assert {r["serie"] for r in um} == {"preco", "residuo"}
    assert all(r["beta_medio"] == "" for r in um if r["serie"] == "preco")
    assert any(r["beta_medio"] for r in um if r["serie"] == "residuo")
    meses = {r["mes"] for r in um}
    assert "2024-08" in meses and "2026-11" in meses
    assert not meses & {"2024-07"}                      # aquecimento fora
    pe = list(csv.DictReader(open(next(tmp_path.glob(
        "reversao_vr_periodo_*.csv")))))
    assert len(pe) == len(SYMS) * 3 * 2 * 2
    ag = list(csv.DictReader(open(next(tmp_path.glob(
        "reversao_vr_mes_*.csv")))))
    assert any(r["kis_pnl_usd"] for r in ag)
    assert all(float(r["vr_mediano"]) > 0 for r in ag if r["vr_mediano"])


def test_detector_de_vazamento(db, tmp_path, monkeypatch):
    kis = tmp_path / "kis.csv"
    _kis_csv(kis)
    monkeypatch.setattr(rv, "conecta_com_teto", lambda s, t: connect(s))
    with pytest.raises(SystemExit, match="view deixou passar candle"):
        rv.main(["--end", "2026-10-01", "--store", db, "--symbols", *SYMS,
                 "--kis-diario", str(kis), "--logs", str(tmp_path),
                 "--sem-guarda-relogio"])
