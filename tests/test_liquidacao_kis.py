# tests/test_liquidacao_kis.py — sandbox, briefing de 03/12/2026 (KIS final:
# liquidacao a 5x, margem isolada x cruzada). Testes de CORRECAO do codigo.
import pytest

from backtest import carteira as cart
from backtest import kis_refino as kr
from backtest import liquidacao_kis as lk

BAR = 14_400_000
T0 = 1_788_220_800_000                      # 2026-09-01 00:00 UTC
NOC = 450.0


def _cn():
    v = [(100, 100, 100, 100), (100, 101, 95, 98), (98, 99, 79, 90),
         (90, 105, 89, 104), (104, 110, 103, 108)]
    return [{"ts": T0 + k * BAR, "open": o, "high": h, "low": lo, "close": c}
            for k, (o, h, lo, c) in enumerate(v)]


def _linha(atr):
    cn = _cn()
    sim = kr.simula(cn, 0, len(cn) - 1, 100.0, atr, 1.0, k=lk.CEL["k"],
                    parciais=lk.kg.niveis(lk.CEL), tipo_fim="fim")
    t = kr._trade(lk.CEL["nome"], "X", cn, 0, True, 100.0, atr, sim)
    return lk.linha(t, "NOVO", cart.caminho(cn), 5.0, 0.01, NOC)


def _caso_liquidado():
    r = _linha(8.0)                          # stop 76 (-24%), minima 79
    assert r["atr_pct"] == pytest.approx(8.0)
    assert r["stop_dist_pct"] == pytest.approx(24.0)
    assert r["liq_dist_pct"] == pytest.approx(19.0)
    assert r["liquidado"] == 1 and r["liq_ts"] == "2026-09-01 08:00"
    # cruzada: sai no fim (108), sem stop; 5 bps por perna
    real = -NOC * 5e-4 + NOC / 100 * (8.0 - 108 * 5e-4)
    assert r["res_cruzada_usd"] == pytest.approx(real)
    # isolada: perde a margem (90) + custo da entrada + perna em 81
    iso = -NOC * 5e-4 - NOC / 5 - NOC / 100 * 81 * 5e-4
    assert r["res_isolada_usd"] == pytest.approx(iso)
    assert r["delta_usd"] == pytest.approx(iso - real)
    assert lk.alem(r)


def test_liquidado_a_5x_antes_do_stop():
    _caso_liquidado()


def test_stop_antes_da_liquidacao_regimes_iguais():
    r = _linha(5.0)                          # stop 85 (-15%) na barra 2
    assert r["stop_dist_pct"] == pytest.approx(15.0)
    assert r["liquidado"] == 0 and r["liq_ts"] == ""
    real = -NOC * 5e-4 + NOC / 100 * (-15.0 - 85 * 5e-4)
    assert r["res_cruzada_usd"] == pytest.approx(real)
    assert r["res_isolada_usd"] == r["res_cruzada_usd"]
    assert r["delta_usd"] == 0.0
    assert not lk.alem(r)


def test_limiar_estrito():
    lim = 100.0 * lk.dist_liq(5.0, 0.01)
    assert lim / 3 == pytest.approx(6.3333, abs=1e-4)
    assert not lk.alem({"stop_dist_pct": lim, "liq_dist_pct": lim})
    assert lk.alem({"stop_dist_pct": lim + 1e-9, "liq_dist_pct": lim})


def _rows():
    return [{"res_cruzada_usd": float((k * 37) % 23 - 11),
             "stop_dist_pct": 25.0 if k % 7 == 0 else 10.0,
             "liq_dist_pct": 19.0} for k in range(70)]


def test_placebo_semente_e_numero_de_descartes():
    rows = _rows()
    n_desc = sum(lk.alem(r) for r in rows)
    assert n_desc == 10
    real = sum(r["res_cruzada_usd"] for r in rows if lk.alem(r))
    a = lk.placebo(rows, n_desc, 7, "H1")
    b = lk.placebo(rows, n_desc, 7, "H1")
    assert a["somas"] == b["somas"] and len(a["somas"]) == lk.N_PLACEBO
    assert lk.percentil_de(real, a["somas"]) == \
        lk.percentil_de(real, b["somas"])
    assert a["tams"] == {n_desc}
    assert lk.placebo(rows, n_desc, 8, "H1")["somas"] != a["somas"]


def test_mutacao_distancia_sem_mmr_derruba_o_primeiro(monkeypatch):
    monkeypatch.setattr(lk, "dist_liq", lambda alav, mmr: 1.0 / alav)
    with pytest.raises(AssertionError):
        _caso_liquidado()
