"""Quadro diário (`bloco_diario`): o que aconteceu no dia, não o delta de 4h.

Banco sintético com custo 0, mão 450 (1 bps = 0,045 USDT), entrada 100,
conferido à mão. Janela (D, A], A = 02/12/2026 00:20 UTC, D = A − 24h.

  carteira_v10: D−4h (realizado 999, aberto 999 — isca para `<` no lugar de
                `<=`), D (realizado +10,00, aberto +5,00) -> partida 10.015,00
  ABR LONG  aberta em A−2h, marcada +2%            -> aberto +9,00
  PAR LONG  aberta em A−30h, parcial 50% @103 em A−5h (+150 bps -> +6,75);
            resto 0,5 marcado +2% (+100 bps)       -> aberto +4,50
  STP SHORT aberta em A−40h, stop em A−3h, −300 bps -> −13,50; parcial 25%
            @94 em A−10h (+150 bps -> +6,75) fica DENTRO da linha da fechada
  OLD LONG  aberta em A−48h sem marcação           -> fora do subtotal
  REALIZADO agora = −13,50 + 6,75 = −6,75 -> realizado no dia −16,75
  ABERTO agora    = 9,00 + 4,50 = 13,50   -> variação do aberto +8,50
  NO DIA = −8,25 (−0,1% de 10.015) · BANCA = 10.006,75 (+0,1%)
  NOCIONAL = 450 × (1 + 0,5 + 1) = 1.125 -> margem 225 (5x)
  REBAIXAMENTO da série carteira_v10 [11.998 (isca), 10.015] -> 16,5%
  STOPS = perna do STP: (−3,0% − 1,5%) = −450 bps -> −20,25
"""

from __future__ import annotations

import json
from datetime import datetime, timezone

from v10 import relatorio
from v10.schema import connect
from v10.spec import SetupSpec

H = 3_600_000
NOW = datetime(2026, 12, 2, 0, 20, tzinfo=timezone.utc)
A = int(NOW.timestamp() * 1000)
D = A - 24 * H
EP = {"mao_usdt": 450, "banca_usdt": 10000, "alav": 5,
      "parciais": [[3, 0.5], [6, 0.25]]}


def _spec(**kw):
    base = dict(setup_id="kis_teste_4h", detector=lambda v: None, tf="4H",
                cadencia_barras=1, symbols=["X"], warmup_barras=0,
                exit_model="kis_final", exit_params=dict(EP),
                custo_bps_por_perna=0.0)
    base.update(kw)
    return SetupSpec(**base)


def _linha(conn, sp, sym, direction, entry_ts, *, status="OPEN", exit_ts=None,
           bps=None, estado=None, stop=None):
    conn.execute(
        "INSERT INTO trades_v10 (id, setup_id, config_hash, mode, symbol, tf, "
        "direction, entry_ts, entry_price, status, exit_ts, pnl_pct, pnl_bps_liq, "
        "exit_params_json, exit_state_json) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (f"{sym}-{entry_ts}", sp.setup_id, sp.config_hash, sp.mode, sym, sp.tf,
         direction, str(entry_ts), 100.0, status,
         None if exit_ts is None else str(exit_ts),
         None if bps is None else bps / 100.0, bps,
         json.dumps({"stop_price": stop, "parciais": [[3, 0.5], [6, 0.25]]}),
         json.dumps(estado or {})))


def _cart(conn, sp, ts, realizado, aberto):
    conn.execute(
        "INSERT INTO carteira_v10 (ts_ms, setup_id, config_hash, banca_usdt, "
        "realizado_usdt, aberto_usdt, nocional_usdt, n_abertas) "
        "VALUES (?,?,?,?,?,?,?,?)",
        (ts, sp.setup_id, sp.config_hash, 10000.0, realizado, aberto, 0.0, 0))


def _banco(tmp_path):
    conn, sp = connect(str(tmp_path / "j.db")), _spec()
    _cart(conn, sp, D - 4 * H, 999.0, 999.0)
    _cart(conn, sp, D, 10.0, 5.0)
    _linha(conn, sp, "ABR", "LONG", A - 2 * H, stop=94.0,
           estado={"fracao_restante": 1.0, "pnl_realizado_pct": 0.0,
                   "pnl_corrente_pct": 2.0, "parciais": [], "stop_vigente": 94.0})
    _linha(conn, sp, "PAR", "LONG", A - 30 * H, stop=94.0,
           estado={"fracao_restante": 0.5, "pnl_realizado_pct": 1.5,
                   "pnl_corrente_pct": 2.5, "stop_vigente": 100.0,
                   "parciais": [{"ts_ms": A - 5 * H, "fracao": 0.5,
                                 "preco": 103.0, "nivel_atr": 3.0}]})
    _linha(conn, sp, "STP", "SHORT", A - 40 * H, status="STOP",
           exit_ts=A - 3 * H, bps=-300, stop=106.0,
           estado={"fracao_restante": 0.75, "pnl_realizado_pct": 1.5,
                   "parciais": [{"ts_ms": A - 10 * H, "fracao": 0.25,
                                 "preco": 94.0, "nivel_atr": 3.0}]})
    _linha(conn, sp, "OLD", "LONG", A - 48 * H, stop=90.0,
           estado={"fracao_restante": 1.0, "parciais": [], "stop_vigente": 90.0})
    conn.commit()
    return conn, sp


ESPERADO = [
    "kis_teste_4h · paper · banca 10.000 · mão 450 · 5x",
    "━━━━━━ RESULTADO DO DIA ━━━━━━",
    "Banca: 10.006,75 USDT (+0,1%) · no dia −8,25 USDT (−0,1%)",
    "  realizado no dia −16,75 · variação do aberto +8,50",
    "━━━━━━ ABERTAS NO DIA (1) ━━━━━━",
    "▲ ABR LONG · 01/12 19:20 · entrada 100 · stop 94",
    "━━━━━━ FECHADAS NO DIA (1) → −13,50 USDT ━━━━━━",
    "▼ STP SHORT · stop · 30/11 05:20 → 01/12 18:20 (9b) · −13,50 USDT "
    "(parciais +6,75)",
    "Ganhos 0 · Perdas 1 · por motivo: stop 1 · flip 0",
    "━━━━━━ PARCIAIS NO DIA (1) → +6,75 USDT ━━━━━━",
    "◐ PAR LONG · 50% em 3 ATR · 01/12 16:20 · preço 103 · +6,75 USDT",
    "━━━━━━ EM CARTEIRA (3) → +13,50 USDT ━━━━━━",
    "PAR LONG · desde 30/11 (7b) · +4,50 · parciais 1/2 · stop 100",
    "ABR LONG · desde 01/12 (0b) · +9,00 · parciais 0/2 · stop 94",
    "OLD LONG · desde 29/11 (12b) · sem marcação · parciais 0/2 · stop 90",
    "   Long  3 → +13,50",
    "━━━━━━ CARTEIRA (acumulado desde a ligação) ━━━━━━",
    "Banca: 10.006,75 USDT (+0,1%)",
    "Realizado acumulado: −6,75 USDT",
    "Stops acumulados: −20,25 USDT (1 stops)",
    "Exposição 0,1× · margem 225 USDT",
    "Rebaixamento: atual 16,5% · máximo 16,5%",
    "Fechados 1 · ganhos 0 · perdas 1 · desde 29/11",
    "━━━━━━ SAÚDE ━━━━━━",
    "Rodadas no dia: 0/6 · liquidações 0",
]


def test_quadro_conferido_a_mao(tmp_path):
    conn, sp = _banco(tmp_path)
    assert relatorio.bloco_diario(conn, sp, D, A).splitlines() == ESPERADO


def _num(txt):
    return float(txt.replace("−", "-").replace(".", "").replace(",", "."))


def test_reconciliacao_no_dia_igual_realizado_mais_aberto(tmp_path):
    conn, sp = _banco(tmp_path)
    relatorio.gravar_carteira(conn, sp, A)       # o retrato que o runner grava
    txt = relatorio.bloco_diario(conn, sp, D, A).splitlines()
    linha = next(l for l in txt if " · no dia " in l)
    x = _num(linha.split(" · no dia ")[1].split(" USDT")[0])
    det = next(l for l in txt if "realizado no dia" in l)
    a = _num(det.split("realizado no dia ")[1].split(" · ")[0])
    b = _num(det.split("variação do aberto ")[1])
    assert round(a + b, 2) == x == -8.25
    total = {ts: v for ts, v in conn.execute(
        "SELECT ts_ms, banca_usdt + realizado_usdt + aberto_usdt FROM carteira_v10")}
    # a linha EXATAMENTE em D é o ponto de partida (borda `<=`)
    assert round(total[A] - total[D], 2) == x


def test_sem_carteira_antes_da_janela_parte_da_banca_inicial(tmp_path):
    conn, sp = connect(str(tmp_path / "j.db")), _spec()
    _linha(conn, sp, "STP", "SHORT", A - 40 * H, status="STOP",
           exit_ts=A - 3 * H, bps=-300)
    _cart(conn, sp, D + 1, 5.0, 5.0)             # dentro da janela: não é partida
    conn.commit()
    txt = relatorio.bloco_diario(conn, sp, D, A)
    assert "no dia −13,50 USDT (−0,1%)" in txt
    assert "realizado no dia −13,50 · variação do aberto +0,00" in txt


def _janela(tmp_path, **kw):
    tmp_path.mkdir()
    conn, sp = connect(str(tmp_path / "j.db")), _spec()
    _linha(conn, sp, "Z", "LONG", **kw)
    conn.commit()
    return relatorio.bloco_diario(conn, sp, D, A)


def test_aberta_23h_entra_25h_nao_mas_segue_em_carteira(tmp_path):
    est = {"pnl_corrente_pct": 1.0, "fracao_restante": 1.0, "parciais": []}
    txt = _janela(tmp_path / "a", entry_ts=A - 23 * H, estado=est)
    assert "ABERTAS NO DIA (1)" in txt and "▲ Z LONG" in txt
    txt = _janela(tmp_path / "b", entry_ts=A - 25 * H, estado=est)
    assert "ABERTAS NO DIA (0)" in txt and "▲ Z LONG" not in txt
    assert "EM CARTEIRA (1)" in txt and "\nZ LONG · desde" in txt


def test_fechada_23h_entra_25h_nao(tmp_path):
    kw = dict(entry_ts=A - 60 * H, status="FLIP", bps=100)
    txt = _janela(tmp_path / "a", exit_ts=A - 23 * H, **kw)
    assert "FECHADAS NO DIA (1) → +4,50 USDT" in txt
    txt = _janela(tmp_path / "b", exit_ts=A - 25 * H, **kw)
    assert "FECHADAS NO DIA (0) → +0,00 USDT" in txt
    assert "▼ Z" not in txt


def test_parcial_23h_entra_25h_nao(tmp_path):
    def est(ts):
        return {"pnl_corrente_pct": 1.5, "pnl_realizado_pct": 1.5,
                "fracao_restante": 0.5,
                "parciais": [{"ts_ms": ts, "fracao": 0.5, "preco": 103.0}]}
    txt = _janela(tmp_path / "a", entry_ts=A - 60 * H, estado=est(A - 23 * H))
    assert "PARCIAIS NO DIA (1) → +6,75 USDT" in txt and "◐ Z LONG · 50%" in txt
    txt = _janela(tmp_path / "b", entry_ts=A - 60 * H, estado=est(A - 25 * H))
    assert "PARCIAIS NO DIA (0) → +0,00 USDT" in txt and "◐" not in txt


def test_parcial_de_trade_fechado_no_dia_fica_na_fechada(tmp_path):
    txt = relatorio.bloco_diario(*_banco(tmp_path), D, A)
    assert "◐ STP" not in txt
    assert "(parciais +6,75)" in txt


def test_aberta_sem_marcacao_nao_entra_no_subtotal(tmp_path):
    txt = relatorio.bloco_diario(*_banco(tmp_path), D, A).splitlines()
    assert "OLD LONG · desde 29/11 (12b) · sem marcação · parciais 0/2 · stop 90" in txt
    assert "   Long  3 → +13,50" in txt                # 9,00 + 4,50, sem o OLD


def test_rodadas_contam_so_a_janela_semiaberta(tmp_path):
    conn, sp = connect(str(tmp_path / "j.db")), _spec()
    for ts in (D, D + 1, A - 1, A, A + 1):         # dentro: D+1, A−1, A
        _cart(conn, sp, ts, 0.0, 0.0)
    conn.commit()
    assert "Rodadas no dia: 3/6 · liquidações 0" in relatorio.bloco_diario(conn, sp, D, A)


def test_quadro_diario_nao_e_o_delta_de_4h(tmp_path):
    conn, sp = _banco(tmp_path)
    quadro = relatorio.build_report(conn, NOW, specs=[sp])
    assert "RESULTADO DO DIA" in quadro and "EM CARTEIRA" in quadro
    delta = relatorio.bloco_carteira(conn, sp, D, A)
    assert "RESULTADO DO DIA" not in delta and "EM CARTEIRA" not in delta
    assert quadro.splitlines()[0] == ("📋 <b>[V10] quadro diário</b> "
                                      "30/11 21:20 → 01/12 21:20 BRT")
    assert quadro.splitlines()[1:] == ESPERADO


def test_secoes_do_bot_filtram_por_simbolo(tmp_path):
    conn, sp = _banco(tmp_path)
    em = relatorio.secao_em_carteira(conn, sp, A, symbol="par")
    assert em[0] == "━━━━━━ EM CARTEIRA (1) → +4,50 USDT ━━━━━━"
    assert em[1].startswith("PAR LONG")
    fe = relatorio.secao_fechadas(conn, sp, 0, A, titulo="FECHADOS",
                                  symbol="ABR")
    assert fe == ["━━━━━━ FECHADOS (0) → +0,00 USDT ━━━━━━", "— nenhuma"]
