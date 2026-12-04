"""Quadro diário v2 (`bloco_diario`) e a janela pelo fechamento da barra.

BANCO CONFERIDO À MÃO. Custo 0, mão 450 (1 bps = 0,045 USDT), entrada 100,
ATR da entrada 2. Janela (D, A], A = 02/12/2026 00:20 UTC (01/12 21:20 BRT),
D = A − 24h. Todo ts de EVENTO gravado é a hora de ABERTURA da barra de 4h
(como a OKX carimba); o evento fica conhecido no fechamento, ts + 4h
(`relatorio._conhecido_ms`). Abaixo, "conhecida em" já é ts + 4h.

  carteira_v10: D−4h (realizado 999, aberto 999 — isca para `<` no lugar de
                `<=`), D (realizado +10,00, aberto +5,00) -> partida 10.015,00
  ABR LONG  conhecida em A−2h, close 102 (+2%, +1 ATR)  -> aberto +9,00
  PAR LONG  conhecida em A−30h, parcial 50% @103 conhecida em A−5h
            (+150 bps -> +6,75); resto 0,5 no close 102 (+100 bps) -> +4,50
  STP SHORT conhecida em A−40h, stop @106 conhecido em A−3h, −300 bps
            -> −13,50 e (106−100)/2 = −3,0 ATR; parcial 25% @94 conhecida em
            A−10h (+150 bps -> +6,75) fica DENTRO da linha da fechada
  OLD LONG  conhecida em A−48h, sem marcação          -> fora do subtotal
  REALIZADO agora = −13,50 + 6,75 = −6,75 -> realizado no dia −16,75
  ABERTO agora    = 9,00 + 4,50 = 13,50   -> variação do aberto +8,50
  HOJE = −8,25 (−0,1% de 10.015) · BANCA = 10.006,75 (+0,1%)
  NOCIONAL = 450 × (1 + 0,5 + 1) = 1.125 -> margem 225 (5x)
  REBAIXAMENTO da série carteira_v10 [11.998 (isca), 10.015] -> 16,5%
  STOPS = perna do STP: (−3,0% − 1,5%) = −450 bps -> −20,25
"""

from __future__ import annotations

import json
from datetime import datetime, timezone

import pytest

from v10 import relatorio
from v10.schema import connect
from v10.spec import SetupSpec

H = 3_600_000
BAR = 4 * H
NOW = datetime(2026, 12, 2, 0, 20, tzinfo=timezone.utc)
A = int(NOW.timestamp() * 1000)
D = A - 24 * H
EP = {"mao_usdt": 450, "banca_usdt": 10000, "alav": 5, "stop_k": 3,
      "parciais": [[3, 0.5], [6, 0.25]]}


def _ms(*a):
    return int(datetime(*a, tzinfo=timezone.utc).timestamp() * 1000)


def _spec(**kw):
    base = dict(setup_id="kis_teste_4h", detector=lambda v: None, tf="4H",
                cadencia_barras=1, symbols=["X"], warmup_barras=0,
                exit_model="kis_final", exit_params=dict(EP),
                custo_bps_por_perna=0.0)
    base.update(kw)
    return SetupSpec(**base)


def _linha(conn, sp, sym, direction, entry_ts, *, status="OPEN", exit_ts=None,
           bps=None, estado=None, stop=None, entry=100.0, exit_price=None,
           atr=2.0):
    conn.execute(
        "INSERT INTO trades_v10 (id, setup_id, config_hash, mode, symbol, tf, "
        "direction, entry_ts, entry_price, status, exit_ts, exit_price, pnl_pct, "
        "pnl_bps_liq, exit_params_json, exit_state_json) "
        "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (f"{sym}-{entry_ts}", sp.setup_id, sp.config_hash, sp.mode, sym, sp.tf,
         direction, str(entry_ts), entry, status,
         None if exit_ts is None else str(exit_ts), exit_price,
         None if bps is None else bps / 100.0, bps,
         json.dumps({"stop_price": stop, "atr_value": atr,
                     "parciais": [[3, 0.5], [6, 0.25]]}),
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
    _linha(conn, sp, "ABR", "LONG", A - 2 * H - BAR, stop=94.0,
           estado={"fracao_restante": 1.0, "pnl_realizado_pct": 0.0,
                   "pnl_corrente_pct": 2.0, "parciais": [], "stop_vigente": 94.0,
                   "ultimo_close": 102.0})
    _linha(conn, sp, "PAR", "LONG", A - 30 * H - BAR, stop=94.0,
           estado={"fracao_restante": 0.5, "pnl_realizado_pct": 1.5,
                   "pnl_corrente_pct": 2.5, "stop_vigente": 100.0,
                   "ultimo_close": 102.0,
                   "parciais": [{"ts_ms": A - 5 * H - BAR, "fracao": 0.5,
                                 "preco": 103.0, "nivel_atr": 3.0}]})
    _linha(conn, sp, "STP", "SHORT", A - 40 * H - BAR, status="STOP",
           exit_ts=A - 3 * H - BAR, bps=-300, stop=106.0, exit_price=106.0,
           estado={"fracao_restante": 0.75, "pnl_realizado_pct": 1.5,
                   "parciais": [{"ts_ms": A - 10 * H - BAR, "fracao": 0.25,
                                 "preco": 94.0, "nivel_atr": 3.0}]})
    _linha(conn, sp, "OLD", "LONG", A - 48 * H - BAR, stop=90.0,
           estado={"fracao_restante": 1.0, "parciais": [], "stop_vigente": 90.0})
    conn.commit()
    return conn, sp


ESPERADO = [
    "📋 <b>Quadro diário · ter 01/12</b>",
    "kis_teste_4h · paper · 5x",
    "<i>24h até 21:20 BRT · valores em USDT</i>",
    "",
    "💰 <b>Banca 10.006,75</b> (+0,1%)",
    "🔴 Hoje −8,25 (−0,1%)",
    "realizado −16,75 · aberto +8,50",
    "",
    "📌 <b>Movimento</b>",
    "▲ Abriu (1)",
    "   19:20 ABR long",
    "▼ Fechou (1) · −13,50",
    "   18:20 STP short · stop · −13,50 (parciais +6,75) · −3,0 ATR",
    "◐ Parcial (1) · +6,75",
    "   16:20 PAR long · 50% em +3 ATR · +6,75",
    "",
    "📂 <b>Em carteira · 3 · 🟢 +13,50</b>",
    "<i>ATR desde a entrada · stop −3 · parciais +3 e +6</i>",
    "⚪ OLD long · sem marcação · 2d0h",
    "🟢 PAR long · +4,50 · +1,0 ATR · 1d6h",
    "🟢 ABR long · +9,00 · +1,0 ATR · 2h",
    "<blockquote expandable>OLD long · entrada 100 · stop 90 · parciais 0/2",
    "PAR long · entrada 100 · stop 100 · parciais 1/2",
    "ABR long · entrada 100 · stop 94 · parciais 0/2</blockquote>",
    "",
    "📊 <b>Desde 29/11</b>",
    "Fechados 1 · ganhos 0 · perdas 1 · liquidações 0",
    "Realizado −6,75 · stops −20,25 (1)",
    "Exposição 0,1× · margem 225",
    "Rebaixamento 16,5% · máx 16,5%",
    "",
    "⚠️ Rodadas 0/6",
]


def test_quadro_conferido_a_mao(tmp_path):
    conn, sp = _banco(tmp_path)
    assert relatorio.bloco_diario(conn, sp, D, A).splitlines() == ESPERADO


def _num(txt):
    return float(txt.replace("−", "-").replace(".", "").replace(",", "."))


def test_reconciliacao_hoje_igual_realizado_mais_aberto(tmp_path):
    conn, sp = _banco(tmp_path)
    relatorio.gravar_carteira(conn, sp, A)       # o retrato que o runner grava
    txt = relatorio.bloco_diario(conn, sp, D, A).splitlines()
    linha = next(l for l in txt if " Hoje " in l)
    x = _num(linha.split(" Hoje ")[1].split(" (")[0])
    det = next(l for l in txt if l.startswith("realizado "))
    a = _num(det.split("realizado ")[1].split(" · ")[0])
    b = _num(det.split(" · aberto ")[1])
    assert round(a + b, 2) == x == -8.25
    total = {ts: v for ts, v in conn.execute(
        "SELECT ts_ms, banca_usdt + realizado_usdt + aberto_usdt FROM carteira_v10")}
    # a linha EXATAMENTE em D é o ponto de partida (borda `<=`)
    assert round(total[A] - total[D], 2) == x


def test_sem_carteira_antes_da_janela_parte_da_banca_inicial(tmp_path):
    conn, sp = connect(str(tmp_path / "j.db")), _spec()
    _linha(conn, sp, "STP", "SHORT", A - 40 * H, status="STOP",
           exit_ts=A - 3 * H - BAR, bps=-300)
    _cart(conn, sp, D + 1, 5.0, 5.0)             # dentro da janela: não é partida
    conn.commit()
    txt = relatorio.bloco_diario(conn, sp, D, A)
    assert "🔴 Hoje −13,50 (−0,1%)" in txt
    assert "realizado −13,50 · aberto +0,00" in txt


def _janela(tmp_path, **kw):
    tmp_path.mkdir()
    conn, sp = connect(str(tmp_path / "j.db")), _spec()
    _linha(conn, sp, "Z", "LONG", **kw)
    conn.commit()
    return relatorio.bloco_diario(conn, sp, D, A)


def test_aberta_conhecida_23h_entra_25h_nao_mas_segue_em_carteira(tmp_path):
    est = {"pnl_corrente_pct": 1.0, "fracao_restante": 1.0, "parciais": []}
    txt = _janela(tmp_path / "a", entry_ts=A - 23 * H - BAR, estado=est)
    assert "▲ Abriu (1)\n   30/11 22:20 Z long" in txt   # outro dia: com data
    txt = _janela(tmp_path / "b", entry_ts=A - 25 * H - BAR, estado=est)
    assert "▲ Abriu: nenhuma" in txt
    assert "📂 <b>Em carteira · 1 · 🟢 +4,50</b>" in txt and "\n🟢 Z long · " in txt


def test_fechada_conhecida_23h_entra_25h_nao(tmp_path):
    kw = dict(entry_ts=A - 60 * H, status="FLIP", bps=100)
    txt = _janela(tmp_path / "a", exit_ts=A - 23 * H - BAR, **kw)
    assert "▼ Fechou (1) · +4,50" in txt
    txt = _janela(tmp_path / "b", exit_ts=A - 25 * H - BAR, **kw)
    assert "▼ Fechou: nenhuma" in txt and "Z long · flip" not in txt


def test_parcial_conhecida_23h_entra_25h_nao(tmp_path):
    def est(ts):
        return {"pnl_corrente_pct": 1.5, "pnl_realizado_pct": 1.5,
                "fracao_restante": 0.5,
                "parciais": [{"ts_ms": ts, "fracao": 0.5, "preco": 103.0}]}
    txt = _janela(tmp_path / "a", entry_ts=A - 60 * H, estado=est(A - 23 * H - BAR))
    assert "◐ Parcial (1) · +6,75" in txt and "   30/11 22:20 Z long · 50% · +6,75" in txt
    txt = _janela(tmp_path / "b", entry_ts=A - 60 * H, estado=est(A - 25 * H - BAR))
    assert "◐ Parcial: nenhuma" in txt


def test_parcial_de_trade_fechado_no_dia_fica_na_fechada(tmp_path):
    txt = relatorio.bloco_diario(*_banco(tmp_path), D, A)
    assert "STP short · 25%" not in txt
    assert "(parciais +6,75)" in txt


def test_rodadas_contam_so_a_janela_semiaberta(tmp_path):
    conn, sp = connect(str(tmp_path / "j.db")), _spec()
    for ts in (D, D + 1, A - 1, A, A + 1):         # dentro: D+1, A−1, A
        _cart(conn, sp, ts, 0.0, 0.0)
    conn.commit()
    txt = relatorio.bloco_diario(conn, sp, D, A)
    assert txt.endswith("\n⚠️ Rodadas 3/6") and "liquidações 0" in txt


def test_quadro_diario_e_a_mensagem_do_build_report(tmp_path):
    conn, sp = _banco(tmp_path)
    quadro = relatorio.build_report(conn, NOW, specs=[sp])
    assert quadro.splitlines() == ESPERADO
    # O delta de 4h é outra mensagem (outro título, sem o "Desde"), com a
    # MESMA seção Em carteira.
    delta = relatorio.bloco_carteira(conn, sp, D, A)
    assert "Quadro diário" not in delta and "Desde" not in delta
    em = "\n".join(relatorio.secao_em_carteira(conn, sp, A))
    assert em in delta and em in quadro


def test_secoes_do_bot_filtram_por_simbolo(tmp_path):
    conn, sp = _banco(tmp_path)
    em = relatorio.secao_em_carteira(conn, sp, A, symbol="par")
    assert em[0] == "📂 <b>Em carteira · 1 · 🟢 +4,50</b>"
    assert em[2].startswith("🟢 PAR long")
    fe = relatorio.secao_fechadas(conn, sp, 0, A, titulo="FECHADOS",
                                  symbol="ABR")
    assert fe == ["▼ FECHADOS: nenhuma"]


# --- B: layout v2 sobre o exemplo de 03/12 ----------------------------------
A_EX = _ms(2026, 12, 4, 0, 20)                   # 03/12 21:20 BRT
D_EX = A_EX - 24 * H


def _banco_exemplo(tmp_path):
    """O exemplo do briefing de 03/12, com ts de ABERTURA de barra (UTC):

    XRP  SHORT stop       entrada 29/11, saída 01/12 08:00 (−3 ATR) −33,75
    WIF  LONG  liquidação entrada 02/12, saída 03/12 08:00 -> 09:00 BRT −85,50
    BLUR SHORT stop       entrada 02/12, saída 03/12 16:00 -> 17:00 BRT −27,00
    ETH  LONG  aberta, parcial 50% @3120 em 03/12 12:00 -> 13:00 BRT  +9,00
    PARTI LONG aberta desde 29/11 08:00 (conhecida 12:00), stop 0.0311593
    """
    conn, sp = connect(str(tmp_path / "j.db")), _spec()
    _linha(conn, sp, "XRPUSDT", "SHORT", _ms(2026, 11, 29, 12), status="STOP",
           exit_ts=_ms(2026, 12, 1, 8), bps=-750, entry=2.0, atr=0.05,
           exit_price=2.15, stop=2.15)
    _linha(conn, sp, "WIFUSDT", "LONG", _ms(2026, 12, 2, 20),
           status="LIQUIDACAO", exit_ts=_ms(2026, 12, 3, 8), bps=-1900,
           entry=1.0, atr=0.0432, exit_price=0.81, stop=0.8704)
    _linha(conn, sp, "BLURUSDT", "SHORT", _ms(2026, 12, 2, 12), status="STOP",
           exit_ts=_ms(2026, 12, 3, 16), bps=-600, entry=0.2, atr=0.004,
           exit_price=0.212, stop=0.212)
    _linha(conn, sp, "ETHUSDT", "LONG", _ms(2026, 12, 2, 4), entry=3000.0,
           atr=40.0, stop=2880.0,
           estado={"fracao_restante": 0.5, "pnl_realizado_pct": 2.0,
                   "pnl_corrente_pct": 3.0, "stop_vigente": 3000.0,
                   "ultimo_close": 3060.0,
                   "parciais": [{"ts_ms": _ms(2026, 12, 3, 12), "fracao": 0.5,
                                 "preco": 3120.0, "nivel_atr": 3.0}]})
    _linha(conn, sp, "PARTIUSDT", "LONG", _ms(2026, 11, 29, 8), entry=0.0345,
           atr=0.00111357, stop=0.0311593,
           estado={"fracao_restante": 1.0, "pnl_realizado_pct": 0.0,
                   "pnl_corrente_pct": (0.0374 / 0.0345 - 1) * 100,
                   "stop_vigente": 0.0311593, "ultimo_close": 0.0374,
                   "parciais": []})
    _cart(conn, sp, D_EX, -33.75, 20.0)            # partida do dia
    for k in range(1, 6):
        _cart(conn, sp, D_EX + k * BAR, -33.75, 20.0)
    conn.commit()
    relatorio.gravar_carteira(conn, sp, A_EX)      # 6ª rodada
    return conn, sp


def test_exemplo_de_0312(tmp_path):
    conn, sp = _banco_exemplo(tmp_path)
    txt = relatorio.build_report(conn, datetime.fromtimestamp(A_EX / 1000,
                                                              timezone.utc),
                                 specs=[sp])
    L = txt.splitlines()
    assert L[0] == "📋 <b>Quadro diário · qui 03/12</b>"  # 03/12/2026 é quinta
    assert L[2] == "<i>24h até 21:20 BRT · valores em USDT</i>"
    assert txt.count("USDT") == 1
    assert "BLURUSDT" not in txt and "   17:00 BLUR short · stop · −27,00 · −3,0 ATR" in L
    assert "   09:00 WIF long · liq ⚠️ · −85,50 · −4,4 ATR" in L
    assert "   13:00 ETH long · 50% em +3 ATR · +9,00" in L
    # stop calculado com as casas da entrada (0.0311593 -> 0.0312)
    assert "stop 0.0312" in txt and "entrada 0.0345" in txt
    assert "🟢 PARTI long · +37,83 · +2,6 ATR · 4d12h" in L
    assert "Fechados 3 · ganhos 0 · perdas 3 · liquidações 1" in L
    assert "Realizado −137,25 · stops −60,75 (2)" in L
    assert L[-1] == "✅ Rodadas 6/6"
    assert "━" not in txt


def test_em_carteira_da_mais_antiga_para_a_mais_nova(tmp_path):
    # Resultados fora de ordem (+9, −4,50, +4,50): qualquer ordenação por
    # resultado, crescente ou decrescente, troca a ordem.
    conn, sp = connect(str(tmp_path / "j.db")), _spec()
    for sym, t, pct in (("CCC", A - 10 * H, 1.0), ("AAA", A - 30 * H, 2.0),
                        ("BBB", A - 20 * H, -1.0)):
        _linha(conn, sp, sym, "LONG", t,
               estado={"fracao_restante": 1.0, "pnl_corrente_pct": pct,
                       "parciais": [], "ultimo_close": 100.0 + pct})
    conn.commit()
    em = relatorio.secao_em_carteira(conn, sp, A)
    assert [l.split(" ")[1] for l in em[2:5]] == ["AAA", "BBB", "CCC"]
    assert em[5].startswith("<blockquote expandable>AAA long")
    assert em[5].index("BBB") < em[5].index("CCC")


@pytest.mark.parametrize("ep,esperada", [
    ({"stop_k": 3, "parciais": [[3, .5], [6, .25]]},
     "<i>ATR desde a entrada · stop −3 · parciais +3 e +6</i>"),
    ({"stop_k": 2}, "<i>ATR desde a entrada · stop −2</i>"),
    ({"stop_k": 2.5, "parciais": [[1, .3], [2, .3], [4.5, .2]]},
     "<i>ATR desde a entrada · stop −2,5 · parciais +1, +2 e +4,5</i>"),
])
def test_legenda_sai_da_ficha(ep, esperada):
    base = {"mao_usdt": 450, "banca_usdt": 10000, "alav": 5}
    assert relatorio._legenda(_spec(exit_params={**base, **ep})) == esperada


def test_hoje_zero_e_branco_e_carteira_vazia(tmp_path):
    conn, sp = connect(str(tmp_path / "j.db")), _spec()
    L = relatorio.bloco_diario(conn, sp, D, A).splitlines()
    assert "⚪ Hoje +0,00 (+0,0%)" in L
    i = L.index("📂 <b>Em carteira · 0</b>")
    assert L[i + 1] == "nenhuma posição" and L[i + 2] == ""
    assert "<blockquote" not in "\n".join(L) and "📊 <b>Acumulado</b>" in L


def test_simbolo_sem_sufixo_e_entrada_exata():
    assert relatorio._sym("HYPEUSDT") == "HYPE" and relatorio._sym("USDT") == "USDT"
    assert relatorio._px(0.0311593) == "0.0311593" and relatorio._px(None) == "n/d"
    assert relatorio._sinal(0.004) == "⚪" and relatorio._sinal(-0.006) == "🔴"
    assert relatorio._idade(23 * H + 59 * 60_000) == "23h"
    assert relatorio._idade(3 * 24 * H + 16 * H) == "3d16h"


# --- A: a janela é a hora em que o evento ficou conhecido -------------------
DESDE = _ms(2026, 12, 3, 16, 16)                 # 13:16 BRT
ATE = _ms(2026, 12, 3, 20, 16)                   # 17:16 BRT


def _um(tmp_path, status, exit_ts):
    conn, sp = connect(str(tmp_path / "j.db")), _spec()
    _linha(conn, sp, "BLURUSDT", "SHORT", _ms(2026, 12, 2, 12), status=status,
           exit_ts=exit_ts, bps=-600, entry=0.2, atr=0.004, exit_price=0.212)
    conn.commit()
    return conn, sp


@pytest.mark.parametrize("status,motivo", [("STOP", "stop"),
                                           ("LIQUIDACAO", "liq ⚠️")])
def test_caso_0312_barra_das_16h_entra_no_delta_e_no_dia(tmp_path, status, motivo):
    conn, sp = _um(tmp_path, status, _ms(2026, 12, 3, 16))
    linha = f"   17:00 BLUR short · {motivo} · −27,00 · −3,0 ATR"
    delta = relatorio.bloco_carteira(conn, sp, DESDE, ATE).splitlines()
    assert "▼ Fechou (1) · −27,00" in delta and linha in delta
    dia = relatorio.bloco_diario(conn, sp, ATE - 24 * H, ATE)
    assert linha in dia


def test_caso_0312_barra_das_12h_e_da_janela_anterior(tmp_path):
    conn, sp = _um(tmp_path, "STOP", _ms(2026, 12, 3, 12))
    assert "▼ Fechou: nenhuma" in relatorio.bloco_carteira(conn, sp, DESDE, ATE)
    assert "▼ Fechou (1) · −27,00" in relatorio.bloco_carteira(
        conn, sp, DESDE - BAR, DESDE)


def test_caso_0312_parcial_da_barra_das_16h(tmp_path):
    conn, sp = connect(str(tmp_path / "j.db")), _spec()
    _linha(conn, sp, "ETHUSDT", "LONG", _ms(2026, 12, 2, 4), entry=3000.0,
           atr=40.0, estado={"fracao_restante": 0.5, "pnl_realizado_pct": 2.0,
                             "pnl_corrente_pct": 2.0, "parciais": [
                                 {"ts_ms": _ms(2026, 12, 3, 16), "fracao": 0.5,
                                  "preco": 3120.0, "nivel_atr": 3.0}]})
    conn.commit()
    linha = "   17:00 ETH long · 50% em +3 ATR · +9,00"
    delta = relatorio.bloco_carteira(conn, sp, DESDE, ATE).splitlines()
    assert "◐ Parcial (1) · +9,00" in delta and linha in delta
    assert linha in relatorio.bloco_diario(conn, sp, ATE - 24 * H, ATE).splitlines()


def test_fronteira_conhecido_igual_ate_entra_igual_desde_fica_fora(tmp_path):
    conn, sp = _um(tmp_path, "STOP", ATE - BAR)          # conhecido == ATE
    assert "▼ Fechou (1)" in relatorio.bloco_carteira(conn, sp, DESDE, ATE)
    conn.execute("UPDATE trades_v10 SET exit_ts=?", (str(DESDE - BAR),))
    conn.commit()                                         # conhecido == DESDE
    assert "▼ Fechou: nenhuma" in relatorio.bloco_carteira(conn, sp, DESDE, ATE)
    assert "▼ Fechou (1)" in relatorio.bloco_carteira(conn, sp, DESDE - BAR, DESDE)


def test_janelas_seguidas_cobrem_cada_evento_uma_vez(tmp_path):
    conn, sp = connect(str(tmp_path / "j.db")), _spec()
    base = _ms(2026, 12, 2, 0)
    eventos = [base + k * H for k in range(-8, 72)]     # alinhados ou não
    for i, t in enumerate(eventos):
        _linha(conn, sp, f"S{i}", "LONG", t - 10 * BAR, status="FLIP",
               exit_ts=t, bps=100)
    conn.commit()
    runs = [base + 16 * 60_000 + k * BAR for k in range(0, 16)]
    vistos = 0
    for desde, ate in zip(runs, runs[1:]):
        linha = next(l for l in relatorio.bloco_carteira(
            conn, sp, desde, ate).splitlines() if l.startswith("▼ Fechou"))
        vistos += 0 if linha == "▼ Fechou: nenhuma" else \
            int(linha.split("(")[1].split(")")[0])
    cobertos = [t for t in eventos if runs[0] < t + BAR <= runs[-1]]
    assert vistos == len(cobertos)
    assert 0 < len(cobertos) < len(eventos)      # há eventos fora, nas duas pontas


# --- fatiar: blockquote não pode atravessar partes abertas ------------------
def _balanceado(txt):
    prof = 0
    for i in range(len(txt)):
        if txt.startswith("<blockquote", i):
            prof += 1
        elif txt.startswith("</blockquote>", i):
            prof -= 1
        if prof < 0 or prof > 1:
            return False
    return prof == 0


@pytest.mark.parametrize("corpo", [
    "\n".join(f"S{i} long · entrada 1.0 · stop 0.9 · parciais 0/2"
              for i in range(300)),
    "x" * 9000,                                  # uma linha só, maior que tudo
])
def test_fatiar_blockquote_maior_que_o_limite(corpo):
    msg = "📂 <b>Em carteira · 300</b>\n<blockquote expandable>" + corpo + \
        "</blockquote>\n\n📊 <b>Desde 29/11</b>"
    partes = relatorio.fatiar(msg)
    assert len(partes) > 1
    corpos = [p.split("\n", 1)[1] for p in partes]
    for p, c in zip(partes, corpos):
        assert len(p) <= relatorio.LIMITE_TELEGRAM
        assert _balanceado(c), c[:80] + " … " + c[-80:]
    assert "".join(corpos).replace(
        "</blockquote><blockquote expandable>", "") == msg
