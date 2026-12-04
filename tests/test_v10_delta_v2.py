"""Delta de 4h no layout v2 (`bloco_carteira`), sobre o exemplo de 03/12.

BANCO DO EXEMPLO (ficha real `kis_3489_final_4h`: mão 450, custo 5 bps/perna,
65 moedas). Janela 03/12 13:16 → 17:16 BRT = (16:16, 20:16] UTC. Todo ts de
evento é a hora de ABERTURA da barra de 4h; o evento fica conhecido no
fechamento (`relatorio._conhecido_ms`).

  carteira_v10 em `desde`: banca 10.000, realizado −165,14, aberto +55,77
                           -> partida 9.890,63
  XRP  SHORT stop antigo (fora da janela)             realizado −165,14
  HYPE SHORT stop, barra 03/12 16:00 UTC -> conhecido 17:00 BRT, −51,82,
             saída 3 ATR contra
  BLUR SHORT aberta, entrada 0.005013 em 29/11 12:00 UTC (conhecida 16:00
             UTC -> 4d4h até 20:16), ATR 0,000803…, stop 0.0074222142857142855,
             marcação +111,85, último close a +1,5 ATR
  REALIZADO agora −216,96 -> na janela −51,82
  ABERTO agora   +111,85 -> na janela +56,08
  NA JANELA +4,26 · BANCA 10.000 − 216,96 + 111,85 = 9.894,89 (−1,1%)
"""

from __future__ import annotations

import json
import re
from datetime import datetime, timezone

import pytest

from v10 import relatorio
from v10.registro import KIS_3489_FINAL_4H as FICHA
from v10.schema import connect

H = 3_600_000
U = 450 / 10_000.0                               # 1 bps = 0,045 USDT
CUSTO = 5.0


def _ms(*a):
    return int(datetime(*a, tzinfo=timezone.utc).timestamp() * 1000)


DESDE = _ms(2026, 12, 3, 16, 16)                 # 13:16 BRT
ATE = _ms(2026, 12, 3, 20, 16)                   # 17:16 BRT
ATR_BLUR = (0.0074222142857142855 - 0.005013) / 3

EXEMPLO = """\
⚡ <b>Rodada 4h · qui 03/12</b>
KIS 34/89 4h · paper · 5x
<i>13:16 → 17:16 BRT · valores em USDT</i>

💰 <b>Banca 9.894,89</b> (−1,1%)
🟢 Na janela +4,26
realizado −51,82 · aberto +56,08

📌 <b>Movimento</b>
▲ Abriu: nenhuma
▼ Fechou (1) · −51,82
   17:00 HYPE short · stop · −51,82 · −3,0 ATR
◐ Parcial: nenhuma

📂 <b>Em carteira · 1 · 🟢 +111,85</b>
<i>ATR desde a entrada · stop −3 · parciais +3 e +6</i>
🟢 BLUR short · +111,85 · +1,5 ATR · 4d4h
<blockquote expandable>BLUR short · entrada 0.005013 · stop 0.007422 · parciais 0/2</blockquote>

✅ Coleta 65/65 · guarda 0"""


def _linha(conn, sp, sym, direction, entry_ts, entry, *, status="OPEN",
           exit_ts=None, exit_price=None, usdt=None, atr=None, stop=None,
           estado=None):
    conn.execute(
        "INSERT INTO trades_v10 (id, setup_id, config_hash, mode, symbol, tf, "
        "direction, entry_ts, entry_price, status, exit_ts, exit_price, pnl_pct, "
        "pnl_bps_liq, exit_params_json, exit_state_json) "
        "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (f"{sym}-{entry_ts}", sp.setup_id, sp.config_hash, sp.mode, sym, sp.tf,
         direction, str(entry_ts), entry, status,
         None if exit_ts is None else str(exit_ts), exit_price,
         None if usdt is None else (usdt / U + 2 * CUSTO) / 100.0,
         None if usdt is None else usdt / U,
         json.dumps({"stop_price": stop, "atr_value": atr,
                     "parciais": [[3, 0.5], [6, 0.25]]}),
         json.dumps(estado or {})))


def _banco(tmp_path, desde=DESDE):
    conn, sp = connect(str(tmp_path / "j.db")), FICHA
    assert sp.custo_bps_por_perna == CUSTO and len(sp.symbols) == 65
    conn.execute(
        "INSERT INTO carteira_v10 (ts_ms, setup_id, config_hash, banca_usdt, "
        "realizado_usdt, aberto_usdt, nocional_usdt, n_abertas) "
        "VALUES (?,?,?,?,?,?,?,?)",
        (desde, sp.setup_id, sp.config_hash, 10000.0, -165.14, 55.77, 450.0, 1))
    _linha(conn, sp, "XRPUSDT", "SHORT", _ms(2026, 11, 28, 0), 2.0,
           status="STOP", exit_ts=_ms(2026, 11, 30, 8), exit_price=2.3,
           usdt=-165.14, atr=0.1, stop=2.3)
    _linha(conn, sp, "HYPEUSDT", "SHORT", _ms(2026, 12, 2, 8), 25.0,
           status="STOP", exit_ts=_ms(2026, 12, 3, 16), exit_price=26.5,
           usdt=-51.82, atr=0.5, stop=26.5)
    stop = 0.0074222142857142855
    _linha(conn, sp, "BLURUSDT", "SHORT", _ms(2026, 11, 29, 12), 0.005013,
           atr=ATR_BLUR, stop=stop,
           estado={"fracao_restante": 1.0, "pnl_realizado_pct": 0.0,
                   "pnl_corrente_pct": (111.85 / U + 2 * CUSTO) / 100.0,
                   "stop_vigente": stop, "parciais": [],
                   "ultimo_close": 0.005013 - 1.5 * ATR_BLUR})
    conn.commit()
    return conn, sp


def _delta(conn, desde=DESDE, ate=ATE, **kw):
    kw.setdefault("coleta", {FICHA.setup_id: []})
    kw.setdefault("guarda", {FICHA.setup_id: []})
    return relatorio.build_delta(conn, [FICHA], desde, ate, **kw)


def _num(txt):
    return float(txt.replace("−", "-").replace(".", "").replace(",", "."))


def test_exemplo_de_0312(tmp_path):
    conn, _ = _banco(tmp_path)
    assert _delta(conn) == EXEMPLO


def test_na_janela_igual_realizado_mais_aberto(tmp_path):
    conn, _ = _banco(tmp_path)
    L = _delta(conn).splitlines()
    x = _num(next(l for l in L if " Na janela " in l).split(" Na janela ")[1])
    det = next(l for l in L if l.startswith("realizado "))
    a = _num(det.split("realizado ")[1].split(" · ")[0])
    b = _num(det.split(" · aberto ")[1])
    assert round(a + b, 2) == x == 4.26


def test_usdt_uma_vez_e_sem_reguas(tmp_path):
    conn, _ = _banco(tmp_path)
    txt = _delta(conn)
    assert txt.count("USDT") == 1 and "━" not in txt and "[V10Δ]" not in txt


def test_em_carteira_e_a_mesma_funcao_no_diario_e_no_delta(tmp_path):
    conn, sp = _banco(tmp_path)
    em = "\n".join(relatorio.secao_em_carteira(conn, sp, ATE))
    assert em in relatorio.bloco_carteira(conn, sp, DESDE, ATE)
    assert em in relatorio.bloco_diario(conn, sp, ATE - 24 * H, ATE)


def test_movimento_e_cabecalho_sao_os_do_diario(tmp_path):
    # Mesma janela nos dois: Movimento idêntico; cabeçalho e resultado só
    # trocam o título, a janela e o rótulo.
    conn, sp = _banco(tmp_path)
    delta = relatorio.bloco_carteira(conn, sp, DESDE, ATE).split("\n\n")
    dia = relatorio.bloco_diario(conn, sp, DESDE, ATE).split("\n\n")
    assert delta[2] == dia[2]                              # Movimento
    assert delta[0].splitlines()[1] == dia[0].splitlines()[1]
    assert dia[1].splitlines()[1].startswith("🟢 Hoje +4,26 (")
    assert delta[1].splitlines()[2] == dia[1].splitlines()[2]


@pytest.mark.parametrize("falhas,guarda,esperada", [
    ([], [], "✅ Coleta 65/65 · guarda 0"),
    ([], ["XLMUSDT"], "⚠️ Coleta 65/65 · guarda 1"),
    (["PENGUUSDT"], [], "⚠️ Coleta 64/65 · guarda 0"),
    (None, [], "⚪ Coleta n/d · guarda 0"),
    ([], None, "⚪ Coleta 65/65 · guarda n/d"),
])
def test_saude(tmp_path, falhas, guarda, esperada):
    conn, sp = _banco(tmp_path)
    txt = relatorio.bloco_carteira(conn, sp, DESDE, ATE, falhas=falhas,
                                   guarda=guarda)
    assert txt.splitlines()[-1] == esperada
    assert "liquida" not in txt


def test_saude_com_venue_fora_da_primaria(tmp_path):
    conn, sp = _banco(tmp_path)
    txt = relatorio.bloco_carteira(conn, sp, DESDE, ATE, falhas=[], guarda=[],
                                   venue_alt=["BLURUSDT@bybit"])
    assert txt.endswith("✅ Coleta 65/65 · guarda 0 · 🔀 venue 1 fora da "
                        "primária (BLURUSDT@bybit)")


def test_janela_cruzando_a_meia_noite_brt(tmp_path):
    d, a = _ms(2026, 12, 4, 0, 16), _ms(2026, 12, 4, 4, 16)
    conn, sp = _banco(tmp_path, desde=d)
    L = relatorio.bloco_carteira(conn, sp, d, a).splitlines()
    assert L[0] == "⚡ <b>Rodada 4h · sex 04/12</b>"
    assert L[2] == "<i>03/12 21:16 → 04/12 01:16 BRT · valores em USDT</i>"


def test_hora_no_comeco_de_abriu_fechou_e_parcial(tmp_path):
    conn, sp = connect(str(tmp_path / "j.db")), FICHA
    _linha(conn, sp, "ETHUSDT", "LONG", _ms(2026, 12, 3, 16), 3000.0, atr=40.0,
           estado={"fracao_restante": 1.0, "pnl_corrente_pct": 0.0,
                   "parciais": []})
    _linha(conn, sp, "SOLUSDT", "LONG", _ms(2026, 12, 1, 0), 200.0, atr=4.0,
           estado={"fracao_restante": 0.5, "pnl_realizado_pct": 3.0,
                   "pnl_corrente_pct": 3.0, "parciais": [
                       {"ts_ms": _ms(2026, 12, 3, 16), "fracao": 0.5,
                        "preco": 212.0, "nivel_atr": 3.0}]})
    _linha(conn, sp, "WIFUSDT", "LONG", _ms(2026, 12, 2, 0), 1.0,
           status="LIQUIDACAO", exit_ts=_ms(2026, 12, 3, 16), exit_price=0.81,
           usdt=-85.5, atr=0.0432)
    conn.commit()
    L = relatorio.bloco_carteira(conn, sp, DESDE, ATE).splitlines()
    itens = L[L.index("📌 <b>Movimento</b>") + 1:L.index("◐ Parcial (1) · +13,28") + 2]
    itens = [l for l in itens if l.startswith("   ")]
    assert itens == ["   17:00 ETH long",
                     "   17:00 WIF long · liq ⚠️ · −85,50 · −4,4 ATR",
                     "   17:00 SOL long · 50% em +3 ATR · +13,28"]
    assert all(re.match(r"^   \d\d:\d\d [A-Z]", l) for l in itens)


@pytest.mark.parametrize("entrada,preco,esperado", [
    (0.005013, 0.0074222142857142855, "0.007422"),
    (3000.0, 2850.4, "2850"),
    (66.609, 60.1911, "60.191"),
])
def test_preco_do_trade_com_as_casas_da_entrada(entrada, preco, esperado):
    # Mutação: `repr` no lugar de `_px_trade` no stop derruba o 1º caso.
    assert relatorio._px_trade({"entry_price": entrada}, preco) == esperado


def test_entrada_como_gravada():
    assert relatorio._px(0.005013) == "0.005013"
    assert relatorio._px(3000.0) == "3000"
    assert relatorio._px(66.609) == "66.609"
    assert relatorio._px(1e-05) == "0.00001"
    assert relatorio._px(None) == "n/d"
