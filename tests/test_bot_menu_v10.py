"""Bot no v10: menu novo, comandos do v8/v9 removidos, conexão só leitura.

Banco de teste = o da reconciliação do quadro diário
(`tests/test_v10_quadro_dia.py`), para que o bot seja conferido contra os
mesmos números já conferidos à mão.
"""

from __future__ import annotations

import sqlite3
from datetime import timedelta

import pytest

import telegram_bot as bot
from tests.test_v10_quadro_dia import A, NOW, _banco, _cart, _linha
from v10 import relatorio

REMOVIDOS = ["/scan", "/analisar", "/log_last", "/log_token", "/log_quase",
             "/log_calls", "/log_export", "/health_export", "/perf",
             "/perf_quase", "/help"]


class _Resp:
    status_code = 200

    def json(self):
        return {"ok": True, "result": []}


@pytest.fixture
def posts(monkeypatch, tmp_path):
    """Captura todo `requests.post` do bot; roda em diretório temporário
    (o bot grava states/ e logs/ no cwd)."""
    chamadas = []
    monkeypatch.setattr(bot.requests, "post",
                        lambda url, **kw: chamadas.append((url, kw)) or _Resp())
    monkeypatch.setattr(bot, "TELEGRAM_TOKEN", "TOKEN")
    monkeypatch.setattr(bot, "TELEGRAM_CHAT_ID", "42")
    monkeypatch.chdir(tmp_path)
    return chamadas


@pytest.fixture
def banco(tmp_path, monkeypatch):
    conn, sp = _banco(tmp_path)
    conn.close()
    monkeypatch.setattr(bot, "_fichas", lambda: [sp])
    return str(tmp_path / "j.db"), sp


def _update(text, uid=1):
    return {"update_id": uid, "message": {"chat": {"id": 42}, "text": text}}


def test_menu_registrado_e_exatamente_o_do_v10(posts):
    bot._tg_register_commands()
    (url, kw), = posts
    assert url.endswith("/setMyCommands")
    assert [c["command"] for c in kw["json"]["commands"]] == [
        "status", "quadro", "posicoes", "trade", "fechados", "ajuda"]


def test_ajuda_lista_so_o_menu_novo():
    txt = bot.cmd_ajuda()
    for c in ("/status", "/quadro", "/posicoes", "/trade", "/fechados", "/ajuda"):
        assert c in txt
    for c in REMOVIDOS:
        assert f"{c} " not in txt and not txt.endswith(c)


@pytest.mark.parametrize("cmd", REMOVIDOS)
def test_comando_removido_cai_no_desconhecido_sem_github(posts, cmd):
    bot._process_updates([_update(f"{cmd} BTC")], {}, 1)
    assert all("github" not in url for url, _ in posts)
    (url, kw), = posts
    assert url.endswith("/sendMessage")
    assert kw["json"]["text"] == bot.MSG_DESCONHECIDO == \
        "Comando não existe mais. Veja /ajuda."


def test_quadro_e_o_build_report(banco):
    path, sp = banco
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    assert bot.cmd_quadro(now=NOW, db_path=path) == \
        relatorio.build_report(conn, NOW, specs=[sp])


def _status(tmp_path, monkeypatch, horas):
    conn, sp = _banco(tmp_path)
    _cart(conn, sp, A - int(horas * 3_600_000), 1.0, 2.0)
    conn.commit()
    conn.close()
    monkeypatch.setattr(bot, "_fichas", lambda: [sp])
    return bot.cmd_status(now=NOW, db_path=str(tmp_path / "j.db"))


def test_status_alerta_com_5h_sem_rodada(tmp_path, monkeypatch):
    txt = _status(tmp_path, monkeypatch, 5)
    assert "⚠️ ALERTA: mais de 4h30 sem rodada do v10" in txt
    assert "Última rodada: 01/12 16:20 BRT (há 5h00)" in txt


def test_status_sem_alerta_com_1h(tmp_path, monkeypatch):
    txt = _status(tmp_path, monkeypatch, 1)
    assert "ALERTA" not in txt
    # NOW = 02/12 00:20 UTC -> próxima 04:16 UTC = 02/12 01:16 BRT
    assert "Próxima prevista: 02/12 01:16 BRT (em 3h56)" in txt
    assert "Banca: 10.003,00 USDT · abertas 0" in txt


def test_proxima_rodada_vira_o_dia():
    nxt = bot._proxima_rodada(NOW.replace(hour=20, minute=16))
    assert nxt == (NOW + timedelta(days=1)).replace(hour=0, minute=16)


def test_conexao_e_so_leitura(banco):
    path, _ = banco
    conn = bot._conn_v10(path)
    with pytest.raises(sqlite3.OperationalError):
        conn.execute("INSERT INTO carteira_v10 VALUES (1,'a','b',1,1,1,1,1)")


def test_posicoes_e_a_secao_em_carteira(banco):
    path, sp = banco
    txt = bot.cmd_posicoes(now=NOW, db_path=path)
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    assert txt.split("\n", 1)[1] == "\n".join(relatorio.secao_em_carteira(conn, sp, A))


def test_trade_filtra_o_simbolo_e_limita_a_5_fechados(tmp_path, monkeypatch):
    conn, sp = _banco(tmp_path)
    for i in range(7):                               # 7 fechados, -100 bps cada
        _linha(conn, sp, "SOLUSDT", "LONG", A - (60 - i) * 3_600_000,
               status="STOP", exit_ts=A - (50 - i) * 3_600_000, bps=-100)
    conn.commit()
    conn.close()
    monkeypatch.setattr(bot, "_fichas", lambda: [sp])
    txt = bot.cmd_trade("sol", now=NOW, db_path=str(tmp_path / "j.db"))
    assert "📂 <b>Em carteira · 0</b>" in txt
    assert "▼ FECHADOS (últimos 5) (5) · −22,50" in txt
    assert txt.count(" SOL long · stop · −4,50") == 5
    assert "STP" not in txt and "PAR" not in txt
    assert bot.cmd_trade(None).startswith("Uso:")


def test_fechados_padrao_7d_e_teto_90(banco):
    path, _ = banco
    assert "▼ FECHADOS 7d (1) · −13,50" in bot.cmd_fechados(None, NOW, path)
    assert "FECHADOS 90d" in bot.cmd_fechados("365d", NOW, path)
    assert bot.cmd_fechados("abc", NOW, path).startswith("Uso:")


def test_resposta_longa_e_fatiada(posts, monkeypatch):
    monkeypatch.setattr(bot, "responder", lambda text: "linha\n" * 2000)
    bot._process_updates([_update("/quadro")], {}, 1)
    assert len(posts) > 1
    assert all(len(kw["json"]["text"]) <= relatorio.LIMITE_TELEGRAM
               for _, kw in posts)


def test_falha_no_envio_nao_trava_a_fila(posts, monkeypatch):
    """Erro em _enviar (ex.: pandas ausente) não pode prender o offset: avisa
    no chat e segue para o próximo update."""
    enviados = []

    def _enviar(text):
        if not enviados:
            enviados.append(None)
            raise ModuleNotFoundError("No module named 'pandas'")
        enviados.append(text)
        return True

    avisos = []
    monkeypatch.setattr(bot, "_enviar", _enviar)
    monkeypatch.setattr(bot, "_tg_send", lambda t: avisos.append(t) or True)
    novo = bot._process_updates(
        [_update("/status", uid=7), _update("/ajuda", uid=8)], {}, 7)
    assert novo == 9
    assert enviados[1] == bot.cmd_ajuda()
    assert avisos == ["⚠️ falha interna do bot: ModuleNotFoundError"]


# --- formato v2 no bot (04/12) -----------------------------------------------
@pytest.fixture
def banco_exemplo(tmp_path, monkeypatch):
    """O banco do delta de 03/12 (`tests/test_v10_delta_v2.py`) mais uma
    liquidação antiga, para o resumo por motivo."""
    from tests.test_v10_delta_v2 import FICHA, _banco, _linha as _linha_v2, _ms
    conn, sp = _banco(tmp_path)
    _linha_v2(conn, sp, "WIFUSDT", "LONG", _ms(2026, 12, 1, 0), 1.0,
              status="LIQUIDACAO", exit_ts=_ms(2026, 12, 2, 8), exit_price=0.81,
              usdt=-85.5, atr=0.0432)
    conn.commit()
    conn.close()
    monkeypatch.setattr(bot, "_fichas", lambda: [FICHA])
    from tests.test_v10_delta_v2 import ATE
    from datetime import datetime, timezone
    return str(tmp_path / "j.db"), datetime.fromtimestamp(ATE / 1000, timezone.utc)


def test_trade_mostra_o_simbolo_sem_sufixo(banco_exemplo):
    path, now = banco_exemplo
    for arg in ("blur", "BLUR", "BLURUSDT"):
        txt = bot.cmd_trade(arg, now=now, db_path=path)
        L = txt.splitlines()
        assert "BLURUSDT" not in txt
        assert L[1] == "<i>valores em USDT</i>" and L[2] == "BLUR"
        assert "🟢 BLUR short · +111,85 · +1,5 ATR · 4d4h" in L


def test_fechados_com_a_unidade_e_liquidacao_com_acento(banco_exemplo):
    path, now = banco_exemplo
    L = bot.cmd_fechados("7d", now=now, db_path=path).splitlines()
    assert L[1] == "<i>valores em USDT</i>"
    assert "   02/12 09:00 WIF long · liq ⚠️ · −85,50 · −4,4 ATR" in L
    assert L[-1].endswith("por motivo: stop 2 · flip 0 · liquidação 1")

