#!/usr/bin/env python3
"""
telegram_bot.py — Bot Telegram de consulta do v10 (só leitura)
================================================================
Dois modos de operação:
  - single-shot (padrão): processa updates pendentes e sai.
  - daemon (--daemon): long-polling contínuo via getUpdates timeout=60.
    É o modo do serviço `atirador-bot` na VM.

Comandos (menu registrado na partida via setMyCommands):
  /status       — última rodada do v10, próxima prevista, banca e abertas
  /quadro       — quadro diário agora (janela das últimas 24h)
  /posicoes     — posições em carteira
  /trade X      — trades do símbolo X: abertos e os 5 últimos fechados
  /fechados Nd  — fechados dos últimos N dias (padrão 7, teto 90)
  /ajuda        — lista de comandos

FONTE ÚNICA. Todo texto de trade e todo P&L vêm de `v10/relatorio.py` — o bot
não formata trade nem calcula resultado por conta própria. A conexão com o
journal é SÓ LEITURA (`mode=ro`): o bot não escreve no banco e não avança a
marca do delta. Fichas = `v10.registro.ATIVOS`.

Os comandos do scanner v8/v9 (/scan, /analisar, /log_*, /perf*, /help...)
foram removidos: o cron do v9 está desligado. Estão no histórico do git.

Estado persistido em states/bot_state.json (last_update_id).
Log de transações em logs/bot_YYYYMMDD.log.

Variáveis de ambiente necessárias:
  TELEGRAM_TOKEN     — token do bot
  TELEGRAM_CHAT_ID   — chat ID autorizado
"""
import json
import os
import re
import sqlite3
import sys
import time
from datetime import datetime, timezone, timedelta

import requests

from config import JOURNAL_DB_V9

# ── Configuração ──────────────────────────────────────────────────────────────
BRT               = timezone(timedelta(hours=-3))
TELEGRAM_TOKEN    = os.getenv("TELEGRAM_TOKEN", "")
TELEGRAM_CHAT_ID  = os.getenv("TELEGRAM_CHAT_ID", "")
BOT_VERSION       = "10.0.0"

BOT_STATE_FILE    = "states/bot_state.json"
LOG_DIR           = "logs"

# Cron do v10 (deploy/cron-atirador-v10): minuto 16 das horas 0,4,...,20 UTC.
RODADA_MINUTO     = 16
RODADA_HORAS_UTC  = (0, 4, 8, 12, 16, 20)
# Mais que isto sem linha nova em `carteira_v10` = rodada perdida.
ALERTA_SEM_RODADA = timedelta(hours=4, minutes=30)
FECHADOS_PADRAO_D = 7
FECHADOS_TETO_D   = 90
ULTIMOS_FECHADOS  = 5

MSG_DESCONHECIDO  = "Comando não existe mais. Veja /ajuda."
# Segunda linha das respostas com valores (o único "USDT" delas), como no
# cabeçalho do quadro diário.
LINHA_UNIDADE     = "<i>valores em USDT</i>"

MENU = [
    ("status",   "Última rodada do v10, banca e abertas"),
    ("quadro",   "Quadro diário agora (últimas 24h)"),
    ("posicoes", "Posições em carteira"),
    ("trade",    "Trades de um símbolo (ex: /trade SOL)"),
    ("fechados", "Fechados dos últimos N dias (ex: /fechados 7d)"),
    ("ajuda",    "Lista de comandos"),
]


# ── Helpers ───────────────────────────────────────────────────────────────────

def _now_brt() -> datetime:
    return datetime.now(BRT)


def _ts() -> str:
    return _now_brt().strftime("%Y-%m-%d %H:%M BRT")


def _log(line: str):
    """Persiste uma linha no log diário do bot."""
    os.makedirs(LOG_DIR, exist_ok=True)
    fname = os.path.join(LOG_DIR, f"bot_{_now_brt().strftime('%Y%m%d')}.log")
    with open(fname, "a", encoding="utf-8") as f:
        f.write(line + "\n")
    print(line)


def _tg_register_commands():
    """Registra o menu de comandos visível no Telegram (setMyCommands)."""
    commands = [{"command": c, "description": d} for c, d in MENU]
    try:
        requests.post(
            f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/setMyCommands",
            json={"commands": commands},
            timeout=10,
        )
    except Exception:
        pass


def _tg_send(text: str) -> bool:
    if not TELEGRAM_TOKEN or not TELEGRAM_CHAT_ID:
        return False
    try:
        resp = requests.post(
            f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage",
            json={"chat_id": TELEGRAM_CHAT_ID, "text": text, "parse_mode": "HTML"},
            timeout=10,
        )
        return resp.status_code == 200
    except Exception:
        return False


def _enviar(text: str) -> bool:
    """Envia passando por `fatiar` (teto de 4.096 do Telegram)."""
    from v10.relatorio import fatiar
    return all([_tg_send(parte) for parte in fatiar(text)])


def _load_bot_state() -> dict:
    try:
        if os.path.exists(BOT_STATE_FILE):
            with open(BOT_STATE_FILE, "r") as f:
                return json.load(f)
    except Exception:
        pass
    return {"last_update_id": 0}


def _save_bot_state(state: dict):
    os.makedirs("states", exist_ok=True)
    with open(BOT_STATE_FILE, "w") as f:
        json.dump(state, f, indent=2)


# ── Fonte: journal v10, só leitura ───────────────────────────────────────────

def _conn_v10(db_path: str | None = None) -> sqlite3.Connection:
    """Conexão SÓ LEITURA com o journal. NÃO usa `v10.schema.connect` (roda
    DDL). Levanta se o banco não existir — `mode=ro` não cria arquivo."""
    conn = sqlite3.connect(f"file:{db_path or JOURNAL_DB_V9}?mode=ro",
                           uri=True, timeout=5)
    conn.row_factory = sqlite3.Row
    return conn


def _fichas() -> list:
    from v10.registro import ATIVOS
    return list(ATIVOS)


def _fichas_carteira() -> list:
    return [s for s in _fichas() if "banca_usdt" in (s.exit_params or {})]


def _agora(now: datetime | None) -> tuple:
    now = (now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    return now, int(now.timestamp() * 1000)


def _cabecalho(spec, titulo: str) -> str:
    from v10.relatorio import NOME_EXIBICAO
    return f"<b>[V10] {titulo}</b> · {NOME_EXIBICAO.get(spec.setup_id, spec.setup_id)}"


def _por_ficha(titulo: str, corpo, now=None, db_path=None) -> str:
    """Uma resposta por ficha com carteira. Erro de uma ficha vira linha."""
    fichas = _fichas_carteira()
    if not fichas:
        return "Nenhuma ficha com carteira ligada."
    now, ms = _agora(now)
    conn = _conn_v10(db_path)
    try:
        partes = []
        for spec in fichas:
            try:
                partes.append("\n".join([_cabecalho(spec, titulo)]
                                        + corpo(conn, spec, now, ms)))
            except Exception as e:
                partes.append(f"{_cabecalho(spec, titulo)}\n"
                              f"⚠️ indisponível: {type(e).__name__}: {e}")
        return "\n\n".join(partes)
    finally:
        conn.close()


def _proxima_rodada(now: datetime) -> datetime:
    """Próximo minuto 16 de uma hora de RODADA_HORAS_UTC, estritamente depois
    de `now` (UTC)."""
    base = now.replace(minute=RODADA_MINUTO, second=0, microsecond=0)
    for d in range(0, 2):
        for h in RODADA_HORAS_UTC:
            cand = (base + timedelta(days=d)).replace(hour=h)
            if cand > now:
                return cand
    raise RuntimeError("sem próxima rodada")    # inalcançável


def _ha(delta: timedelta) -> str:
    m = int(delta.total_seconds() // 60)
    return f"{m // 60}h{m % 60:02d}" if m >= 60 else f"{m} min"


# ── Comandos ─────────────────────────────────────────────────────────────────

def cmd_ajuda() -> str:
    linhas = [f"🤖 <b>Setup Atirador — bot v{BOT_VERSION}</b> (v10, só leitura)", ""]
    linhas += [f"/{c} — {d}" for c, d in MENU]
    return "\n".join(linhas)


def cmd_status(now: datetime | None = None, db_path: str | None = None) -> str:
    def corpo(conn, spec, now, ms):
        from v10.relatorio import _br
        r = conn.execute(
            "SELECT ts_ms, banca_usdt + realizado_usdt + aberto_usdt, n_abertas "
            "FROM carteira_v10 WHERE setup_id=? AND config_hash=? "
            "ORDER BY ts_ms DESC LIMIT 1",
            (spec.setup_id, spec.config_hash)).fetchone()
        prox = _proxima_rodada(now)
        L = []
        if r is None:
            L.append("Última rodada: nenhuma registrada")
        else:
            ult = datetime.fromtimestamp(int(r[0]) / 1000, timezone.utc)
            L.append(f"Última rodada: {ult.astimezone(BRT).strftime('%d/%m %H:%M')} "
                     f"BRT (há {_ha(now - ult)})")
        L.append(f"Próxima prevista: {prox.astimezone(BRT).strftime('%d/%m %H:%M')} "
                 f"BRT (em {_ha(prox - now)})")
        if r is None or now - ult > ALERTA_SEM_RODADA:
            L.append("⚠️ ALERTA: mais de 4h30 sem rodada do v10")
        if r is not None:
            L.append(f"Banca: {_br(r[1], 2, False)} USDT · abertas {int(r[2])}")
        return L
    return _por_ficha("status", corpo, now, db_path)


def cmd_quadro(now: datetime | None = None, db_path: str | None = None) -> str:
    from v10.relatorio import build_report
    now, _ = _agora(now)
    conn = _conn_v10(db_path)
    try:
        return build_report(conn, now, specs=_fichas())
    finally:
        conn.close()


def cmd_posicoes(now: datetime | None = None, db_path: str | None = None) -> str:
    from v10.relatorio import secao_em_carteira
    return _por_ficha("posições",
                      lambda conn, spec, now, ms: secao_em_carteira(conn, spec, ms),
                      now, db_path)


def _simbolo(arg: str | None) -> str | None:
    if not arg:
        return None
    s = arg.split()[0].upper().lstrip("/")
    return s if s.endswith("USDT") else s + "USDT"


def cmd_trade(arg: str | None, now: datetime | None = None,
              db_path: str | None = None) -> str:
    from v10.relatorio import _sym, secao_em_carteira, secao_fechadas
    sym = _simbolo(arg)
    if not sym:
        return "Uso: /trade SÍMBOLO (ex: /trade SOL)"

    def corpo(conn, spec, now, ms):
        return ([LINHA_UNIDADE, _sym(sym)] + secao_em_carteira(conn, spec, ms, symbol=sym)
                + secao_fechadas(conn, spec, 0, ms,
                                 titulo=f"FECHADOS (últimos {ULTIMOS_FECHADOS})",
                                 symbol=sym, ultimos=ULTIMOS_FECHADOS))
    return _por_ficha("trade", corpo, now, db_path)


def _dias(arg: str | None) -> int | None:
    if not arg:
        return FECHADOS_PADRAO_D
    m = re.fullmatch(r"\s*(\d+)\s*d?\s*", arg.lower())
    if not m:
        return None
    return max(1, min(int(m.group(1)), FECHADOS_TETO_D))


def cmd_fechados(arg: str | None, now: datetime | None = None,
                 db_path: str | None = None) -> str:
    from v10.relatorio import secao_fechadas
    n = _dias(arg)
    if n is None:
        return "Uso: /fechados Nd (ex: /fechados 7d; padrão 7, teto 90)"
    return _por_ficha(
        "fechados",
        lambda conn, spec, now, ms: [LINHA_UNIDADE] + secao_fechadas(
            conn, spec, ms - n * 86_400_000, ms, titulo=f"FECHADOS {n}d"),
        now, db_path)


# ── Despacho ─────────────────────────────────────────────────────────────────

COMANDOS = {
    "/status":   lambda arg: cmd_status(),
    "/quadro":   lambda arg: cmd_quadro(),
    "/posicoes": lambda arg: cmd_posicoes(),
    "/trade":    cmd_trade,
    "/fechados": cmd_fechados,
    "/ajuda":    lambda arg: cmd_ajuda(),
}


def _extract_command(text: str) -> str | None:
    """Extrai /comando do texto, ignorando @botname."""
    if not text or not text.startswith("/"):
        return None
    m = re.match(r"^(/\w+)(?:@\w+)?", text.strip())
    return m.group(1).lower() if m else None


def responder(text: str) -> str:
    """Texto da mensagem -> resposta. Erro de comando vira resposta, não
    derruba o daemon."""
    command = _extract_command(text)
    if not command:
        return cmd_ajuda()
    handler = COMANDOS.get(command)
    if handler is None:
        return MSG_DESCONHECIDO
    parts = text.strip().split(maxsplit=1)
    try:
        return handler(parts[1] if len(parts) > 1 else None)
    except Exception as e:
        return f"⚠️ {command} falhou: {type(e).__name__}: {e}"


def _process_updates(updates: list, bot_state: dict, offset: int) -> int:
    """Processa lista de updates e retorna o novo offset."""
    allowed_chat   = int(TELEGRAM_CHAT_ID)
    last_update_id = offset - 1

    for update in updates:
        uid = update.get("update_id", 0)
        if uid > last_update_id:
            last_update_id = uid

        msg = update.get("message") or update.get("edited_message")
        if not msg:
            continue

        chat_id = msg.get("chat", {}).get("id")
        if chat_id != allowed_chat:
            _log(f"{_ts()} | update_id={uid} | chat {chat_id} não autorizado — ignorado")
            continue

        text = msg.get("text", "")
        try:
            ok = _enviar(responder(text))
            _log(f"{_ts()} | {(text or '')[:40]} → {'enviado ✅' if ok else 'falhou ❌'}")
        except Exception as e:
            # Falha de um update não trava a fila: loga, avisa com _tg_send puro
            # (sem fatiar/v10, que podem ser a causa) e segue. Só o tipo vai ao
            # chat: a mensagem da exceção pode ter < > e quebrar o HTML.
            _log(f"{_ts()} | {(text or '')[:40]} → erro: {type(e).__name__}: {e}")
            _tg_send(f"⚠️ falha interna do bot: {type(e).__name__}")

    bot_state["last_update_id"] = last_update_id
    bot_state["last_run"] = _ts()
    _save_bot_state(bot_state)
    return last_update_id + 1


def _checar_env(codigo_saida: int):
    if not TELEGRAM_TOKEN:
        print("⚠  TELEGRAM_TOKEN não definido — bot inativo.")
        sys.exit(codigo_saida)
    if not TELEGRAM_CHAT_ID:
        print("⚠  TELEGRAM_CHAT_ID não definido — bot inativo.")
        sys.exit(codigo_saida)


def main():
    """Single-shot: processa os updates pendentes e sai."""
    _checar_env(0)
    _tg_register_commands()
    bot_state = _load_bot_state()
    offset    = bot_state.get("last_update_id", 0) + 1
    try:
        resp = requests.get(
            f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/getUpdates",
            params={"offset": offset, "timeout": 5, "limit": 100},
            timeout=15,
        )
        updates = resp.json().get("result", [])
    except Exception as exc:
        print(f"⚠  getUpdates falhou: {exc}")
        sys.exit(0)
    novo = _process_updates(updates, bot_state, offset)
    print(f"[bot] Processados {len(updates)} update(s). Offset salvo: {novo - 1}")


def main_daemon():
    """Modo daemon: long-polling contínuo com getUpdates timeout=60."""
    _checar_env(1)
    _tg_register_commands()
    _log(f"{_ts()} | [daemon] iniciado — long-polling ativo (v{BOT_VERSION})")

    bot_state = _load_bot_state()
    offset    = bot_state.get("last_update_id", 0) + 1

    while True:
        try:
            resp = requests.get(
                f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/getUpdates",
                params={"offset": offset, "timeout": 60, "limit": 10},
                timeout=70,
            )
            updates = resp.json().get("result", [])
            if updates:
                offset = _process_updates(updates, bot_state, offset)
                print(f"[daemon] Processados {len(updates)} update(s). Offset: {offset - 1}")
        except Exception as exc:
            _log(f"{_ts()} | [daemon] erro: {exc} — aguardando 5s")
            time.sleep(5)


if __name__ == "__main__":
    if "--daemon" in sys.argv:
        main_daemon()
    else:
        main()
