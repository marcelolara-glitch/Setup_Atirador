"""v10/relatorio.py — UM bloco de relatório por setup do REGISTRO, genérico.

Genérico quer dizer: não há nada aqui que saiba o nome de um setup. O módulo
itera o REGISTRO, lê `trades_v10` pela chave `(setup_id, config_hash)` e compõe
o mesmo bloco para qualquer ficha — inclusive uma que ainda não existe. Um
setup novo entra no relatório no mesmo commit em que entra no registro, sem
tocar neste arquivo. Foi essa a razão de ele nascer separado do [VIGIA]: os
blocos do DONCHIAN-A e do KIS shadow são um `build_*` por setup, e o terceiro
seria o terceiro de uma fila sem fim.

O formato visual é o dos blocos do [VIGIA] e a data vem do MESMO formatador
(`shadow.vigia._utc_date_of_ms`): duas réguas de data na mesma mensagem seriam
duas mensagens. O `_fmt_bps` de lá NÃO é usado de propósito — a unidade deste
bloco é USDT e %, e imprimir bps também só repetiria o mesmo número numa
terceira escala.

UNIDADE. O resultado é sempre LÍQUIDO — bruto menos duas pernas de
`custo_bps_por_perna`, a mesma conta que o runner grava em `pnl_bps_liq`. O
valor em USDT é uma CONVERSÃO de leitura sobre :data:`NOCIONAL_USDT`, não um
saldo de conta: não há alavancagem, não há composição, e cada trade entra com o
mesmo nocional. O rodapé de cada bloco diz isso — o número não circula sem a
premissa junto.

WIN/LOSS aqui é o SINAL DO LÍQUIDO, não o status. Os adaptadores nomeiam saída
de formas diferentes (`WIN`/`LOSS`, `WIN_TP1`..`LOSS_SL`, `REVERTIDO`), e um
relatório genérico não pode conhecer esses nomes. Quem paga a conta é o sinal.

ISOLAMENTO. Um setup que estoure vira uma LINHA DE ERRO no lugar do bloco dele.
Sumir em silêncio seria pior do que não ter relatório: a mensagem chegaria
completa e menor, e ninguém notaria.

DOIS relatórios, não um. :func:`build_report` é o QUADRO — as fichas ligadas
(:data:`v10.registro.ATIVOS`), uma vez por dia; ficha com `banca_usdt` sai na
quadro do dia (:func:`bloco_diario`), com a janela das últimas 24h. :func:`build_delta` é o que MUDOU desde a última janela
reportada, a cada 4h. O quadro responde "onde estamos"; o delta responde "o que
aconteceu". Um não substitui o outro, e por isso o delta usa bps E USDT (a
unidade em que um trade individual se lê) enquanto o quadro usa USDT e % (a
unidade em que uma série se lê).

HEARTBEAT. O delta sai MESMO sem evento: uma linha por setup, com abertas, em
aberto e acumulado. É a diferença entre "nada aconteceu" e "o cron não rodou" —
sem a linha, os dois casos chegariam como a mesma ausência de mensagem. Com
ela, ausência de mensagem é incidente.

A JANELA é persistida em :data:`MARCA_TABELA` e só avança quando o envio
CONFIRMA. Envio que falha não perde evento: a próxima run reporta a janela
maior. E reprocessar a mesma janela não duplica nada, porque a janela é
semiaberta ``(desde, ate]`` e o que já foi reportado ficou para trás da marca.
"""

from __future__ import annotations

import json
import logging
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from shadow.vigia import _utc_date_of_ms
from v10.runner import _bar_ms
from v10.schema import TABELA

# Fuso das MENSAGENS (não do cron, que segue em UTC). Offset fixo: o Brasil não
# tem horário de verão desde 2019, e assim a VM não depende de `tzdata`.
BRT = timezone(timedelta(hours=-3), "BRT")

__all__ = ["JANELA_PADRAO_MS", "LIMITE_TELEGRAM", "NOCIONAL_USDT", "RECENTES",
           "NOME_EXIBICAO", "bloco", "bloco_carteira", "bloco_delta", "bloco_diario",
           "build_delta", "linha_em_carteira", "linha_fechada",
           "secao_em_carteira", "secao_fechadas",
           "carteira", "build_report", "fatiar",
           "ler_marca", "run", "run_delta"]

# Nocional de referência por trade. Constante declarada, não parâmetro: o dia em
# que dois setups forem lidos com nocionais diferentes, a comparação entre eles
# deixa de existir. Alavancagem NÃO é assumida — 1.000 USDT é o tamanho da
# posição, não a margem.
NOCIONAL_USDT = 1000.0
RECENTES = 5              # quantos fechados recentes o bloco lista

# Estado do delta. Tabela PRÓPRIA, criada aqui e não em `v10/schema.py`: aquele
# arquivo é o schema dos TRADES, e marca de relatório não é trade. Criada sob
# demanda (`IF NOT EXISTS`) — quem só quer ler o quadro não paga por ela.
MARCA_TABELA = "relatorio_v10_marca"
MARCA_DELTA = "delta"
# Janela da PRIMEIRA run, quando ainda não há marca: uma barra de 4h. Não é o
# histórico inteiro de propósito — a primeira mensagem seria um despejo de tudo
# o que já existe, e o delta nasceria ilegível.
JANELA_PADRAO_MS = 14_400_000

# Teto de `sendMessage` da Bot API. Mensagem maior volta HTTP 400 e SOME — e a
# mensagem grande e justamente a que mais importa: barra com muitas inversoes e
# barra de virada de mercado. Por isso :func:`fatiar`, e nao um `msg[:4096]`.
LIMITE_TELEGRAM = 4096
# Reserva para o cabecalho de parte (``"(12/34)\n"``). Fixa: o tamanho do
# cabecalho depende do total de partes, que depende do corte — reservar o pior
# caso resolve a circularidade sem um segundo passe.
_RESERVA_CABECALHO = 12


def _usdt(bps) -> float:
    """bps de resultado -> USDT sobre :data:`NOCIONAL_USDT`."""
    return NOCIONAL_USDT * float(bps or 0.0) / 10_000.0


def _fmt_res(bps) -> str:
    """Resultado nas duas unidades pedidas: USDT e %. `None` -> 'n/a'."""
    if bps is None:
        return "n/a"
    return f"{_usdt(bps):+.2f} USDT ({float(bps) / 100.0:+.2f}%)"


def _liq(row, custo_bps: float) -> float:
    """Líquido em bps de uma linha fechada. Usa o que o runner gravou; recompõe
    a partir do bruto só se a coluna estiver vazia (linha de antes da coluna)."""
    if row["pnl_bps_liq"] is not None:
        return float(row["pnl_bps_liq"])
    return (row["pnl_pct"] or 0.0) * 100.0 - 2.0 * float(custo_bps)


def _corrente(row, custo_bps: float):
    """Líquido em bps de uma linha ABERTA, pela marcação que o runner carimbou
    em `exit_state_json`. `None` quando não há marcação — nunca imputado: um
    zero inventado aqui viraria 'no zero a zero' num trade que está sangrando."""
    try:
        estado = json.loads(row["exit_state_json"] or "{}") or {}
    except (TypeError, ValueError):
        return None
    pct = estado.get("pnl_corrente_pct")
    if pct is None:
        return None
    return float(pct) * 100.0 - 2.0 * float(custo_bps)


def _pior_mergulho(bps_em_ordem) -> float:
    """Pior queda pico-a-vale da curva ACUMULADA, em bps (<= 0).

    Não é a maior perda de um trade: é o quanto a curva chegou a devolver desde
    o topo dela. É o número que diz quanto de paciência o setup exigiu de quem
    o estivesse seguindo — e o único que aparece antes do saldo final.
    """
    pico = acum = pior = 0.0
    for x in bps_em_ordem:
        acum += float(x)
        pico = max(pico, acum)
        pior = min(pior, acum - pico)
    return pior


def _por_direcao(fechados, custo: float, direcao: str) -> tuple:
    linhas = [_liq(r, custo) for r in fechados if r["direction"] == direcao]
    return len(linhas), sum(linhas)


def bloco(conn, spec, now: datetime) -> str:
    """Compõe o bloco de UM setup. Puro: só lê o DB, não faz I/O de rede."""
    now = now.astimezone(timezone.utc)
    now_ms = int(now.timestamp() * 1000)
    cfg = spec.config_hash
    custo = float(getattr(spec, "custo_bps_por_perna", 0.0) or 0.0)
    barra_ms = _bar_ms(spec.tf)

    rows = conn.execute(
        "SELECT symbol, direction, entry_ts, status, exit_ts, pnl_pct, "
        f"pnl_bps_liq, exit_state_json FROM {TABELA} "
        "WHERE setup_id=? AND config_hash=?", (spec.setup_id, cfg)).fetchall()
    # Linhas do MESMO setup sob outra configuração não entram na conta (série
    # diferente), mas também não somem: viram uma linha de aviso.
    outras = conn.execute(
        f"SELECT COUNT(*) FROM {TABELA} WHERE setup_id=? AND config_hash<>?",
        (spec.setup_id, cfg)).fetchone()[0]

    abertas = sorted((r for r in rows if r["status"] == "OPEN"),
                     key=lambda r: int(r["entry_ts"]))
    fechados = [r for r in rows if r["status"] != "OPEN"]
    liq = [_liq(r, custo) for r in fechados]
    ganhos = sum(1 for x in liq if x > 0)
    perdas = sum(1 for x in liq if x < 0)
    zerados = len(liq) - ganhos - perdas
    saldo = sum(liq)
    em_aberto = [c for c in (_corrente(r, custo) for r in abertas) if c is not None]
    total = saldo + sum(em_aberto)
    nl, sl_ = _por_direcao(fechados, custo, "LONG")
    ns, ss_ = _por_direcao(fechados, custo, "SHORT")
    ordenados = sorted((r for r in fechados if r["exit_ts"]),
                       key=lambda r: int(r["exit_ts"]))
    mergulho = _pior_mergulho(_liq(r, custo) for r in ordenados)

    L = [f"🧭 <b>[V10] {spec.setup_id}</b> · <code>{cfg}</code> · {spec.mode} · "
         f"{spec.estado_ciclo}"]
    if spec.aviso:
        L.append(f"  ⚠️ {spec.aviso}")
    if outras:
        L.append(f"  ℹ️ {outras} linha(s) de outra configuração fora desta conta")
    L += ["", f"<b>ACUMULADO</b> · fechados {len(fechados)} · abertas {len(abertas)}",
          f"  WIN {ganhos} · LOSS {perdas}"
          + (f" · zero {zerados}" if zerados else "") + " (sinal do líquido)",
          f"  saldo {_fmt_res(saldo)}",
          f"  em aberto {_fmt_res(sum(em_aberto))}"
          + (f" · {len(abertas) - len(em_aberto)} sem marcação"
             if len(em_aberto) < len(abertas) else "")
          + f" · TOTAL {_fmt_res(total)}",
          f"  LONG n={nl} {_fmt_res(sl_)} · SHORT n={ns} {_fmt_res(ss_)}",
          f"  pior mergulho da curva {_fmt_res(mergulho)}",
          "", f"<b>ABERTAS</b> ({len(abertas)})"]
    L += [f"  {r['symbol']} {r['direction']} · "
          f"{(now_ms - int(r['entry_ts'])) // barra_ms}b · "
          f"{_fmt_res(_corrente(r, custo))}" for r in abertas] or ["  — nenhuma"]
    L += ["", "<b>FECHADOS</b> (recentes)"]
    L += [f"  {r['symbol']} {r['direction']} {r['status']} · "
          f"{_fmt_res(_liq(r, custo))} · {_utc_date_of_ms(r['exit_ts'])}"
          for r in reversed(ordenados[-RECENTES:])] or ["  — nenhum"]
    # Separador em ponto: o relatório é pt-BR e o `,` do format é en-US.
    nocional = f"{NOCIONAL_USDT:,.0f}".replace(",", ".")
    L += ["", f"  <i>nocional de referência {nocional} USDT/trade, sem "
              f"alavancagem e sem composição; líquido de 2×{custo:.0f} bps</i>"]
    return "\n".join(L)


def build_report(conn, now: datetime, specs=None) -> str:
    """Quadro diário: um bloco por ficha LIGADA. NÃO levanta.

    `specs` é injetável (lista ou o próprio dict do registro) para que o teste
    não precise do registro real; o default é :data:`v10.registro.ATIVOS`
    (mesma régua do :func:`build_delta`), importado tarde para que quem só quer
    o formatador não arraste os detectores junto. Ficha desligada não entra: o
    histórico dela ficaria com "abertas" que ninguém mais administra.

    Ficha com ``exit_params["banca_usdt"]`` sai no :func:`bloco_diario` —
    o que aconteceu na janela ``(now-24h, now]`` e onde a carteira está; NÃO
    é a mensagem de 4h (:func:`bloco_carteira`) repetida. As demais seguem no
    :func:`bloco`.
    """
    if specs is None:
        from v10.registro import ATIVOS
        specs = ATIVOS
    if isinstance(specs, dict):
        specs = list(specs.values())
    ate_ms = int(now.astimezone(timezone.utc).timestamp() * 1000)
    desde_ms = ate_ms - 24 * 3_600_000
    partes = []
    for spec in specs:
        sid = getattr(spec, "setup_id", "?")
        try:
            if "banca_usdt" in (getattr(spec, "exit_params", None) or {}):
                partes.append(bloco_diario(conn, spec, desde_ms, ate_ms))
                continue
            partes.append(bloco(conn, spec, now))
        except Exception as e:                    # isolamento: erro visível
            partes.append(f"🧭 <b>[V10] {sid}</b>\n"
                          f"  ⚠️ bloco indisponível: {type(e).__name__}: {e}")
    return "\n\n".join(partes)


# --- DELTA: o que mudou desde a última janela reportada -----------------------
def _fmt_bu(bps) -> str:
    """Resultado em bps E em USDT — a unidade de um trade individual."""
    if bps is None:
        return "n/a"
    return f"{float(bps):+.1f} bps ({_usdt(bps):+.2f} USDT)"


def _preco(x) -> str:
    """Preço legível sem escolher casas por token: BTC e DOGE na mesma régua."""
    return "n/a" if x is None else f"{float(x):.6g}"


def _utc_min_of_ms(ms) -> str:
    """`YYYY-MM-DD HH:MM` em UTC — a régua da janela do delta."""
    d = datetime.fromtimestamp(int(ms) / 1000, timezone.utc)
    return d.strftime("%Y-%m-%d %H:%M")


def _na_janela(ts, desde_ms, ate_ms) -> bool:
    """Janela SEMIABERTA `(desde, ate]`. Semiaberta é o que impede a barra de
    fronteira de ser reportada duas vezes — uma no fim de uma janela e outra no
    início da seguinte."""
    if ts is None:
        return False
    try:
        t = int(ts)
    except (TypeError, ValueError):
        return False
    return int(desde_ms) < t <= int(ate_ms)


def _conhecido_ms(ts, spec) -> int:
    """Hora em que um evento passou a EXISTIR: o fechamento da barra dele.

    A OKX carimba a vela com a hora de ABERTURA, e é essa hora que o adaptador
    grava em `entry_ts`, `exit_ts` e no `ts_ms` das parciais. Só que o evento
    só é conhecido quando a barra fecha — e é a run seguinte a esse fechamento
    que o grava. Filtrar a janela `(run anterior, run atual]` pela hora de
    abertura joga todo evento para a janela ANTERIOR à da run que o gravou,
    e ele some de todas (o caso de 03/12). Toda janela e toda hora de evento
    exibida passam por aqui."""
    return int(ts) + _bar_ms(spec.tf)


def _evento_na_janela(ts, spec, desde_ms, ate_ms) -> bool:
    """`_na_janela` sobre a hora em que o evento ficou conhecido."""
    try:
        t = _conhecido_ms(ts, spec)
    except (TypeError, ValueError):
        return False
    return _na_janela(t, desde_ms, ate_ms)


def _atraso(row):
    """`barras_atraso` gravado pelo adaptador `reverse` (PR-C): quantas barras a
    saída ficou atrás da inversão que a causou. `None` quando o modelo de saída
    não mede isso — nunca zero por omissão, que seria afirmar 'sem atraso'."""
    try:
        estado = json.loads(row["exit_state_json"] or "{}") or {}
    except (TypeError, ValueError):
        return None
    v = estado.get("barras_atraso")
    return None if v is None else int(v)


def _linha_saida(row, custo: float, barra_ms: int) -> str:
    atraso = _atraso(row)
    barras = (int(row["exit_ts"]) - int(row["entry_ts"])) // barra_ms
    return (f"  ▼ FECHOU {row['symbol']} {row['direction']} {row['status']} · "
            f"{_preco(row['exit_price'])} · {_fmt_bu(_liq(row, custo))} · "
            f"{barras}b" + ("" if atraso is None else f" · atraso {atraso}b"))


def _fmt_coleta(falhas) -> str:
    """Trecho de rodapé com os símbolos que NÃO resolveram nesta run.

    `falhas` é a lista de símbolos que o runner não conseguiu coletar (ou cujas
    barras não bastaram). Vazia ou `None` -> string vazia: rodapé só cresce
    quando há o que dizer.

    A CONTAGEM é o que sai na mensagem, e os primeiros nomes vão junto só para
    orientar — a lista inteira está no log, por símbolo. Sinal perdido não pode
    chegar como sinal ausente: sem esta linha, um setup que perdeu 30 dos 65
    símbolos manda o MESMO delta de um setup que avaliou os 65 e não viu nada.
    """
    nomes = [str(x) for x in (falhas or [])]
    if not nomes:
        return ""
    amostra = ", ".join(nomes[:3])
    resto = len(nomes) - 3
    return (f" · ⚠️ coleta {len(nomes)} falhou ({amostra}"
            + (f" +{resto}" if resto > 0 else "") + ")")


def _fmt_venue(alt) -> str:
    """Trecho de rodapé com os símbolos servidos por corretora NÃO primária.

    `alt` são as entradas ``"SYMBOL@venue"`` do `venue_alt` de
    :func:`v10.runner.rodar`. Vazia ou `None` -> string vazia, e é aí que está o
    cuidado: silêncio aqui é AUSÊNCIA DE INFORMAÇÃO, nunca a afirmação de que
    tudo veio da primária. Quem é servido pelo fallback leu régua diferente do
    resto da série — outra liquidez, outra taxa, outro fecho de barra —, e sem
    esta linha esse símbolo chega ao relatório como qualquer outro.
    """
    nomes = [str(x) for x in (alt or [])]
    if not nomes:
        return ""
    amostra = ", ".join(nomes[:3])
    resto = len(nomes) - 3
    return (f" · 🔀 venue {len(nomes)} fora da primária ({amostra}"
            + (f" +{resto}" if resto > 0 else "") + ")")


def bloco_delta(conn, spec, desde_ms, ate_ms, falhas=None, venue_alt=None) -> str:
    """O que mudou em UM setup na janela `(desde_ms, ate_ms]`. Puro: só lê o DB.

    COM evento: uma linha por ABRIU e por FECHOU, e um rodapé com a posição
    corrente. SEM evento: UMA linha só — o heartbeat. As duas formas trazem
    abertas, em aberto e acumulado, para que a leitura do estado não dependa de
    ter havido movimento.

    `falhas` são os símbolos que a coleta desta run não resolveu (o
    `falha_symbols` de :func:`v10.runner.rodar`). Entram no rodapé como
    contagem. `None` = sem informação de coleta (o delta rodou fora da run) e
    NÃO é o mesmo que zero falhas — por isso a ausência não imprime nada.

    `venue_alt` (``["SYMBOL@venue", ...]``) é o mesmo contrato para os símbolos
    servidos por corretora diferente da primária.
    """
    cfg = spec.config_hash
    custo = float(getattr(spec, "custo_bps_por_perna", 0.0) or 0.0)
    barra_ms = _bar_ms(spec.tf)
    rows = conn.execute(
        "SELECT symbol, direction, entry_ts, entry_price, status, exit_ts, "
        f"exit_price, pnl_pct, pnl_bps_liq, exit_state_json FROM {TABELA} "
        "WHERE setup_id=? AND config_hash=?", (spec.setup_id, cfg)).fetchall()

    abertas = [r for r in rows if r["status"] == "OPEN"]
    fechados = [r for r in rows if r["status"] != "OPEN"]
    acum = sum(_liq(r, custo) for r in fechados)
    marcadas = [c for c in (_corrente(r, custo) for r in abertas) if c is not None]
    sem_marca = len(abertas) - len(marcadas)
    rodape = (f"abertas {len(abertas)} · em aberto {_fmt_bu(sum(marcadas))}"
              + (f" ({sem_marca} sem marcação)" if sem_marca else "")
              + f" · acumulado {_fmt_bu(acum)}" + _fmt_coleta(falhas)
              + _fmt_venue(venue_alt))

    novas = sorted((r for r in rows if _na_janela(r["entry_ts"], desde_ms, ate_ms)),
                   key=lambda r: int(r["entry_ts"]))
    saidas = sorted((r for r in fechados
                     if _na_janela(r["exit_ts"], desde_ms, ate_ms)),
                    key=lambda r: int(r["exit_ts"]))
    if not novas and not saidas:
        return f"  · <b>{spec.setup_id}</b> — sem eventos · {rodape}"

    L = [f"🧭 <b>{spec.setup_id}</b> · <code>{cfg}</code> · "
         f"{len(novas)} abriu · {len(saidas)} fechou"]
    L += [f"  ▲ ABRIU {r['symbol']} {r['direction']} · {_preco(r['entry_price'])}"
          for r in novas]
    L += [_linha_saida(r, custo, barra_ms) for r in saidas]
    L.append(f"  {rodape}")
    return "\n".join(L)


# --- CARTEIRA: fichas com `banca_usdt` (kis_3489_final_4h) -----------------
# LEITURA DO ABERTO (a mesma em todas as seções): o "não realizado" de uma
# aberta é SÓ a fração restante marcada no último close; o que as parciais dela
# já executaram entra no REALIZADO. `pnl_corrente_pct` do runner traz as duas
# coisas somadas (realizado + resto), então aqui o resto é
# `pnl_corrente_pct - pnl_realizado_pct`. Somar as duas no aberto contaria a
# parcial duas vezes na banca. Custo: 2 × `custo_bps_por_perna` POR FRAÇÃO —
# parcial paga a fração dela, o resto paga a fração restante; somadas, 2 pernas
# cheias, a mesma conta do runner para o trade fechado.
_ROTULO_MODO = {"shadow": "paper"}
# Nome de exibição do cabeçalho. Fica AQUI, fora da ficha: na ficha entraria no
# `config_hash` e trocar um rótulo abriria uma série nova. Sem entrada, sai o
# `setup_id`.
NOME_EXIBICAO = {"kis_3489_final_4h": "KIS 34/89 4h"}
_MOTIVOS = ("stop", "flip")      # sempre impressos; outro motivo só se > 0


def _br(x, casas: int = 2, sinal: bool = True) -> str:
    """Número em formato brasileiro (milhar ponto, decimal vírgula). Com
    `sinal`, sempre explícito — e o negativo usa o menos tipográfico."""
    v = float(x)
    if round(v, casas) == 0:
        v = 0.0                                   # nada de "−0,00"
    txt = f"{abs(v):,.{casas}f}".replace(",", "_").replace(".", ",").replace("_", ".")
    if not sinal:
        return ("−" if v < 0 else "") + txt
    return ("−" if v < 0 else "+") + txt


def _estado(row) -> dict:
    try:
        return json.loads(row["exit_state_json"] or "{}") or {}
    except (TypeError, ValueError):
        return {}


def _perna_bps(row, preco, fracao: float, custo: float) -> float:
    """Líquido em bps de UMA parcial, já ponderado pela fração dela."""
    entry = float(row["entry_price"])
    sg = 1.0 if row["direction"] == "LONG" else -1.0
    bruto = sg * (float(preco) - entry) / entry * 10_000.0 if entry else 0.0
    return float(fracao) * (bruto - 2.0 * custo)


def _resto_bps(row, custo: float):
    """Não realizado (bps) da fração restante de uma aberta. `None` sem marca."""
    s = _estado(row)
    pct = s.get("pnl_corrente_pct")
    if pct is None:
        return None
    fr = float(s.get("fracao_restante", 1.0))
    resto_pct = float(pct) - float(s.get("pnl_realizado_pct") or 0.0)
    return resto_pct * 100.0 - fr * 2.0 * custo


def _perna_stop_bps(row, custo: float) -> float:
    """Líquido (bps) SÓ da perna que saiu no stop: a fração restante na saída.

    `pnl_pct` do trade = realizado das parciais + fração restante × retorno da
    saída, então a perna é `pnl_pct - pnl_realizado_pct`, menos o custo da
    fração dela. Sem estado de parciais (outro modelo), é o trade inteiro."""
    s = _estado(row)
    fr = float(s.get("fracao_restante", 1.0))
    perna_pct = float(row["pnl_pct"] or 0.0) - float(s.get("pnl_realizado_pct") or 0.0)
    return perna_pct * 100.0 - fr * 2.0 * custo


def _ler(conn, spec):
    return conn.execute(
        "SELECT symbol, direction, entry_ts, entry_price, status, exit_ts, "
        "exit_price, pnl_pct, pnl_bps_liq, exit_params_json, exit_state_json "
        f"FROM {TABELA} WHERE setup_id=? AND config_hash=?",
        (spec.setup_id, spec.config_hash)).fetchall()


def carteira(conn, spec, rows=None) -> dict:
    """Retrato da carteira AGORA, em USDT. Puro: só lê `trades_v10`.

    É a linha que o runner grava em `carteira_v10` a cada passada e a base das
    seções de resultado e Em carteira do delta e do quadro. Nocional das
    abertas = `mao_usdt` × fração restante (o tamanho que de fato segue na mão).
    """
    ep = spec.exit_params or {}
    mao = float(ep["mao_usdt"])
    custo = float(getattr(spec, "custo_bps_por_perna", 0.0) or 0.0)
    u = mao / 10_000.0
    rows = _ler(conn, spec) if rows is None else rows
    realizado = aberto = nocional = 0.0
    sem_marca = 0
    abertas = [r for r in rows if r["status"] == "OPEN"]
    for r in rows:
        if r["status"] != "OPEN":
            realizado += _liq(r, custo) * u       # trade inteiro, com parciais
    for r in abertas:
        s = _estado(r)
        realizado += sum(_perna_bps(r, p["preco"], p["fracao"], custo)
                         for p in s.get("parciais") or []) * u
        nocional += mao * float(s.get("fracao_restante", 1.0))
        b = _resto_bps(r, custo)
        if b is None:
            sem_marca += 1
        else:
            aberto += b * u
    return {"banca_usdt": float(ep["banca_usdt"]), "realizado_usdt": realizado,
            "aberto_usdt": aberto, "nocional_usdt": nocional,
            "n_abertas": len(abertas), "sem_marca": sem_marca}


def gravar_carteira(conn, spec, ts_ms) -> None:
    """Uma linha em `carteira_v10`. Idempotente no `(setup, config, ts_ms)`."""
    c = carteira(conn, spec)
    conn.execute(
        "INSERT OR REPLACE INTO carteira_v10 (ts_ms, setup_id, config_hash, "
        "banca_usdt, realizado_usdt, aberto_usdt, nocional_usdt, n_abertas) "
        "VALUES (?,?,?,?,?,?,?,?)",
        (int(ts_ms), spec.setup_id, spec.config_hash, c["banca_usdt"],
         c["realizado_usdt"], c["aberto_usdt"], c["nocional_usdt"],
         c["n_abertas"]))
    conn.commit()


def rebaixamento(bancas, inicial) -> tuple:
    """(atual, máximo) em % do pico, sobre a série de banca total.

    O pico começa na banca inicial: a carteira nasce nela, e uma série que já
    começasse abaixo dela teria a queda inicial escondida."""
    pico, atual, maximo = float(inicial), 0.0, 0.0
    for b in bancas:
        pico = max(pico, float(b))
        atual = (pico - float(b)) / pico * 100.0 if pico > 0 else 0.0
        maximo = max(maximo, atual)
    return atual, maximo


def _data_janela(desde_ms, ate_ms) -> str:
    """`14/11 05:00 → 09:00 BRT`; a data do fim só sai se mudar de dia (em BRT)."""
    d = datetime.fromtimestamp(int(desde_ms) / 1000, BRT)
    a = datetime.fromtimestamp(int(ate_ms) / 1000, BRT)
    fim = a.strftime("%H:%M") if a.date() == d.date() else a.strftime("%d/%m %H:%M")
    return f"{d.strftime('%d/%m %H:%M')} → {fim} BRT"


def _contas_carteira(conn, spec, rows, c) -> dict:
    """Contas do acumulado (banca, stops, exposição, rebaixamento). Uma conta
    só: o "Desde" do quadro diário só formata."""
    ep = spec.exit_params or {}
    banca0 = float(ep["banca_usdt"])
    alav = ep.get("alav")
    custo = float(getattr(spec, "custo_bps_por_perna", 0.0) or 0.0)
    u = float(ep["mao_usdt"]) / 10_000.0
    fechados = [r for r in rows if r["status"] != "OPEN"]
    banca = banca0 + c["realizado_usdt"] + c["aberto_usdt"]
    # Custo dos stops: só a perna que saiu no stop (liquidação fica fora — tem
    # contador próprio na Saúde). A contagem é de trades.
    stops = [r for r in fechados if str(r["status"]).lower() == "stop"]
    serie = [row[0] for row in conn.execute(
        "SELECT banca_usdt + realizado_usdt + aberto_usdt FROM carteira_v10 "
        "WHERE setup_id=? AND config_hash=? ORDER BY ts_ms",
        (spec.setup_id, spec.config_hash))] or [banca]
    dd_atual, dd_max = rebaixamento(serie, banca0)
    expo = c["nocional_usdt"] / banca if banca > 0 else 0.0
    margem = c["nocional_usdt"] / float(alav) if alav else None
    return {"banca": banca, "banca_pct": (banca - banca0) / banca0 * 100,
            "stops_usdt": sum(_perna_stop_bps(r, custo) for r in stops) * u,
            "n_stops": len(stops), "expo": expo, "margem": margem,
            "dd_atual": dd_atual, "dd_max": dd_max}


# Nome de exibição do motivo quando o status gravado é ASCII.
_MOTIVO_EXIBIDO = {"liquidacao": "liquidação"}


def _por_motivo(fechados) -> str:
    """` · stop n · flip n` (+ outro motivo só se > 0)."""
    mot = [str(r["status"]).lower() for r in fechados]
    nomes = list(_MOTIVOS) + sorted(set(mot) - set(_MOTIVOS))
    return "".join(f" · {_MOTIVO_EXIBIDO.get(m, m)} {mot.count(m)}" for m in nomes
                   if m in _MOTIVOS or mot.count(m))


def _pernas_vivas(rows, spec, desde_ms, ate_ms) -> list:
    """Parciais conhecidas na janela, SÓ de trades que seguem abertos no fim
    dela. Parcial de trade que fechou na janela já está no resultado do trade
    inteiro em Fechou; repeti-la seria contar duas vezes. "Segue aberto" é
    pela hora em que a saída ficou conhecida (:func:`_conhecido_ms`), a mesma
    régua da janela. -> [(parcial, row)]."""
    vivos = [r for r in rows if r["exit_ts"] is None
             or _conhecido_ms(r["exit_ts"], spec) > int(ate_ms)]
    return [(p, r) for r in vivos for p in _estado(r).get("parciais") or []
            if _evento_na_janela(p.get("ts_ms"), spec, desde_ms, ate_ms)]


# --- QUADRO DIÁRIO: o que aconteceu no dia (fichas com `banca_usdt`) ---------
# Mesma leitura do aberto e mesmas contas do delta por seções (nenhuma conta
# nova de P&L): o quadro só recorta a janela de outro jeito e diz QUAIS pares
# abriram, fecharam e pegaram parcial. As seções saem em funções próprias para
# que o bot (/posicoes, /trade, /fechados) use o MESMO formato.
#
# FORMATO (v2, aprovado em 03/12; delta de 4h no mesmo layout em 04/12). HTML
# do Telegram. "USDT" aparece UMA vez, no cabeçalho ("valores em USDT");
# símbolo sem o sufixo USDT; direção em minúsculas; entrada EXATAMENTE como
# gravada e os demais preços do trade com as casas dela (:func:`_px_trade`);
# dinheiro, % e ATR em formato BR. Hora de evento = fechamento da barra
# (`_conhecido_ms`), NO COMEÇO da linha do evento.
_DIA_MS = 24 * 3_600_000
_H_MS = 3_600_000
_DIAS_SEMANA = ("seg", "ter", "qua", "qui", "sex", "sáb", "dom")
_RECUO = "   "


def _u(spec) -> float:
    return float((spec.exit_params or {})["mao_usdt"]) / 10_000.0


def _custo(spec) -> float:
    return float(getattr(spec, "custo_bps_por_perna", 0.0) or 0.0)


def _params(row) -> dict:
    try:
        return json.loads(row["exit_params_json"] or "{}") or {}
    except (TypeError, ValueError, IndexError, KeyError):
        return {}


def _filtrar(rows, symbol):
    if symbol is None:
        return list(rows)
    return [r for r in rows if str(r["symbol"]).upper() == str(symbol).upper()]


def _sym(symbol) -> str:
    """`HYPEUSDT` -> `HYPE`; símbolo sem o sufixo fica como está."""
    s = str(symbol)
    return s[:-4] if s.endswith("USDT") and len(s) > 4 else s


def _par(row) -> str:
    return f"{_sym(row['symbol'])} {str(row['direction']).lower()}"


def _px(x) -> str:
    """Entrada exatamente como gravada no banco: sem arredondar, com ponto, sem
    o `.0` de preço inteiro (`3000.0` -> `3000`) e sem notação científica."""
    if x is None:
        return "n/d"
    txt = format(Decimal(repr(float(x))), "f")
    return txt[:-2] if txt.endswith(".0") else txt


def _casas(x) -> int:
    """Casas decimais com que `x` foi gravado (`0.005013` -> 6, `3000.0` -> 0)."""
    return max(0, -Decimal(repr(float(x))).normalize().as_tuple().exponent)


def _px_trade(row, preco) -> str:
    """Preço CALCULADO de um trade (stop, parcial, saída, liquidação) com as
    mesmas casas decimais da entrada, arredondado. A entrada vem da corretora;
    os outros saem de conta e carregariam 16 dígitos de ruído
    (`0.0074222142857142855`). Sem entrada gravada, o preço como está."""
    if preco is None:
        return "n/d"
    entrada = _col(row, "entry_price")
    if entrada is None:
        return _px(preco)
    return f"{float(preco):.{_casas(entrada)}f}"


def _sinal(v) -> str:
    """🟢/🔴/⚪ pelo valor ARREDONDADO ao centavo: 0,00 é ⚪, nunca 🟢/🔴."""
    r = round(float(v), 2)
    return "🟢" if r > 0 else ("🔴" if r < 0 else "⚪")


def _num_atr(x, sinal: bool = True) -> str:
    """Nível em ATR: `+3`, `+1,5` (inteiro sem casa)."""
    return _br(x, 0 if float(x).is_integer() else 1, sinal)


def _hora(ms, ate_ms) -> str:
    """`HH:MM` se o evento é do mesmo dia (BRT) que `ate`; senão `dd/mm HH:MM`.
    `ate_ms` `None` (bot sem referência) -> sempre com a data."""
    d = datetime.fromtimestamp(int(ms) / 1000, BRT)
    if ate_ms is not None and \
            d.date() == datetime.fromtimestamp(int(ate_ms) / 1000, BRT).date():
        return d.strftime("%H:%M")
    return d.strftime("%d/%m %H:%M")


def _idade(ms) -> str:
    """`12h` abaixo de 24h; senão `3d16h`."""
    h = max(int(ms), 0) // _H_MS
    return f"{h}h" if h < 24 else f"{h // 24}d{h % 24}h"


def _atr_mov(row, preco):
    """Deslocamento em ATR desde a entrada: `sinal × (preço − entrada) / ATR`,
    com o ATR da ENTRADA (`exit_params_json.atr_value`). `None` sem dado."""
    atr = _params(row).get("atr_value")
    if preco is None or not atr or row["entry_price"] is None:
        return None
    sg = 1.0 if row["direction"] == "LONG" else -1.0
    return sg * (float(preco) - float(row["entry_price"])) / float(atr)


def _fmt_atr(v) -> str:
    return "ATR n/d" if v is None else f"{_br(v, 1)} ATR"


def _col(row, nome):
    try:
        return row[nome]
    except (IndexError, KeyError):
        return None


def linha_fechada(row, spec, ate_ms=None) -> str:
    """`17:00 HYPE short · stop · −51,82 · −3,0 ATR`. Resultado = trade
    inteiro; com parcial, `(parciais +x)` logo depois dele. Hora =
    fechamento da barra da saída, no começo."""
    custo, u = _custo(spec), _u(spec)
    parc = _estado(row).get("parciais") or []
    res = _br(_liq(row, custo) * u)
    if parc:
        v = sum(_perna_bps(row, p["preco"], p["fracao"], custo) for p in parc) * u
        res += f" (parciais {_br(v)})"
    motivo = str(row["status"]).lower()
    motivo = "liq ⚠️" if motivo == "liquidacao" else motivo
    return (f"{_hora(_conhecido_ms(row['exit_ts'], spec), ate_ms)} "
            f"{_par(row)} · {motivo} · {res} · "
            f"{_fmt_atr(_atr_mov(row, _col(row, 'exit_price')))}")


def _resto_usdt(row, spec):
    b = _resto_bps(row, _custo(spec))
    return None if b is None else b * _u(spec)


def linha_em_carteira(row, spec, ate_ms) -> str:
    """`🟢 PARTI long · +111,85 · +2,6 ATR · 4d12h`. Valor = só a fração
    restante; ATR pelo último close; idade desde a entrada conhecida."""
    idade = _idade(int(ate_ms) - _conhecido_ms(row["entry_ts"], spec))
    v = _resto_usdt(row, spec)
    if v is None:
        return f"⚪ {_par(row)} · sem marcação · {idade}"
    atr = _atr_mov(row, _estado(row).get("ultimo_close"))
    return f"{_sinal(v)} {_par(row)} · {_br(v)} · {_fmt_atr(atr)} · {idade}"


def _detalhe_posicao(row, spec) -> str:
    """`BLUR short · entrada 0.005013 · stop 0.007422 · parciais 0/2`."""
    s, p = _estado(row), _params(row)
    previstas = len(p.get("parciais") or (spec.exit_params or {}).get("parciais") or [])
    stop = s.get("stop_vigente", p.get("stop_price"))
    return (f"{_par(row)} · entrada {_px(row['entry_price'])} · "
            f"stop {_px_trade(row, stop)} · "
            f"parciais {len(s.get('parciais') or [])}/{previstas}")


def _legenda(spec) -> str:
    """`<i>ATR desde a entrada · stop −3 · parciais +3 e +6</i>`, gerada da
    ficha (`stop_k`, níveis de `parciais`) — nunca escrita à mão."""
    ep = spec.exit_params or {}
    partes = ["ATR desde a entrada"]
    if ep.get("stop_k") is not None:
        partes.append(f"stop {_num_atr(-abs(float(ep['stop_k'])))}")
    niveis = [_num_atr(float(n)) for n, _ in (ep.get("parciais") or [])]
    if niveis:
        partes.append("parciais " + (niveis[0] if len(niveis) == 1 else
                                     ", ".join(niveis[:-1]) + " e " + niveis[-1]))
    return "<i>" + " · ".join(partes) + "</i>"


def secao_fechadas(conn, spec, desde_ms, ate_ms, titulo="Fechou",
                   symbol=None, ultimos=None, resumo=True) -> list:
    """Fechadas CONHECIDAS em `(desde, ate]` (:func:`_conhecido_ms`), mais
    antigas primeiro. `ultimos` = só as N mais recentes (a contagem e o total
    também). `resumo` acrescenta ganhos/perdas por motivo (o bot usa; o
    Movimento do quadro não)."""
    custo, u = _custo(spec), _u(spec)
    rows = _filtrar(_ler(conn, spec), symbol)
    fech = sorted((r for r in rows if r["status"] != "OPEN"
                   and _evento_na_janela(r["exit_ts"], spec, desde_ms, ate_ms)),
                  key=lambda r: int(r["exit_ts"]))
    if ultimos is not None:
        fech = fech[-int(ultimos):]
    if not fech:
        return [f"▼ {titulo}: nenhuma"]
    liq = [_liq(r, custo) for r in fech]
    L = [f"▼ {titulo} ({len(fech)}) · {_br(sum(liq) * u)}"]
    L += [_RECUO + linha_fechada(r, spec, ate_ms) for r in fech]
    if resumo:
        L.append(f"Ganhos {sum(1 for x in liq if x > 0)} · "
                 f"perdas {sum(1 for x in liq if x < 0)} · por motivo: "
                 + _por_motivo(fech)[3:])
    return L


def secao_em_carteira(conn, spec, ate_ms, symbol=None) -> list:
    """Abertas da mais ANTIGA para a mais nova (`entry_ts`), uma linha cada, e
    o detalhe (entrada, stop, parciais) num único `<blockquote expandable>`
    na mesma ordem. Sem marcação: ⚪ e fora do total."""
    rows = _filtrar(_ler(conn, spec), symbol)
    abertas = sorted((r for r in rows if r["status"] == "OPEN"),
                     key=lambda r: (int(r["entry_ts"]), str(r["symbol"])))
    if not abertas:
        return ["📂 <b>Em carteira · 0</b>", "nenhuma posição"]
    tot = carteira(conn, spec, rows)["aberto_usdt"]
    return ([f"📂 <b>Em carteira · {len(abertas)} · {_sinal(tot)} {_br(tot)}</b>",
             _legenda(spec)]
            + [linha_em_carteira(r, spec, ate_ms) for r in abertas]
            + ["<blockquote expandable>"
               + "\n".join(_detalhe_posicao(r, spec) for r in abertas)
               + "</blockquote>"])


def _partida(conn, spec, desde_ms) -> dict:
    """Retrato da carteira no INÍCIO da janela: a última linha de
    `carteira_v10` com `ts_ms <= desde`. Sem ela (primeiro dia), a banca
    inicial com realizado e aberto zero."""
    r = conn.execute(
        "SELECT banca_usdt, realizado_usdt, aberto_usdt FROM carteira_v10 "
        "WHERE setup_id=? AND config_hash=? AND ts_ms <= ? "
        "ORDER BY ts_ms DESC LIMIT 1",
        (spec.setup_id, spec.config_hash, int(desde_ms))).fetchone()
    if r is None:
        return {"banca_usdt": float(spec.exit_params["banca_usdt"]),
                "realizado_usdt": 0.0, "aberto_usdt": 0.0}
    return {"banca_usdt": float(r[0]), "realizado_usdt": float(r[1]),
            "aberto_usdt": float(r[2])}


def _cabecalho(spec, emoji: str, titulo: str, ate_ms, janela: str) -> list:
    """Três linhas, as mesmas no quadro diário e no delta de 4h: título com o
    dia (BRT) de `ate`, identidade da ficha e, em itálico, a janela com o
    único "USDT" da mensagem."""
    ep = spec.exit_params or {}
    a_dt = datetime.fromtimestamp(int(ate_ms) / 1000, BRT)
    alav = ep.get("alav")
    modo = _ROTULO_MODO.get(spec.mode, spec.mode)
    return [f"{emoji} <b>{titulo} · {_DIAS_SEMANA[a_dt.weekday()]} "
            f"{a_dt.strftime('%d/%m')}</b>",
            f"{NOME_EXIBICAO.get(spec.setup_id, spec.setup_id)} · {modo}"
            + (f" · {_br(alav, 0, False)}x" if alav else ""),
            f"<i>{janela} · valores em USDT</i>"]


def _janela_brt(desde_ms, ate_ms) -> str:
    """`13:16 → 17:16 BRT` no mesmo dia (BRT); senão as duas pontas com data:
    `03/12 21:16 → 04/12 01:16 BRT`."""
    d = datetime.fromtimestamp(int(desde_ms) / 1000, BRT)
    a = datetime.fromtimestamp(int(ate_ms) / 1000, BRT)
    fmt = "%H:%M" if a.date() == d.date() else "%d/%m %H:%M"
    return f"{d.strftime(fmt)} → {a.strftime(fmt)} BRT"


def _secao_resultado(conn, spec, rows, c, desde_ms, rotulo: str,
                     pct: bool = True) -> list:
    """Banca agora e o resultado da janela: `X = A + B`, com A (realizado) e
    B (aberto) arredondados ao centavo ANTES da soma — a identidade vale na
    tela, não só na conta. Ponto de partida = :func:`_partida` em `desde`;
    fim = :func:`carteira` agora. `pct` acrescenta a variação de X sobre a
    banca da partida."""
    ini = _partida(conn, spec, desde_ms)
    k = _contas_carteira(conn, spec, rows, c)
    a = round(c["realizado_usdt"] - ini["realizado_usdt"], 2)
    b = round(c["aberto_usdt"] - ini["aberto_usdt"], 2)
    x = round(a + b, 2)
    banca_ini = ini["banca_usdt"] + ini["realizado_usdt"] + ini["aberto_usdt"]
    var = (f" ({_br(x / banca_ini * 100 if banca_ini else 0.0, 1)}%)"
           if pct else "")
    return [f"💰 <b>Banca {_br(k['banca'], 2, False)}</b> ({_br(k['banca_pct'], 1)}%)",
            f"{_sinal(x)} {rotulo} {_br(x)}{var}",
            f"realizado {_br(a)} · aberto {_br(b)}"]


def _secao_movimento(conn, spec, rows, desde_ms, ate_ms) -> list:
    """Abriu, Fechou e Parcial CONHECIDOS em `(desde, ate]`
    (:func:`_conhecido_ms`), a hora no começo de cada item."""
    custo, u = _custo(spec), _u(spec)
    L = ["📌 <b>Movimento</b>"]
    novas = sorted((r for r in rows
                    if _evento_na_janela(r["entry_ts"], spec, desde_ms, ate_ms)),
                   key=lambda r: int(r["entry_ts"]))
    if novas:
        L.append(f"▲ Abriu ({len(novas)})")
        L += [f"{_RECUO}{_hora(_conhecido_ms(r['entry_ts'], spec), ate_ms)} "
              f"{_par(r)}" for r in novas]
    else:
        L.append("▲ Abriu: nenhuma")
    L += secao_fechadas(conn, spec, desde_ms, ate_ms, resumo=False)
    # Parciais só de quem segue aberto (ver _pernas_vivas)
    pernas = sorted(_pernas_vivas(rows, spec, desde_ms, ate_ms),
                    key=lambda pr: int(pr[0]["ts_ms"]))
    vp = [_perna_bps(r, p["preco"], p["fracao"], custo) * u for p, r in pernas]
    if pernas:
        L.append(f"◐ Parcial ({len(pernas)}) · {_br(sum(vp))}")
        for (p, r), v in zip(pernas, vp):
            nivel = p.get("nivel_atr")
            em = "" if nivel is None else f" em {_num_atr(nivel)} ATR"
            L.append(f"{_RECUO}{_hora(_conhecido_ms(p['ts_ms'], spec), ate_ms)} "
                     f"{_par(r)} · {round(float(p['fracao']) * 100)}%{em} · "
                     f"{_br(v)}")
    else:
        L.append("◐ Parcial: nenhuma")
    return L


def bloco_diario(conn, spec, desde_ms, ate_ms) -> str:
    """Quadro diário de uma ficha com `banca_usdt`. Puro: só lê o DB.

    Diz o que ACONTECEU na janela `(desde, ate]` — resultado do dia, quais
    pares abriram, fecharam e pegaram parcial — e onde a carteira está.
    Cabeçalho, resultado, Movimento e Em carteira são as MESMAS funções do
    delta de 4h (:func:`bloco_carteira`); só o "Desde" e a Saúde por rodadas
    são do quadro.
    """
    custo = _custo(spec)
    rows = _ler(conn, spec)
    c = carteira(conn, spec, rows)
    a_dt = datetime.fromtimestamp(int(ate_ms) / 1000, BRT)
    janela = (f"{(int(ate_ms) - int(desde_ms)) // _H_MS}h até "
              f"{a_dt.strftime('%H:%M')} BRT")
    L = _cabecalho(spec, "📋", "Quadro diário", ate_ms, janela) + [""]
    L += _secao_resultado(conn, spec, rows, c, desde_ms, "Hoje") + [""]
    L += _secao_movimento(conn, spec, rows, desde_ms, ate_ms) + [""]
    L += secao_em_carteira(conn, spec, ate_ms) + [""]

    # DESDE — acumulado da série
    k = _contas_carteira(conn, spec, rows, c)
    fech = [r for r in rows if r["status"] != "OPEN"]
    liq = [_liq(r, custo) for r in fech]
    liqs = sum(1 for r in fech if str(r["status"]).lower() == "liquidacao")
    if rows:
        primeiro = min(int(r["entry_ts"]) for r in rows)
        L.append("📊 <b>Desde "
                 + datetime.fromtimestamp(primeiro / 1000, BRT).strftime("%d/%m")
                 + "</b>")
    else:
        L.append("📊 <b>Acumulado</b>")
    L += [f"Fechados {len(fech)} · ganhos {sum(1 for v in liq if v > 0)} · "
          f"perdas {sum(1 for v in liq if v < 0)} · liquidações {liqs}",
          f"Realizado {_br(c['realizado_usdt'])} · "
          f"stops {_br(k['stops_usdt'])} ({k['n_stops']})",
          f"Exposição {_br(k['expo'], 1, False)}×"
          + ("" if k["margem"] is None else f" · margem {_br(k['margem'], 0, False)}"),
          f"Rebaixamento {_br(k['dd_atual'], 1, False)}% · "
          f"máx {_br(k['dd_max'], 1, False)}%", ""]

    # SAÚDE — `carteira_v10` é o único registro persistido de que o runner
    # passou: uma linha por rodada.
    n = conn.execute(
        "SELECT COUNT(*) FROM carteira_v10 WHERE setup_id=? AND config_hash=? "
        "AND ts_ms > ? AND ts_ms <= ?",
        (spec.setup_id, spec.config_hash, int(desde_ms), int(ate_ms))).fetchone()[0]
    esperadas = (int(ate_ms) - int(desde_ms)) // (_bar_ms(spec.tf)
                                                  * int(spec.cadencia_barras or 1))
    L.append(f"{'✅' if n >= esperadas else '⚠️'} Rodadas {n}/{esperadas}")
    return "\n".join(L)


def _saude_delta(spec, falhas, guarda, venue_alt) -> str:
    """`✅ Coleta 65/65 · guarda 0`. ⚠️ quando falta moeda ou a guarda barrou
    alguma entrada; ⚪ quando a run não informou `falhas` ou `guarda` (`None`,
    delta rodado sozinho) e não há problema conhecido — ausência de
    informação não é afirmação de que está tudo limpo."""
    n = len(spec.symbols)
    coleta = "n/d" if falhas is None else f"{n - len(falhas)}/{n}"
    g = "n/d" if guarda is None else str(len(guarda))
    if falhas or guarda:
        marca = "⚠️"
    elif falhas is None or guarda is None:
        marca = "⚪"
    else:
        marca = "✅"
    return f"{marca} Coleta {coleta} · guarda {g}" + _fmt_venue(venue_alt)


def bloco_carteira(conn, spec, desde_ms, ate_ms, falhas=None, venue_alt=None,
                   guarda=None) -> str:
    """Delta de 4h de uma ficha com `banca_usdt` (layout v2). Puro: só lê o DB.

    A mensagem inteira, cabeçalho incluído. Cabeçalho, resultado
    (`Na janela` = `realizado` + `aberto`, no centavo), Movimento e Em
    carteira são as funções do quadro diário, sobre `(desde, ate]`; só a
    Saúde é daqui (:func:`_saude_delta`). Movimento e Em carteira saem
    SEMPRE — são o heartbeat. O acumulado (Desde) e as liquidações somadas
    ficam no quadro diário.
    """
    rows = _ler(conn, spec)
    c = carteira(conn, spec, rows)
    L = _cabecalho(spec, "⚡", f"Rodada {str(spec.tf).lower()}", ate_ms,
                   _janela_brt(desde_ms, ate_ms)) + [""]
    L += _secao_resultado(conn, spec, rows, c, desde_ms, "Na janela",
                          pct=False) + [""]
    L += _secao_movimento(conn, spec, rows, desde_ms, ate_ms) + [""]
    L += secao_em_carteira(conn, spec, ate_ms) + [""]
    L.append(_saude_delta(spec, falhas, guarda, venue_alt))
    return "\n".join(L)


def build_delta(conn, specs, desde_ms, ate_ms, coleta=None, venue=None,
                guarda=None) -> str:
    """O delta de 4h de cada ficha ligada. NÃO levanta.

    `specs` default é :data:`v10.registro.ATIVOS`, não o REGISTRO inteiro: uma
    ficha desligada reportaria zeros a cada 4h e daria a impressão de estar
    sendo observada. O quadro diário (:func:`build_report`) usa a mesma régua.

    `coleta` é ``{setup_id: [símbolos que falharam]}``, montado por
    :func:`v10.runner.main` a partir do que `rodar_todos` devolveu. `None`
    (delta rodado sozinho) não é afirmação de que a coleta foi limpa. `venue`
    é o par disso para a corretora que serviu (``{setup_id: ["SYMBOL@venue",
    ...]}``), com a mesma leitura da ausência: nada impresso não quer dizer
    "tudo OKX". `guarda` (mesma forma) traz os símbolos barrados pela guarda
    de :func:`v10.runner._abrir`.

    Ficha com ``exit_params["banca_usdt"]`` sai como mensagem própria
    (:func:`bloco_carteira`, com cabeçalho dela). As demais seguem no formato
    de uma linha por evento, sob o cabeçalho ``[V10Δ]`` com a janela; um
    bloco que estoura vira linha de erro nesse grupo.
    """
    if specs is None:
        from v10.registro import ATIVOS
        specs = ATIVOS
    if isinstance(specs, dict):
        specs = list(specs.values())
    blocos, linhas = [], []
    for spec in specs:
        sid = getattr(spec, "setup_id", "?")
        try:
            if "banca_usdt" in (getattr(spec, "exit_params", None) or {}):
                blocos.append(bloco_carteira(conn, spec, desde_ms, ate_ms,
                                             falhas=(coleta or {}).get(sid),
                                             venue_alt=(venue or {}).get(sid),
                                             guarda=(guarda or {}).get(sid)))
                continue
            linhas.append(bloco_delta(conn, spec, desde_ms, ate_ms,
                                      falhas=(coleta or {}).get(sid),
                                      venue_alt=(venue or {}).get(sid)))
        except Exception as e:                    # isolamento: erro visível
            linhas.append(f"  · <b>{sid}</b> — ⚠️ delta indisponível: "
                          f"{type(e).__name__}: {e}")
    if linhas or not blocos:
        blocos.append("\n".join([f"⚡ <b>[V10Δ]</b> "
                                 f"{_data_janela(desde_ms, ate_ms)}"] + linhas))
    return "\n\n".join(blocos)


# --- marca da janela ---------------------------------------------------------
def _garantir_marca(conn) -> None:
    conn.execute(f"CREATE TABLE IF NOT EXISTS {MARCA_TABELA} ("
                 "chave TEXT PRIMARY KEY, ate_ms INTEGER NOT NULL, "
                 "atualizado_em TEXT)")


def ler_marca(conn, chave: str = MARCA_DELTA):
    """Fim da última janela reportada COM SUCESSO, em epoch-ms. `None` se nunca."""
    _garantir_marca(conn)
    r = conn.execute(f"SELECT ate_ms FROM {MARCA_TABELA} WHERE chave=?",
                     (chave,)).fetchone()
    return None if r is None else int(r[0])


def gravar_marca(conn, ate_ms, chave: str = MARCA_DELTA) -> None:
    """Avança a marca. Chamado SÓ depois de o envio confirmar."""
    _garantir_marca(conn)
    conn.execute(
        f"INSERT INTO {MARCA_TABELA} (chave, ate_ms, atualizado_em) VALUES (?,?,?) "
        "ON CONFLICT(chave) DO UPDATE SET ate_ms=excluded.ate_ms, "
        "atualizado_em=excluded.atualizado_em",
        (chave, int(ate_ms),
         datetime.now(timezone.utc).isoformat(timespec="seconds")))
    conn.commit()


# --- envio -------------------------------------------------------------------
def _default_send(text: str) -> bool:
    # Mesmo transporte do [VIGIA] (shadow/vigia.py:222): `_tg_send` do
    # telegram.py, que é o canal cru. Import lazy — quem só formata não arrasta
    # a dependência de rede junto.
    from telegram import _tg_send
    return _tg_send(text)


def fatiar(msg: str, limite: int = LIMITE_TELEGRAM) -> list[str]:
    """Fatia `msg` em partes numeradas que cabem em `limite` caracteres.

    Fatiar, NÃO truncar. Concatenar os corpos das partes (tudo depois do
    cabeçalho ``(i/n)\\n``) reconstrói `msg` caractere por caractere — a
    mensagem grande é justamente a que mais importa, e um `msg[:4096]` cortaria
    exatamente a barra de virada de mercado.

    O corte prefere fronteira de linha (uma linha do delta é uma unidade de
    leitura, e o HTML das linhas fica fechado dentro delas). Linha maior que o
    limite é cortada no meio — perder um `<b>` é melhor que perder a linha.

    Mensagem que já cabe volta como lista de UM elemento, sem cabeçalho: o caso
    normal continua chegando exatamente como antes deste PR.
    """
    if len(msg) <= limite:
        return [msg]
    # `<blockquote expandable>` aberto numa parte e fechado na seguinte deixa
    # as duas com HTML quebrado (o Telegram recusa). Quando a mensagem tem
    # blockquote, a parte reserva espaço para fechar e reabrir a tag.
    tem_bq = _BQ_ABRE in msg
    util = max(int(limite) - _RESERVA_CABECALHO
               - (len(_BQ_ABRE) + len(_BQ_FECHA) if tem_bq else 0), 1)
    # Mantém o "\n" colado na linha que o precede: a concatenação das partes
    # tem de devolver a string original, e um separador descartado no split
    # seria um caractere perdido.
    linhas = msg.splitlines(keepends=True)
    corpos, atual = [], ""
    for linha in linhas:
        while len(linha) > util:                  # linha sozinha maior que a parte
            if atual:
                corpos.append(atual)
                atual = ""
            corte = util
            tag = linha.rfind("<", 0, util)       # não corta no meio de uma tag
            if tag > 0 and linha.find(">", tag, util) < 0:
                corte = tag
            corpos.append(linha[:corte])
            linha = linha[corte:]
        if len(atual) + len(linha) > util:
            corpos.append(atual)
            atual = ""
        atual += linha
    if atual:
        corpos.append(atual)
    if tem_bq:
        corpos = _balancear_blockquote(corpos)
    total = len(corpos)
    return [f"({i}/{total})\n{c}" for i, c in enumerate(corpos, 1)]


_BQ_ABRE = "<blockquote expandable>"
_BQ_FECHA = "</blockquote>"


def _balancear_blockquote(corpos: list) -> list:
    """Parte que termina dentro de um blockquote ganha `</blockquote>` no fim;
    a seguinte, `<blockquote expandable>` no começo. Cada parte sai fechada."""
    out, dentro = [], False
    for c in corpos:
        ini = dentro
        for pos in sorted([(i, True) for i in _achar(c, "<blockquote")]
                          + [(i, False) for i in _achar(c, _BQ_FECHA)]):
            dentro = pos[1]
        fim = dentro
        if ini:
            c = _BQ_ABRE + c
        if fim:
            c = c + _BQ_FECHA
        out.append(c)
    return out


def _achar(txt: str, sub: str) -> list:
    i, achados = txt.find(sub), []
    while i >= 0:
        achados.append(i)
        i = txt.find(sub, i + 1)
    return achados


def _enviar(msg: str, send_fn, log) -> bool:
    """Envia e devolve se foi. Falha é SILENCIOSA: warning e segue. O banco é a
    fonte de verdade — mensagem é leitura dele, não o registro.

    Mensagem acima de :data:`LIMITE_TELEGRAM` vai em partes numeradas. Só
    devolve `True` se TODAS as partes forem entregues: uma parte perdida é um
    delta incompleto, e a marca não pode avançar sobre ele.
    """
    envia = send_fn or _default_send
    partes = fatiar(msg)
    if len(partes) > 1:
        log.info(f"[v10] mensagem de {len(msg)} chars enviada em "
                 f"{len(partes)} partes (limite {LIMITE_TELEGRAM})")
    tudo = True
    for i, parte in enumerate(partes, 1):
        try:
            ok = bool(envia(parte))
        except Exception as e:
            log.warning(f"[v10] falha no envio da parte {i}/{len(partes)}: "
                        f"{type(e).__name__}: {e}")
            ok = False
        if not ok:
            log.warning(f"[v10] parte {i}/{len(partes)} nao entregue")
        tudo = tudo and ok
    return tudo


def _abrir_conn(db_path):
    from v10.schema import connect
    return connect() if db_path is None else connect(db_path)


def run(now: datetime | None = None, send_fn=None, specs=None, db_path=None,
        log=None):
    """Quadro completo, uma vez por dia. -> `(mensagem, enviado)`."""
    log = log or logging.getLogger("v10.relatorio")
    now = now or datetime.now(timezone.utc)
    conn = _abrir_conn(db_path)
    try:
        msg = build_report(conn, now, specs=specs)
    finally:
        conn.close()
    ok = _enviar(msg, send_fn, log)
    log.info(f"[v10] quadro gerado (enviado={ok})")
    return msg, ok


def run_delta(now: datetime | None = None, send_fn=None, specs=None,
              db_path=None, log=None, coleta=None, venue=None, guarda=None,
              sem_envio=False):
    """Delta da janela e avanço da marca. -> `(mensagem, enviado)`.

    A marca só avança se o envio confirmar. Envio que falha NÃO perde evento: a
    janela seguinte começa onde esta começou e reporta os dois trechos juntos.

    `coleta` (``{setup_id: [símbolos que falharam]}``) vem da MESMA invocação
    que rodou os setups — é por isso que `main` chama as duas coisas juntas. Um
    delta rodado sozinho passa `None` e não afirma nada sobre a coleta. `venue`
    (mesma forma) traz os símbolos servidos fora da corretora primária, e
    `guarda` os barrados pela guarda.

    `sem_envio`: a mensagem vai para o LOG, nada é enviado e a marca NÃO
    avança — é a leitura prévia antes de ligar o Telegram.
    """
    log = log or logging.getLogger("v10.relatorio")
    now = now or datetime.now(timezone.utc)
    ate_ms = int(now.astimezone(timezone.utc).timestamp() * 1000)
    conn = _abrir_conn(db_path)
    try:
        desde_ms = ler_marca(conn)
        if desde_ms is None:
            desde_ms = ate_ms - JANELA_PADRAO_MS
            log.info("[v10] sem marca anterior: janela inicial de "
                     f"{JANELA_PADRAO_MS // 60_000} min")
        msg = build_delta(conn, specs, desde_ms, ate_ms, coleta=coleta,
                          venue=venue, guarda=guarda)
        if sem_envio:
            log.info("[v10] --sem-envio: delta NAO enviado, marca parada\n" + msg)
            return msg, False
        ok = _enviar(msg, send_fn, log)
        if ok:
            gravar_marca(conn, ate_ms)
        else:
            log.warning("[v10] marca NAO avancou: a proxima run reporta a "
                        "janela desde o mesmo ponto")
    finally:
        conn.close()
    log.info(f"[v10] delta gerado (enviado={ok})")
    return msg, ok


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(message)s")
    run()
