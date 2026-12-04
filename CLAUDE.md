# CLAUDE.md — Setup Atirador

Guia curto para quem trabalha neste repositório (Claude Code e Claude). Diz o
que o projeto é hoje, onde cada coisa mora e as regras de git e de entrega.
Não guarda estado nem regra de pesquisa: aponta para quem guarda. Em conflito
com os arquivos abaixo, vale o arquivo.

## O que é hoje
Pesquisa sistemática de setups em perpétuos da OKX (65 moedas, velas de 4h),
com protocolo de falseamento. Duas partes:
- **v10** (`v10/`, branch `main`): roda por cron na VM a cada 4h, no minuto 16,
  em modo paper. Ficha ligada e parâmetros: `v10/registro.py` (`ATIVOS`).
  Mensagens do Telegram: `v10/relatorio.py` (delta de 4h e quadro diário).
  Bot de comandos: `telegram_bot.py` (só leitura do banco).
- **Sandbox** (branch `sandbox`): instrumentos de backtest em `backtest/`,
  rodados à mão na VM.

O scanner v8/v9 (`main.py`, `setups/`, `regime.py`, `signals.py`, `risk.py`,
`journal.py` e afins) está desligado desde 07/2026. Código preservado; não
mexer nem tomar como referência de arquitetura.

## Onde mora cada coisa (um fato, um dono)
- Regras de governança e camadas 0–5: `research/REGIME.md` (main).
- O que aconteceu no projeto, com o roadmap no bloco PENDENTES do fim:
  `research/ledger.md` (main). Só o Claude escreve, por PR.
- Rodadas de exploração, uma linha por rodada: `research/scratch.md`
  (sandbox).
- Estado, decisões e números: nunca neste arquivo. Ler o ledger.

## Papéis
- **Marcelo** decide, roda os comandos na VM e faz o merge dos PRs de código
  pela UI do GitHub.
- **Claude (claude.ai)** analisa, escreve briefings, revisa diff e roda os
  testes antes de todo merge, abre os PRs e grava scratch e ledger.
- **Claude Code** escreve o código do repo:
  - Fora da `sandbox`: branch nova a partir de `origin/main`, push, e para aí.
    Não abre PR (quem abre é o Claude, depois de conferir o diff).
  - Na `sandbox`: push direto, sem PR.
  - Nunca faz merge, force-push nem reescreve histórico publicado.
  - Não escreve no `research/ledger.md`.
  - Não tem acesso à VM.

## Regras de git
- Branch de trabalho sempre a partir de `origin/main` atualizado. Antes do
  push, `git fetch` e conferir que a base continua a mesma.
- Na `sandbox`, `git pull --ff-only` antes de começar. Se divergir, parar e
  avisar; não fazer merge nem rebase por conta própria.
- Um PR = um assunto. Se um PR depender de outro, dizer isso no relatório.
- Arquivo de rascunho não entra em commit.

## VM (para os comandos que o Code sugerir)
- Produção: `~/Setup_Atirador` (branch `main`). NUNCA sugerir `checkout`,
  `reset` ou troca de branch nessa pasta. Atualizar = `git pull --ff-only
  origin main`.
- Sandbox: `~/Setup_Atirador_sandbox` (worktree da branch `sandbox`). As
  rodadas usam a `.venv` e o banco da produção pelo caminho completo:
  `~/Setup_Atirador/.venv/bin/python` e
  `--store ~/Setup_Atirador/backtest/candles_v9.db`.
- Rodada sempre em background com log:
  `LOG=logs/<nome>_run_$(date +%Y%m%d_%H%M).log && { setsid nohup ~/Setup_Atirador/.venv/bin/python -m <módulo> ... > "$LOG" 2>&1 < /dev/null & } && sleep 20 && ps -eo pid,etime,rss,cmd | grep -v grep | grep <módulo> ; echo "log: $LOG"`
- 956 MiB de RAM: uma rodada por vez, símbolos em sequência.
- O Claude revisa todo comando de VM antes de ele ir para o Marcelo.

## Instrumento de sandbox
- Nome de arquivo com segundos (`AAAAMMDD_HHMMSS`), para duas rodadas não se
  sobrescreverem.
- `--store` como argumento.
- A última linha do log começa com `caveat:` (é como se confere o término).
- CSV por trade quando a rodada mede trades, para a leitura poder decompor
  por direção, símbolo e mês.

## Testes
- `pytest -q tests/test_v10_*.py tests/test_bot_menu_v10.py` para v10 e bot;
  o arquivo de teste do instrumento, para o sandbox.
- Teste de comportamento novo vem com mutação: dizer qual troca no código
  derruba qual teste.
- Fora da VM, `pandas_ta` não instala: os testes de `test_indicators`,
  `test_regime` e `test_setup_rev_exaust` falham por isso (24 falhas
  conhecidas). Conferir que a lista de falhas é a mesma da `main`.

## Ao terminar, informar
Branch e hash do commit, link de comparação
(`github.com/marcelolara-glitch/Setup_Atirador/compare/main...<branch>`),
link raw do diff (o mesmo com `.diff`), saída do pytest, o que ficou fora do
briefing e por quê, e, para o sandbox, o comando de disparo no padrão acima.

## Detalhes técnicos que já custaram caro
- A OKX carimba a vela pela hora de abertura. Evento de uma barra só é
  conhecido no fechamento dela: janela de relatório conta pelo fechamento.
- Python do sistema na VM não tem `pandas`; tudo roda pela `.venv`.
- Preço exibido no formato do dado de entrada (ponto decimal).
