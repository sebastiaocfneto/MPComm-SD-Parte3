# Evidências reais — Parte 3

Obtidas em 14/12/2026, Linux, Python 3.13.5, processos independentes, UDP e XML-RPC em localhost. Nenhum relatório foi sintetizado manualmente.

- `testes.txt`: execução integral dos 43 testes, todos aprovados.
- `benchmark/`: 16 execuções (2 concorrentes; 3 e 5 réplicas; dois regimes de perda; duas repetições por modo e condição).
- `contendores/`: 4 execuções (5 concorrentes e 5 réplicas; dois regimes de perda; uma repetição por modo e condição).
- `resultados_completos.csv`: concatenação das 20 execuções, com caminho para cada relatório.
- `console_sequencer.txt` e `plano_personalizado_sequencer.json`: verificações da interface e do plano personalizado.
- Cada diretório de benchmark contém CSV/JSON, resumo por condição e relatórios individuais com logs, ordem, estados, decisões, estatísticas de transporte e RPC.

Os 20 experimentos passaram nas invariantes de consistência, FIFO e completude. O sequenciador usou menos datagramas UDP em todos os 10 pares. Os dados das duas partes são separados: os resultados históricos originais da Parte 3 ficam em `../evidencias_parte3/`.

Reproduzir:

```powershell
python benchmark_part4.py --output-dir logs/benchmark_p4 --repetitions 2 --scales 3 5
python benchmark_part4.py --output-dir logs/contendores_p4 --repetitions 1 --scales 5 --workload contenders
```

Métricas de comunicação: DATA, FIN, ACK e retransmissões efetivamente enviados pela rede UDP, mais contagem separada de invocações RPC durante a rodada. Não representam contagem de bytes ou pacotes TCP. Os tempos são descritivos, medidos no localhost durante outras verificações. Sem testes de queda permanente, eleição, recuperação ou WAN.
