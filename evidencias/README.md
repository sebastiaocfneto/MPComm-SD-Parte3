# Evidências reais — Parte 3

Resultados obtidos em 14/12/2026 com Python 3.13.5 em Linux, executando processos separados e sockets UDP/XML-RPC no localhost. Nenhum relatório foi sintetizado manualmente.

- `testes.txt`: saída integral da execução de 30 testes (todos passaram).
- `benchmark/resultados.csv` e `benchmark/resultados.json`: registros das 16 execuções comparativas.
- `benchmark/resumo.json`: agregação por número de réplicas, modo e perda.
- `benchmark/relatorios/`: relatórios individuais gerados pelo próprio programa, com os logs de recepção, propostas, ordens acordadas, resultados de cada comando, estados, históricos e estatísticas de transporte.

Para reproduzir a mesma quantidade de rodadas:

```powershell
python benchmark_part3.py --output-dir logs/benchmark_reproducao --repetitions 2 --scales 3 5
```

O benchmark compara o cenário `conflict` nos modos FIFO e total (3 e 5 réplicas, com e sem perdas artificiais). Todas as 16 execuções tiveram entrega completa e FIFO válido. As 8 execuções FIFO tiveram divergência de estado; as 8 execuções total tiveram convergência, ordem, histórico e resultados iguais. As medições de datagramas contam envios efetivos de DATA, FIN e ACK, incluindo retransmissões, não incluem RPC nem entrega local. As latências são exploratórias e foram medidas enquanto outras verificações ocorriam neste ambiente. As evidências não incluem falhas permanentes nem rede geograficamente distribuída.

Validações complementares: `plano_personalizado_total.json` registra a execução de um plano definido pelo usuário em duas rodadas; `console_total.txt` registra a execução do roteiro interativo de reservas e consultas no modo total.
