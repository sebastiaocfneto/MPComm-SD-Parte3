# Validação da Parte 3

1. Execute `python -m unittest discover -s tests -v`. Esperado: 30 testes aprovados (19 herdados + 11 novos).
2. Execute `python run_ticketing.py --scenario conflict --mode fifo`. A e B devem ter titulares diferentes para A1; transporte completo e FIFO válidos.
3. Execute `python run_ticketing.py --scenario conflict --mode total`. Todos devem ter o mesmo titular e a mesma sequência, histórico e resultado; um comando aceito e um rejeitado por réplica.
4. Execute `python run_ticketing.py --scenario workflow --mode total` e `python run_ticketing.py --scenario fifo --mode total`. Confirme a convergência após reserva, cancelamento e nova reserva e o FIFO por origem.
5. Execute `python run_ticketing.py --scenario conflict --mode total --peers 5` e `python run_ticketing.py --scenario conflict --mode total --drop-data-every 0 --drop-ack-every 0`.
6. Reproduza o benchmark com `python benchmark_part3.py --output-dir logs/benchmark_p3 --repetitions 3 --scales 3 5`. Use pasta nova em cada execução.
7. Abra `report.json`: `round_results[0].protocols` contém comandos tentativos e propostas recebidas por cada réplica; `logs` contém a ordem final, prioridades e decisão de cada comando; `histories`, `states` e `phase_stats` evidenciam a comparação e o custo de cada fase.

Todos os peers são processos reais e usam sockets locais e SQLite separado. As métricas de latência incluem controle RPC e fases da rodada, mas excluem a inicialização do grupo; não constituem benchmark WAN. Os datagramas são contabilizados no envio efetivo do socket, incluindo ACK/FIN/retries, excluindo RPC e sem contar entrega local. Não interpretar a taxa de convergência de um conjunto finito de cenários como prova de funcionamento sob falhas permanentes.
