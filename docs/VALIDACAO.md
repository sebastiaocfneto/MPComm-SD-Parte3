# Guia de validação — Parte 3

1. Na raiz, execute `python -m unittest discover -s tests -v`. A suíte mantém os 30 testes da Parte 3 e inclui 13 testes do sequenciador.
2. Execute `python run_ticketing.py --scenario conflict --mode fifo`: reproduz inconsistência (esperada).
3. Execute `python run_ticketing.py --scenario conflict --mode total` e `python run_ticketing.py --scenario conflict --mode sequencer`: ambos devem apresentar estados, ordens, resultados e históricos iguais, e o sequenciador deve emitir menos datagramas.
4. Repita com `--drop-data-every 0 --drop-ack-every 0` e `--peers 5`. O cenário padrão de três réplicas e duas reservas, sem perda, prevê exatamente 56 datagramas no modo total e 18 no sequenciador.
5. Execute `python run_ticketing.py --scenario workflow --mode sequencer` e `python console_ticketing.py --mode sequencer --script examples/roteiro_console.txt` para observar cancelamentos e persistência entre rodadas.
6. Para reproduzir os benchmarks, use os comandos da seção 6 do README. Os relatórios e bancos das demonstrações ficam em `logs/`, não versionado. Resultados já coletados ficam em `evidencias/`.

Não interprete sucesso de um teste local como garantia de disponibilidade sob crash ou partições. O sequenciador fixo e o orquestrador são necessários para progresso.
