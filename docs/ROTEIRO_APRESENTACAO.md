# Roteiro de apresentação — Parte 3

Divisão sugerida (a equipe escolhe os papéis):

**Integrante 1 — problema e comparação:** explicar que o último assento pode receber duas reservas concorrentes. Abrir o README, seção 1, e executar `python run_ticketing.py --scenario conflict --mode fifo`. Mostrar FIFO e entrega completa, mas titulares distintos. Não chamar FIFO de falha do transporte.

**Integrante 2 — coordenação:** abrir `ticketing/total_order.py` (accept_command, outbound_proposals, agreed_order) e `total_order_peer.py` (prepare_proposals, commit_total). Explicar que cada réplica propõe timestamps e distribui todos os valores por UDP; todos calculam o máximo lexicográfico. Nenhum comando é executado no banco antes do acordo. A ordem não é escolhida pelo orquestrador.

**Integrante 3 — evidências e garantia:** executar `python run_ticketing.py --scenario conflict --mode total`; mostrar `order_equal`, `histories_equal` e `replicas_equal` verdadeiros. Abrir o report JSON e comparar as decisões para os dois clientes. Mostrar os resultados do benchmark em `evidencias/`, explicar o aumento de datagramas e a possibilidade de otimização na Parte 4. Rodar os testes, se necessário. Esclarecer: garantia ao final de rodadas concluídas, sem tolerância a crash ou atomicidade global.
