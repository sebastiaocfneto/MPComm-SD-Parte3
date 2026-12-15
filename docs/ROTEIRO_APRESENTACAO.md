# Demonstração sugerida — Parte 3

**Integrantes:** Islabelle Vitoria Mendonca Bastos, Felipe Sucupira de Oliveira e Sebastião Correa Fraga Neto. A distribuição abaixo é sugestão; deve ser acordada pelo grupo.

## 1 — Contexto e problema

Abrir os READMEs das Partes 2 e 3. Explicar que FIFO preserva a ordem de um emissor, mas não resolve a disputa entre emissores. O acordo distribuído resolveu o problema com propostas de todas as réplicas, ao custo de muitas mensagens. O sequenciador mantém consistência das rodadas concluídas, reduzindo trocas com um primário.

## 2 — Mecanismo

Abrir `ticketing/sequencer.py`, `sequencer_peer.py` e a arquitetura do README. Mostrar que a coleta de comandos é dirigida ao primário, que em seguida difunde uma única sequência por UDP confiável. A reserva só é aplicada depois de validar o fluxo completo. Explicar FIFO, ACK, retransmissão e transação SQLite local. O primário concentra a coordenação e sua queda impede progresso (sem eleição/recuperação).

## 3 — Evidências

Executar:

```powershell
python run_ticketing.py --scenario conflict --mode total
python run_ticketing.py --scenario conflict --mode sequencer
python run_ticketing.py --scenario conflict --mode sequencer --peers 5
```

Comparar estados iguais, ordem e históricos iguais, quantidade de datagramas e retransmissões. Abrir a tabela do README e `evidencias/benchmark/resultados.csv`. Demonstrar que o teste com perdas transitórias também mantém um único vencedor. Não afirmar que um primário falho pode ser substituído ou que há linearizabilidade global.

Para apresentação completa do trabalho, conectar Parte 1 (RPC, UDP confiável e FIFO), Parte 2 (domínio de reservas), Parte 3 (acordo distribuído e sequenciador). Todos os integrantes devem participar, conforme a exigência geral do trabalho.
