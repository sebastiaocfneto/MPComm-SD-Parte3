# Decisões de projeto — Parte 3

- Manter o domínio e armazenamento da Parte 2, em dois modos comparáveis. Não compartilhar banco entre réplicas.
- Ordem total por timestamps propostos por todas as réplicas, acordo via máximo lexicográfico. Variante por rodadas; não implementação integral do algoritmo ISIS online.
- A ordem é calculada localmente com propostas transmitidas por UDP. O orquestrador limita as fronteiras das rodadas e não transmite prioridades finais.
- Preservar FIFO por origem e identificar os comandos pela origem/seq/rodada e pelo ID de aplicação. Bloquear toda escrita de aplicação até completar a fase de propostas.
- Transação SQLite local e idempotência, sem promessa de transação distribuída. Esperar conclusão de todas as réplicas antes de iniciar próxima rodada.
- Grupo fixo, peers corretos, estado inicial igual, entrega confiável eventual dentro do limite de retries. Falha permanente bloqueia a conclusão; não existe recuperação, substituição de membro ou consenso sob falhas.
- Comparar estado, decisões e histórico, não apenas quantidade de mensagens. Contabilizar custo UDP de cada fase para comparação na Parte 4.
- Preservar o modo FIFO com a barreira de escritas locais da Parte 2 para reproduzir o caso de conflito. As prioridades não são predeterminadas; o titular vencedor em total pode variar entre rodadas independentes.

O cálculo de acordo é distribuído; as barreiras de fase são centralmente orquestradas, como no MPComm. O método não oferece entrega online sem esperar o lote completo, nem garante leituras linearizáveis durante o commit. Consulte a discussão formal no README.
