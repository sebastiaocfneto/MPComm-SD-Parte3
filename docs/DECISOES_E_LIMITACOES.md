# Decisões e limitações — Parte 3

- Reaproveitar a aplicação, os protocolos e os testes da Parte 3, sem banco compartilhado.
- Selecionar um primário fixo de forma determinística (`min(ID)`); não introduzir eleição ou failover, que teriam requisitos próprios de segurança e consenso.
- Fase de coleta direcionada ao primário e fase de multicast de comandos completos com ordem global; preservar FIFO original por origem.
- Manter os limites de rodada e barreiras RPC da Parte 3. O orquestrador não determina a sequência; o primário determina a ordem real de entrega. Não aplicar comandos antecipadamente. O comando local do primário é preparado antes da fase de envio; isso pode favorecer seu próprio cliente na disputa de uma rodada.
- Validar integridade e completude do fluxo antes do commit em transação SQLite local; não há commit atômico distribuído nem recuperação de rodada parcialmente aplicada.
- Modelo de falha: perdas transitórias, duplicatas, reordenação, peers corretos, grupo fixo. Não há tolerância a crash/partições permanentes; timeouts impedem declarar sucesso, e falha após commits parciais requer recuperação externa.
- Medir datagramas UDP reais e chamadas RPC por rodada, sob os mesmos regimes de perda e cargas. RPC não equivale a datagrama; tempos de execução são descritivos e não demonstram desempenho geográfico.
- O capítulo 7 exato da disciplina não foi fornecido. Usamos o enunciado geral e a técnica conhecida de coordenação por primário/sequenciador, com referências no README.
