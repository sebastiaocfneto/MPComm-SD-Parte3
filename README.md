# MPComm — Trabalho Final de Sistemas Distribuídos — Parte 3

**Ordenação total e consistência de reservas replicadas com acordo distribuído e sequenciador fixo.**

Universidade Federal de Goiás (UFG) — Ciência da Computação — Sistemas Distribuídos (2026/2).

| Integrante | Matrícula |
| --- | --- |
| Islabelle Vitoria Mendonca Bastos | 202306973 |
| Felipe Sucupira de Oliveira | 202301439 |
| Sebastião Correa Fraga Neto | 202301487 |

Este repositório evolui a [Parte 2](https://github.com/sebastiaocfneto/MPComm-SD-Parte2), commit [`3e0c8b7`](https://github.com/sebastiaocfneto/MPComm-SD-Parte2/commit/3e0c8b75b2fae6a6d8bb6993ea344be8c25606e7), baseada no [MPComm original](https://github.com/professorfabio/MPComm) e na [Parte 1](https://github.com/sebastiaocfneto/MPComm-SD-Parte1). O código e os testes dos protocolos anteriores continuam disponíveis para comparação e regressão.

## 1. Objetivo

A Parte 2 implementou operações de reserva e cancelamento em bancos SQLite independentes, replicadas por multicast confiável UDP com FIFO por emissor. Se A reserva o último ingresso para Ana e B reserva o mesmo ingresso para Bruno, a recepção de todas as mensagens não impede que A e B escolham titulares diferentes. O problema é a ordem de execução dos comandos não comutativos, não a perda de mensagens.

Comparamos duas soluções de ordenação total. No acordo distribuído, as réplicas calculam a prioridade final de cada comando a partir das propostas do grupo. No modo com sequenciador, um primário define a sequência e a distribui. Avaliamos se as réplicas terminam cada rodada com o mesmo estado, histórico e decisões.

A aplicação, as regras de reserva/cancelamento, os bancos independentes e o transporte confiável são mantidos. Os três modos estão disponíveis no mesmo código:

| Modo | Mecanismo | Consistência após rodada concluída |
| --- | --- | --- |
| `fifo` | Parte 2 — FIFO por origem, aplicação local antecipada | Pode divergir em conflitos |
| `total` | multicast e propostas de todos os membros | Sim, sob hipóteses |
| `sequencer` | envio ao primário e multicast ordenado | Sim, sob hipóteses |

Os nomes de arquivos e campos históricos dos experimentos foram preservados para reprodução. O programa benchmark_part3.py compara FIFO e acordo distribuído. O programa benchmark_part4.py compara acordo distribuído e sequenciador.

## 2. Executar

Python 3.11+; somente biblioteca padrão. Não precisa de pip, Docker, banco externo ou credenciais. Execute na raiz:

```powershell
python -m unittest discover -s tests -v
python run_ticketing.py --scenario conflict --mode fifo
python run_ticketing.py --scenario conflict --mode total
python run_ticketing.py --scenario conflict --mode sequencer
python run_ticketing.py --scenario workflow --mode sequencer
python run_ticketing.py --scenario conflict --mode sequencer --peers 5
```

O modo padrão da CLI é `sequencer`. Em ambos os modos coordenados, espera-se `FIFO=True`, `complete=True`, `replicas_equal=True`, `order_equal=True`, `histories_equal=True`. O cenário de duas reservas concorrentes deve aceitar exatamente uma. A saída contém datagramas UDP e retransmissões. Todos os relatórios são gravados em `logs/` junto com os bancos SQLite individuais. Os experimentos usam processos independentes e sockets reais em localhost.

Para comparar sem perdas artificiais:

```powershell
python run_ticketing.py --scenario conflict --mode total --drop-data-every 0 --drop-ack-every 0
python run_ticketing.py --scenario conflict --mode sequencer --drop-data-every 0 --drop-ack-every 0
```

Console e plano personalizado:

```powershell
python console_ticketing.py --mode sequencer
python console_ticketing.py --mode sequencer --script examples/roteiro_console.txt
python run_ticketing.py --mode sequencer --plan examples/plano_personalizado.json
```

No console, `status`, `race A1 Ana Bruno`, `history A`, `history B`, `cancel A A1 Ana`, `status`, `quit`. Faça a disputa em um assento inicialmente livre. A escolha do vencedor depende da ordem do primário; no cenário padrão ele recebe seu próprio comando primeiro.

## 3. Estratégias de ordenação total

### Acordo distribuído


O mecanismo usa a ideia clássica de propor prioridades e escolher uma prioridade acordada, como em protocolos da família ISIS. Esta é uma **variante didática por rodadas finitas**, com divulgação de propostas para todos; não é a implementação completa do ISIS online. A referência conceitual consultada é [Group Communication, Membership, and Failure Detection — Rutgers](https://people.cs.rutgers.edu/~pxk/classes/417/notes/groups.html), seção sobre total order multicast.

#### Fase 1 — disseminar comandos tentativos

1. O orquestrador fixa os participantes e contagens de mensagens de cada origem; cada peer recebe apenas seus próprios comandos por RPC.
2. Cada peer propaga seus comandos por UDP confiável FIFO (inclui a entrega local). Nesta fase, `accept_command` registra a mensagem e aumenta o contador lógico local; **não grava a reserva no SQLite**.
3. A identidade de uma mensagem é `(rodada, emissor, sequência)`, com `command_id` único na aplicação. Cada réplica registra uma proposta `(contador, ID da réplica)` para cada mensagem recebida.
4. A fase só avança depois que todos os comandos e FINs chegaram e todas as transmissões foram confirmadas.

#### Fase 2 — acordo distribuído

Cada réplica envia suas propostas a todos os outros membros via outro multicast FIFO confiável, identificado por `rodada:proposals`. Uma proposta é um payload com `origin`, `seq`, `command_id` e `clock`; o emissor do envelope identifica o proponente. Para **cada** comando, cada réplica reúne a proposta de todos os membros e calcula independentemente:

```
chave_final(m) = max_lexicográfico { (contador_p(m), p) : p pertence ao grupo }
ordem_final = comandos ordenados por chave_final crescente
```

O ID do proponente desempata contadores iguais. Cada proponente usa um contador distinto para cada comando, então nenhuma chave final pode pertencer a dois comandos diferentes. Todos os membros esperam a matriz completa de propostas e validam identidade, unicidade e monotonicidade por emissor. A fase de aplicação é liberada após o transporte das propostas terminar em todo o grupo. A chamada RPC `commit_total(round_id)` **não recebe ordem, prioridades ou vencedor**; cada peer invoca `agreed_order()` e executa a sequência em uma transação SQLite local.

```mermaid
sequenceDiagram
    participant O as Orquestrador
    participant A as Peer A
    participant B as Peer B
    participant C as Peer C
    O->>A: preparar comando A
    O->>B: preparar comando B
    O->>C: preparar sem comando local
    Note over A,C: Fase 1: multicast confiável, apenas buffer + contador
    A->>B: DATA mA
    A->>C: DATA mA
    B->>A: DATA mB
    B->>C: DATA mB
    Note over A,C: Barreira: todos receberam comandos e ACKs
    Note over A,C: Fase 2: cada réplica envia suas propostas a todas as outras
    A->>B: propostas de A
    A->>C: propostas de A
    B->>A: propostas de B
    B->>C: propostas de B
    C->>A: propostas de C
    C->>B: propostas de C
    Note over A,C: Todos possuem a mesma matriz de propostas
    O->>A: commit_total(rodada)
    O->>B: commit_total(rodada)
    O->>C: commit_total(rodada)
    Note over A,C: Cada um calcula max e executa a mesma ordem no próprio SQLite
```

ACKs, FINs e retries foram omitidos no diagrama para legibilidade. O orquestrador conduz as barreiras, mas não escolhe prioridades, não ordena o conjunto centralmente e não decide o titular do ingresso. A ordem é derivada de recepções reais e propostas independentes.

#### Exemplo ilustrativo

| Mensagem | Proposta A | Proposta B | Proposta C | Máximo acordado |
| --- | --- | --- | --- | --- |
| Reserva Ana (`mA`) | (1,A) | (2,B) | (1,C) | (2,B) |
| Reserva Bruno (`mB`) | (2,A) | (1,B) | (2,C) | (2,C) |

Neste exemplo, `(2,B) < (2,C)`: Ana é aceita e Bruno é rejeitado em todas as réplicas. Se a chegada em C mudar, outra ordem poderá ser acordada. O requisito é acordo dentro de uma execução, não escolher sempre a mesma pessoa em todas as execuções.

#### Garantias do acordo distribuído

- **Acordo sobre a ordem:** a entrega confiável da matriz de propostas dá a todos os peers corretos o mesmo conjunto de valores. `max` e a comparação lexicográfica são determinísticos; por consequência, a sequência final é idêntica.
- **Integridade e completude:** o transporte usa sequência, ACK e retransmissão e rejeita mensagens inconsistentes; o acordo exige uma proposta de cada membro para cada comando esperado. O identificador de comando e a transação SQLite evitam reaplicação. A rodada incompleta não é reportada como bem-sucedida.
- **FIFO preservado:** se `m1` precede `m2` no mesmo emissor, a camada FIFO garante que cada proponente atribua a `m1` contador estritamente menor do que a `m2`. Assim o máximo de `m1` também é estritamente menor que o máximo de `m2` (considere o proponente que maximiza `m1`).
- **Mesma máquina de estados:** partindo do mesmo estado inicial, a mesma sequência de comandos e regras determinísticas produz, por indução, o mesmo estado e os mesmos resultados de cada comando (incluindo rejeições).
- **Múltiplas rodadas:** a próxima inicia apenas após a anterior ser concluída em todo o grupo. A ordem global é a concatenação das sequências acordadas por rodada; os contadores lógicos reiniciam em cada rodada, sem ambiguidade entre rodadas.

**O que é efetivamente garantido:** consistência de estado, histórico ordenado e decisões entre réplicas corretas **ao final de rodadas concluídas**, com membros fixos, mesmos estados iniciais, operações determinísticas e entrega bem-sucedida de todas as mensagens das duas fases.

**O que não é garantido:** tolerância a crash/partição permanente, consenso sob falhas, disponibilidade diante de indisponibilidade de um membro, atomicidade distribuída do commit ou linearizabilidade para leituras concorrentes fora da CLI. O commit é transacional apenas dentro de cada SQLite; uma falha durante a aplicação em parte dos peers pode impedir a convergência até que se faça recuperação (não implementada). A aplicação não deve ser usada para venda real. Os processos não são autenticados; o laboratório usa rede local controlada. Timeout e perda permanente abortam a execução em vez de declarar sucesso.


### Sequenciador fixo

```mermaid
flowchart TB
    O[Cliente / orquestrador: RPC e barreiras] -.-> A
    O -.-> B
    O -.-> C
    G[GroupMngr: descoberta RPC] -.-> A
    G -.-> B
    G -.-> C
    A[Replica A: primario sequenciador] --> DA[(SQLite A)]
    B[Replica B] --> DB[(SQLite B)]
    C[Replica C] --> DC[(SQLite C)]
    B -->|UDP: comando tentativo| A
    C -->|UDP: comando tentativo| A
    A -->|UDP: fluxo ordenado| B
    A -->|UDP: fluxo ordenado| C
```

- **Plano de controle**: o orquestrador prepara os membros e contagens, ativa as fases, espera a conclusão e coleta evidências por XML-RPC. Não calcula a ordem, não recebe todos os comandos para ordená-los e não envia a ordem final às réplicas. Como nas partes anteriores, a CLI prepara o plano de trabalho; a decisão de ordem é do primário.
- **Plano de dados**: UDP confiável com ACK, retransmissão, filas de retenção FIFO e supressão de duplicatas. Rotas direcionadas substituem a topologia completa somente no modo `sequencer`. Multicast é fan-out UDP, tal como no MPComm original, e não multicast IP nativo.
- **Aplicação**: máquina de estados determinística de reserva/cancelamento, consulta e histórico. Cada processo mantém um SQLite independente.

### Fase 1 — submissão de comandos

O primário é o membro de menor ID lexicográfico no grupo fixado (normalmente A). Não há eleição dinâmica. Cada secundário envia seus próprios comandos, numerados por origem, **apenas ao primário** por UDP; também guarda uma cópia tentativa local para validação. O primário guarda os próprios comandos localmente. Todo comando que chega ao primário é retido até que os anteriores da mesma origem estejam presentes. O primário registra a ordem efetiva de entrega FIFO. Nenhuma reserva é gravada nesta fase. A fase termina depois de todos os DATA e FIN esperados serem confirmados.

### Fase 2 — disseminação da sequência

O primário associa a cada comando uma posição consecutiva global da rodada, a partir da sua ordem de entrega. É o único emissor de DATA/FIN de rede nesta fase. Cada DATA contém posição (sequência do transporte), origem, sequência original e comando completo. Todos os secundários recebem essa mesma sequência via FIFO confiável, sem enviar propostas; confirmam DATA e FIN por ACK. O primário entrega a si próprio o mesmo fluxo. Cada réplica valida a origem do fluxo, a sequência sem lacunas, a identidade e unicidade dos comandos, as contagens esperadas e a preservação de FIFO por origem; confronta os payloads dos próprios comandos com os originais.

Apenas após a conclusão da fase em todos os membros, o orquestrador chama `commit_sequence(round_id)`. A chamada não fornece comandos ou ordem. A réplica valida o fluxo completo e aplica o lote em uma transação SQLite local. A próxima rodada não inicia antes de todas as réplicas concluírem a anterior. A ordem entre rodadas é sua concatenação.

```mermaid
sequenceDiagram
    participant O as Orquestrador RPC
    participant A as A (primario)
    participant B as B
    participant C as C
    O->>A: preparar comandos locais e membros
    O->>B: preparar comandos locais e membros
    O->>C: preparar comandos locais e membros
    Note over A,C: Fase 1: coleta tentativa (nenhuma escrita)
    B->>A: DATA mB
    C->>A: FIN (sem comando)
    Note over A: mA local + mB via UDP, ordem FIFO de entrega
    Note over A,C: Barreira de conclusao das transmissoes
    Note over A,C: Fase 2: somente A envia o fluxo ordenado
    A->>B: DATA pos1, mA, DATA pos2, mB
    A->>C: DATA pos1, mA, DATA pos2, mB
    B-->>A: ACKs
    C-->>A: ACKs
    Note over A,C: Fluxo completo, FIN e ACKs confirmados
    O->>A: commit_sequence(rodada)
    O->>B: commit_sequence(rodada)
    O->>C: commit_sequence(rodada)
    Note over A,C: Aplicacao da mesma sequencia no SQLite local
```

O diagrama omite ACKs, FINs e retries adicionais para legibilidade. `mA` e `mB` representam comandos conflitantes. No cenário padrão, A registra seu comando local durante a preparação (antes da transmissão), portanto ele tem prioridade sobre comandos remotos na mesma rodada. Isso é uma política de ordenação didática, não uma alegação de justiça ou prioridade cronológica real.

| Arquivo | Responsabilidade |
| --- | --- |
| `ticketing/sequencer.py` | Lógica do primário, validação de sequência e identidades |
| `sequencer_peer.py` | Integração de fases, rotas UDP, aplicação local e evidências |
| `reliable_multicast.py` | Transporte com rotas opcionais, padrão original preservado |
| `ticketing/total_order.py`, `total_order_peer.py` | Acordo distribuído para comparação |
| `ticketing/store.py` | SQLite e máquina de estados, transação local por lote |
| `run_ticketing.py`, `console_ticketing.py` | Orquestração, interface, comparação de estados e contagem RPC |
| `benchmark_part4.py` | Benchmark pareado, relatórios completos, comparação com modelo analítico |
| `tests/test_sequencer.py` | Testes unitários e integração da nova estratégia |

## 4. Garantias de consistência

**Hipóteses:** grupo fixo e correto durante uma rodada, um único primário não bizantino, comandos válidos com IDs únicos, estados iniciais iguais, máquina de estados determinística, entrega eventual dentro do limite de retries e sucesso dos commits locais. Não se afirma tolerância a processos maliciosos, falhas permanentes ou partições.

**Ordem total e integridade:** somente um emissor determina e distribui o fluxo. FIFO do primário entrega posições consecutivas e o protocolo exige todos os comandos esperados exatamente uma vez. Os membros corretos recebem a mesma sequência imutável, mesmo que os pacotes físicos cheguem fora de ordem ou sejam retransmitidos. Os IDs de comandos e a persistência evitam reaplicações; sequências com origem inválida, lacunas, duplicatas ou payload local divergente são rejeitadas.

**Preservação de FIFO:** se um emissor origina `m1` antes de `m2` na mesma rodada, o primário aceita `m1` antes de `m2`. A sequência global conserva essa relação. A disseminação FIFO do primário preserva a sequência em todos os destinatários.

**Estado e resultados:** dados iniciais iguais, mesma sequência global e mesma função de transição determinística implicam estados e resultados iguais após cada passo da sequência, por indução. Em uma reserva concorrente de um assento livre, exatamente a primeira operação de reserva é aceita e as posteriores são rejeitadas, nas mesmas posições em todos os membros. Cancelamentos e consultas usam as mesmas regras da Parte 2. A transação local por lote reduz exposição de estados intermediários dentro de um único SQLite.

**Limites:** não há eleição de novo líder, recuperação de rodada, consenso sob falhas, atomicidade distribuída ou garantia de linearizabilidade de leituras concorrentes externas à CLI. Uma falha permanente do primário impede progresso; falha durante commits individuais pode deixar estados distintos e exige recuperação não implementada. O orquestrador também é necessário para progresso. A CLI só retorna depois de concluir a rodada em todos. A garantia se aplica às **rodadas concluídas com sucesso**, não à disponibilidade em qualquer falha. Os servidores não têm autenticação/TLS; use localhost ou rede de laboratório isolada. Não é um sistema de venda real.

## 5. Custo teórico e modelo de comparação

Seja `n` o número de réplicas, `m` o número total de comandos por rodada, `mP` o número de comandos locais do primário. Cada DATA ou FIN enviado pela rede é confirmado por um ACK. Não se conta autoentrega local. Sem perdas/retries:

| Mecanismo | DATA + FIN de rede (sem ACK) | Total UDP com ACK |
| --- | --- | --- |
| Acordo distribuído | `m(n−1) + n(n−1) + mn(n−1) + n(n−1)` | `2(m+mn+2n)(n−1)` |
| Sequenciador | `(m−mP) + (n−1) + m(n−1) + (n−1)` | `2[(m−mP)+(m+2)(n−1)]` |

O acordo distribuído dissemina uma proposta por comando **por réplica** (termo `mn(n−1)`); o sequenciador elimina essa fase todos-para-todos e reduz o envio de comandos na fase inicial. O termo dominante em função de `m` e `n` passa de `O(m n²)` para `O(m n)`; FINs também passam de `O(n²)` para `O(n)`. O primário concentra processamento/tráfego. O número fixo de chamadas RPC de controle por rodada coordenada é igual nos dois modos; chamadas de polling variam com o tempo de execução. O benchmark conta separadamente datagramas UDP reais (DATA/FIN/ACK/retries) e chamadas RPC do orquestrador durante a rodada (incluindo polling/coleta), sem confundir uma chamada RPC com um pacote TCP. Não se afirma redução de bytes de rede ou latência em WAN a partir dessas métricas.

## 6. Experimentos reproduzíveis

### FIFO e acordo distribuído


```powershell
python benchmark_part3.py --output-dir logs/benchmark_p3 --repetitions 2 --scales 3 5
```

O benchmark executa o mesmo cenário de duas reservas conflitantes em clusters novos para cada execução, nos modos `fifo` e `total`, com 3 e 5 réplicas, com e sem perda simulada. `com_perdas` descarta o primeiro DATA selecionado (`data_every=1`) e o primeiro ACK selecionado (`ack_every=3`, incluindo FIN quando se enquadra); retransmissões recuperam as perdas. Não é uma simulação de queda permanente de nós.

O relatório de cada rodada verifica:

| Campo | Evidência |
| --- | --- |
| `fifo_valid`, `complete`, `payloads_equal` | Todos os comandos esperados foram recebidos, sem omissão ou duplicação, e com FIFO e payload íntegro |
| `order_equal` | Sequência de identidades de aplicação igual em todos os logs |
| `keys_equal` | Registros de entrega, chaves acordadas e decisões exatamente iguais (modo total) |
| `states_equal` | Snapshots reais dos bancos iguais |
| `histories_equal` | Histórico de comandos e resultados acumulado na mesma ordem |
| `results_equal` | Resultado individual por ID de comando igual |
| `udp_datagrams`, `retransmissions` | Datagramas realmente enviados de DATA, FIN, ACK, incluindo retries; não contam RPC/TCP |

Os relatórios completos, tabelas e os resultados reais desta entrega estão em [`evidencias_parte3/`](evidencias_parte3/). A suíte mantém os 19 testes da Parte 2 e inclui novos testes de acordo, ordenação FIFO, rejeição de propostas inválidas/incompletas, transação local, ausência de escritas antes da entrega total, idempotência do commit, cinco concorrentes e operações em múltiplas rodadas.


#### Resultados obtidos (14/12/2026)

Ambiente Linux local, Python 3.13.5, com processos independentes. Foram executadas **16 rodadas experimentais em clusters novos**: duas repetições por combinação de tamanho, regime de perda e modo de coordenação. Todas as 16 apresentaram transporte completo e FIFO válido. Os resultados abaixo são médias de duas execuções por configuração; convergência representa a proporção de execuções em que todos os estados coincidiram ao final.

| Réplicas | Perdas simuladas | Modo | Convergência | Ordem, histórico e decisões iguais | Datagramas UDP (média) | Retransmissões (média) |
| --- | --- | --- | ---: | ---: | ---: | ---: |
| 3 | Não | FIFO | 0/2 | 0/2 | 20 | 0 |
| 3 | Não | TOTAL | 2/2 | 2/2 | 56 | 0 |
| 3 | Sim | FIFO | 0/2 | 0/2 | 36 | 10 |
| 3 | Sim | TOTAL | 2/2 | 2/2 | 96 | 28 |
| 5 | Não | FIFO | 0/2 | 0/2 | 56 | 0 |
| 5 | Não | TOTAL | 2/2 | 2/2 | 176 | 0 |
| 5 | Sim | FIFO | 0/2 | 0/2 | 104 | 28 |
| 5 | Sim | TOTAL | 2/2 | 2/2 | 304 | 88 |

**Resultado:** a consistência passou de 0/8 no modo FIFO para 8/8 no modo total nos cenários conflitantes avaliados. Os oito experimentos de ordenação total também apresentaram históricos, ordens e resultados iguais. Em particular, a recuperação de perdas transitórias não foi suficiente para corrigir FIFO, enquanto o acordo sobre a sequência foi suficiente para os casos testados sob as hipóteses da Seção 5.

A suíte integral passou com **30/30 testes** (19 regressões e 11 novos) em Python 3.13.5. Confira a [saída completa dos testes](evidencias_parte3/testes.txt), os [resultados CSV](evidencias_parte3/benchmark/resultados.csv), o [resumo JSON](evidencias_parte3/benchmark/resumo.json) e os [16 relatórios individuais](evidencias_parte3/benchmark/relatorios). Os resultados são evidências experimentais, não prova estatística para todas as cargas. As latências estão registradas nos relatórios para reprodução, mas não são usadas para inferir desempenho por terem sido medidas em localhost durante outras verificações.


### Acordo distribuído e sequenciador

```powershell
python benchmark_part4.py --output-dir logs/benchmark_p4 --repetitions 2 --scales 3 5
python benchmark_part4.py --output-dir logs/contendores_p4 --repetitions 1 --scales 5 --workload contenders
```

Cada execução usa um cluster novo, mesma aplicação e operações, mesmas condições de perda e mesmas validações. A ordem de execução dos modos é alternada entre as repetições. A condição `com_perdas` descarta a primeira recepção de DATA (`data_every=1`) e ACKs selecionados (`ack_every=3`, inclusive FIN quando aplicável). Trata-se da mesma injeção da Parte 3, não de falhas permanentes. O benchmark verifica FIFO, completude, payload, chaves, estados, históricos e resultados, além de um único vencedor por réplica. Valida a fórmula sem perdas e exige menos datagramas do sequenciador em cada par de execuções. O vencedor não precisa ser idêntico entre protocolos ou execuções independentes; o requisito é concordância dentro de cada execução.

### Resultados obtidos em 14/12/2026

Ambiente Linux local, Python 3.13.5. **20 execuções comparativas em clusters novos:** 16 no cenário de duas reservas (duas repetições por configuração) e 4 no cenário de cinco concorrentes (uma repetição por configuração). Todas as 20 concluíram com transporte íntegro, FIFO válido, payloads iguais, estados, ordens, chaves, históricos e decisões idênticos entre as réplicas da respectiva execução. Os dez pares apresentaram redução de datagramas com o sequenciador.

| Carga | Réplicas | Perdas | UDP distribuído | UDP sequenciador | Redução UDP | Retrans. dist./seq. | RPC dist./seq. |
| --- | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| Duas reservas | 3 | Não | 56 | 18 | 67.86% | 0 / 0 | 48 / 46.5 |
| Duas reservas | 3 | Sim | 96 | 31 | 67.71% | 28 / 9 | 58.5 / 57 |
| Duas reservas | 5 | Não | 176 | 34 | 80.68% | 0 / 0 | 80 / 75 |
| Duas reservas | 5 | Sim | 304 | 59 | 80.59% | 88 / 17 | 95 / 95 |
| Cinco concorrentes | 5 | Não | 320 | 64 | 80.00% | 0 / 0 | 80 / 80 |
| Cinco concorrentes | 5 | Sim | 560 | 112 | 80.00% | 180 / 36 | 110 / 105 |

A contagem RPC corresponde a invocações do orquestrador durante a rodada, inclusive polling e coleta de evidências; não corresponde à contagem de pacotes TCP. Os RPCs de inicialização, registro e encerramento ficam fora da métrica. Os modos mantêm as mesmas barreiras e quantidade fixa de invocações não relacionadas ao polling; a coluna mostra que o ganho UDP não decorreu de deslocar o envio de comandos para chamadas RPC adicionais. A latência é registrada nos relatórios, mas não usada para afirmar ganhos de desempenho (ambiente local e execuções concorrentes com outros testes).

A redução variou de **67,71% a 80,68%**. As contagens sem perdas correspondem exatamente às fórmulas da seção 5. O custo de comunicação cai sem sacrificar a consistência sob as hipóteses da seção 4. A redução não mede bytes; os comandos de disseminação do sequenciador levam o payload completo.

**Testes automatizados:** 43/43 aprovados em Python 3.13.5 (30 testes preservados da Parte 3 e 13 novos). Confira a [saída integral](evidencias/testes.txt), [benchmark principal CSV](evidencias/benchmark/resultados.csv), [resumo](evidencias/benchmark/resumo.json), [relatórios principais](evidencias/benchmark/relatorios), [cenário com cinco concorrentes CSV](evidencias/contendores/resultados.csv) e [relatórios adicionais](evidencias/contendores/relatorios).


## 7. Material complementar

- [Guia de validação](docs/VALIDACAO.md)
- [Decisões e limitações](docs/DECISOES_E_LIMITACOES.md)
- [Roteiro de apresentação](docs/ROTEIRO_APRESENTACAO.md)
- [Comparação com sequenciador](evidencias/README.md)
- [Evidências históricas da Parte 3](evidencias_parte3/README.md)

## 8. Conclusão

Nos cenários de conflito, FIFO por emissor permitiu decisões divergentes. As duas estratégias de ordenação total mantiveram as réplicas de cada rodada concluída em acordo. O sequenciador reduziu o número de datagramas nos dez pares medidos, ao custo de concentrar a coordenação em um primário sem substituição automática.
