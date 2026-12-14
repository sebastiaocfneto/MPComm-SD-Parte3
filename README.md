# MPComm — Trabalho Final de Sistemas Distribuídos — Parte 3

**Ordenação total distribuída para um sistema de reservas de ingressos com réplicas SQLite.**

Universidade Federal de Goiás (UFG) — Ciência da Computação — Sistemas Distribuídos (2026/2).

| Integrante | Matrícula |
| --- | --- |
| Islabelle Vitoria Mendonca Bastos | 202306973 |
| Felipe Sucupira de Oliveira | 202301439 |
| Sebastião Correa Fraga Neto | 202301487 |

Este repositório evolui a [Parte 2](https://github.com/sebastiaocfneto/MPComm-SD-Parte2), commit [`3e0c8b7`](https://github.com/sebastiaocfneto/MPComm-SD-Parte2/commit/3e0c8b75b2fae6a6d8bb6993ea344be8c25606e7), baseada no [MPComm original](https://github.com/professorfabio/MPComm) e na [Parte 1](https://github.com/sebastiaocfneto/MPComm-SD-Parte1). O código e os testes dos protocolos anteriores continuam disponíveis para comparação e regressão.

## 1. Objetivo e problema

A Parte 2 implementou operações de reserva e cancelamento em bancos SQLite independentes, replicadas por multicast confiável UDP com FIFO por emissor. Se A reserva o último ingresso para Ana e B reserva o mesmo ingresso para Bruno, a recepção de todas as mensagens não impede que A e B escolham titulares diferentes. O problema é a ordem de execução dos comandos não comutativos, não a perda de mensagens.

Nesta etapa, a mesma aplicação opera em dois modos:

- `fifo`: referência da Parte 2. Aplica comandos na ordem FIFO de recepção; escritas locais concorrentes podem divergir.
- `total` (padrão da CLI): aguarda o acordo distribuído de timestamps lógicos e entrega a mesma sequência de comandos a cada máquina de estados. Nenhuma operação local é aplicada antecipadamente.

O protocolo mantém o uso de sockets UDP (fan-out para os membros do grupo), ACK, retransmissão e FIFO. O plano de controle permanece XML-RPC. Cada processo possui seu próprio banco; não há banco compartilhado nem leitura direta do SQLite de outra réplica.

## 2. Execução e demonstração

Requisitos: Python 3.11+ (biblioteca padrão: SQLite, sockets e XML-RPC). Não exige `pip install`, Docker ou servidor externo. Na raiz:

```powershell
python -m unittest discover -s tests -v
python run_ticketing.py --scenario conflict --mode fifo
python run_ticketing.py --scenario conflict --mode total
python run_ticketing.py --scenario workflow
python run_ticketing.py --scenario fifo
python run_ticketing.py --scenario independent
```

No cenário `conflict`, o modo FIFO deve apresentar `replicas_equal=False` e `order_equal=False`, embora `FIFO=True` e `complete=True`. No modo total, `replicas_equal=True`, `order_equal=True`, `histories_equal=True`, `FIFO=True` e `complete=True`. O vencedor da disputa pode variar de uma execução para outra; dentro de uma execução todas as réplicas devem concordar sobre ele e rejeitar o outro comando.

Os scripts iniciam processos reais e portas temporárias no localhost; cada execução gera `logs/ticketing_.../report.json` e bancos `replica-A.sqlite3`, etc. Não se sobrescreve uma pasta de resultados já preenchida.

**Sem perdas artificiais:**

```powershell
python run_ticketing.py --scenario conflict --mode total --drop-data-every 0 --drop-ack-every 0
```

**Com cinco réplicas e plano personalizado:**

```powershell
python run_ticketing.py --scenario conflict --mode total --peers 5
python run_ticketing.py --plan examples/plano_personalizado.json --mode total
```

**Console interativo:**

```powershell
python console_ticketing.py --mode total
```

```text
status
race A1 Ana Bruno
history A
history B
status
quit
```

Para repetir em FIFO, encerre a sessão e abra `python console_ticketing.py --mode fifo`. Os comandos `reserve A A1 Ana`, `cancel B A1 Ana` e `status [PEER]` mantêm a semântica da Parte 2. `race` propõe duas operações conflitantes na mesma rodada. A CLI só retorna o resultado da rodada depois de todos os peers concluírem; a leitura direta em outro cliente durante um commit não possui garantia de snapshot global.

## 3. Arquitetura

```mermaid
flowchart TB
    D[Cliente / orquestrador de rodadas] -->|RPC: preparar, iniciar, aguardar| A
    D -->|RPC: preparar, iniciar, aguardar| B
    D -->|RPC: preparar, iniciar, aguardar| C
    G[GroupMngr: registro e descoberta RPC] -.-> A
    G -.-> B
    G -.-> C
    subgraph Replicas [Processos independentes]
      A[Peer A: FIFO + acordo local] --> DA[(SQLite A)]
      B[Peer B: FIFO + acordo local] --> DB[(SQLite B)]
      C[Peer C: FIFO + acordo local] --> DC[(SQLite C)]
    end
    A <-->|UDP comandos e propostas; ACK/FIN| B
    B <-->|UDP comandos e propostas; ACK/FIN| C
    A <-->|UDP comandos e propostas; ACK/FIN| C
```

| Arquivo | Papel |
| --- | --- |
| `ticketing/total_order.py` | Acordo de prioridades: contadores, validação das propostas, cálculo da ordem final |
| `total_order_peer.py` | Processo de réplica que executa duas fases UDP e aplica a ordem acordada localmente |
| `reliable_multicast.py` | Transporte confiável FIFO reutilizado; contabiliza datagramas de dados e ACK |
| `ticketing_peer.py` | Modo FIFO anterior e infraestrutura RPC/UDP compartilhada |
| `ticketing/store.py` | Máquina de estados determinística SQLite; transação local por lote no modo total |
| `run_ticketing.py` | Criação do grupo, barreiras de fase, coleta e comparação de resultados; não calcula a ordem |
| `console_ticketing.py` | CLI para interagir com os modos FIFO e total |
| `benchmark_part3.py` | Experimentos comparáveis com mesmas operações, número de réplicas e perdas |
| `tests/` | Regressões da Parte 1/2, invariantes do acordo e integrações multiprocessos |

## 4. Protocolo de ordenação total

O mecanismo usa a ideia clássica de propor prioridades e escolher uma prioridade acordada, como em protocolos da família ISIS. Esta é uma **variante didática por rodadas finitas**, com divulgação de propostas para todos; não é a implementação completa do ISIS online. O material exato do Capítulo 5 da disciplina não foi disponibilizado nesta elaboração. A referência conceitual consultada é [Group Communication, Membership, and Failure Detection — Rutgers](https://people.cs.rutgers.edu/~pxk/classes/417/notes/groups.html), seção sobre total order multicast.

### Fase 1 — disseminar comandos tentativos

1. O orquestrador fixa os participantes e contagens de mensagens de cada origem; cada peer recebe apenas seus próprios comandos por RPC.
2. Cada peer propaga seus comandos por UDP confiável FIFO (inclui a entrega local). Nesta fase, `accept_command` registra a mensagem e aumenta o contador lógico local; **não grava a reserva no SQLite**.
3. A identidade de uma mensagem é `(rodada, emissor, sequência)`, com `command_id` único na aplicação. Cada réplica registra uma proposta `(contador, ID da réplica)` para cada mensagem recebida.
4. A fase só avança depois que todos os comandos e FINs chegaram e todas as transmissões foram confirmadas.

### Fase 2 — acordo distribuído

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
    Note over A,C: Fase 1: multicast confiável; apenas buffer + contador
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

### Exemplo ilustrativo

| Mensagem | Proposta A | Proposta B | Proposta C | Máximo acordado |
| --- | --- | --- | --- | --- |
| Reserva Ana (`mA`) | (1,A) | (2,B) | (1,C) | (2,B) |
| Reserva Bruno (`mB`) | (2,A) | (1,B) | (2,C) | (2,C) |

Neste exemplo, `(2,B) < (2,C)`: Ana é aceita e Bruno é rejeitado em todas as réplicas. Se a chegada em C mudar, outra ordem poderá ser acordada. O requisito é acordo dentro de uma execução, não escolher sempre a mesma pessoa em todas as execuções.

## 5. Por que a consistência é garantida sob as hipóteses?

- **Acordo sobre a ordem:** a entrega confiável da matriz de propostas dá a todos os peers corretos o mesmo conjunto de valores. `max` e a comparação lexicográfica são determinísticos; por consequência, a sequência final é idêntica.
- **Integridade e completude:** o transporte usa sequência, ACK e retransmissão e rejeita mensagens inconsistentes; o acordo exige uma proposta de cada membro para cada comando esperado. O identificador de comando e a transação SQLite evitam reaplicação. A rodada incompleta não é reportada como bem-sucedida.
- **FIFO preservado:** se `m1` precede `m2` no mesmo emissor, a camada FIFO garante que cada proponente atribua a `m1` contador estritamente menor do que a `m2`. Assim o máximo de `m1` também é estritamente menor que o máximo de `m2` (considere o proponente que maximiza `m1`).
- **Mesma máquina de estados:** partindo do mesmo estado inicial, a mesma sequência de comandos e regras determinísticas produz, por indução, o mesmo estado e os mesmos resultados de cada comando (incluindo rejeições).
- **Múltiplas rodadas:** a próxima inicia apenas após a anterior ser concluída em todo o grupo. A ordem global é a concatenação das sequências acordadas por rodada; os contadores lógicos reiniciam em cada rodada, sem ambiguidade entre rodadas.

**O que é efetivamente garantido:** consistência de estado, histórico ordenado e decisões entre réplicas corretas **ao final de rodadas concluídas**, com membros fixos, mesmos estados iniciais, operações determinísticas e entrega bem-sucedida de todas as mensagens das duas fases.

**O que não é garantido:** tolerância a crash/partição permanente, consenso sob falhas, disponibilidade diante de indisponibilidade de um membro, atomicidade distribuída do commit ou linearizabilidade para leituras concorrentes fora da CLI. O commit é transacional apenas dentro de cada SQLite; uma falha durante a aplicação em parte dos peers pode impedir a convergência até que se faça recuperação (não implementada). A aplicação não deve ser usada para venda real. Os processos não são autenticados; o laboratório usa rede local controlada. Timeout e perda permanente abortam a execução em vez de declarar sucesso.

## 6. Validação experimental

```powershell
python benchmark_part3.py --output-dir logs/benchmark_p3 --repetitions 3 --scales 3 5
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

Os relatórios completos, tabelas e os resultados reais desta entrega estão em [`evidencias/`](evidencias/). A suíte mantém os 19 testes da Parte 2 e inclui novos testes de acordo, ordenação FIFO, rejeição de propostas inválidas/incompletas, transação local, ausência de escritas antes da entrega total, idempotência do commit, cinco concorrentes e operações em múltiplas rodadas.


### Resultados obtidos (14/12/2026)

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

A suíte integral passou com **30/30 testes** (19 regressões e 11 novos) em Python 3.13.5. Confira a [saída completa dos testes](evidencias/testes.txt), os [resultados CSV](evidencias/benchmark/resultados.csv), o [resumo JSON](evidencias/benchmark/resumo.json) e os [16 relatórios individuais](evidencias/benchmark/relatorios). Os resultados são evidências experimentais, não prova estatística para todas as cargas. As latências estão registradas nos relatórios para reprodução, mas não são usadas para inferir desempenho por terem sido medidas em localhost durante outras verificações.

## 7. Custo de coordenação e ponte para a Parte 4

Se `n` é o número de réplicas e `m` é o total de comandos de uma rodada, na ausência de perdas e para multicast fan-out:

- FIFO: `m(n−1)` DATA de comandos + `n(n−1)` FIN, com um ACK para cada datagrama enviado.
- Total: mantém a fase anterior e adiciona `mn(n−1)` DATA de propostas + `n(n−1)` FIN e respectivos ACKs.

Assim, sem perdas, o total teórico de datagramas UDP é `2(m+n)(n−1)` no FIFO e `2(m+mn+2n)(n−1)` no total. Não inclui RPC, processamento local ou retransmissões. Há custo quadrático em `n` na disseminação de propostas por comando. A barreira também espera o membro mais lento. Uma alternativa da Parte 4 poderá reduzir essa troca, por exemplo usando um sequenciador ou outro protocolo de coordenação mais leve; comparar com esta implementação mantendo o critério de consistência. Nenhum protocolo da Parte 4 foi antecipado.

## 8. Entrega e material complementar

- [Validação e reprodução](docs/VALIDACAO.md)
- [Decisões, hipóteses e garantias](docs/DECISOES_E_LIMITACOES.md)
- [Roteiro de apresentação](docs/ROTEIRO_APRESENTACAO.md)
- [Evidências](evidencias/README.md)

A Parte 3 é entregue em repositório separado, com implementação e documentação. A Parte 2 permanece preservada. O vídeo não é citado na descrição específica da Parte 3; confirmar eventual exigência geral da disciplina.
