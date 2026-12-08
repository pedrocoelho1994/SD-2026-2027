TPF · Sprint E2-03 — Comunicação Líder–Réplicas, Colocação e Escrita Replicada
Issue #22 · Sistemas Distribuídos 2026/2027
Objetivo e arquitetura
O LeaderBot é o líder do arquivo distribuído zero-knowledge. Mantém o registo local durável do E2-02, sela e cifra chunks e distribui cópias por réplicas autenticadas. O PubSubHub WebSocket corre no mesmo processo do líder. Cada ReplicaService é um processo independente, com identidade Ed25519 e quota própria. As réplicas recebem apenas os chunks cifrados e os respetivos cabeçalhos, não a chave mestra, o catálogo ou os registos em claro.
Pré-requisitos e execução
Java 17+, Maven e uma aplicação Discord com bot, instalada no servidor com os scopes bot e applications.commands, acesso ao canal #arquivo e Message Content Intent ativado. Criar o cargo admin-arquivo e atribuí-lo aos administradores.

A partir de Sprints/E2-03, num terminal macOS (zsh):
read -s "DISCORD_TOKEN?Token do Discord: "
export DISCORD_TOKEN
export DISCORD_GUILD_ID="ID_DO_SERVIDOR"
mvn compile exec:java -Dexec.mainClass="tpf.LeaderBot"
Não guardar tokens no Git. Em outro terminal, na mesma pasta:
cd tpf-replica
mvn clean package
Para lançar N réplicas, abrir N terminais na pasta tpf-replica. Gerar um token distinto com /replica-token para cada nova identidade. Exemplo para r1:
read -s "REPLICA_TOKEN?Token da replica: "
java -jar target/tpf-replica-1.0-SNAPSHOT.jar r1 ws://localhost:8765 8388608 "$REPLICA_TOKEN"
Repetir com identificadores distintos e quotas em bytes (r2: 2097152; r3: 4194304; r4: 6291456). Para religar uma identidade existente, omitir o token:
java -jar target/tpf-replica-1.0-SNAPSHOT.jar r1 ws://localhost:8765 8388608
Em máquinas diferentes, substituir localhost pelo endereço do líder. O ensaio local utiliza ws; para redes não confiáveis é necessária proteção do transporte (TLS/WSS, por exemplo através de um proxy configurado para esse efeito). Ed25519 não cifra o transporte.
Parâmetros Wire
Constante	Valor por omissão
PORTO (tpf.porto)	8765
CHUNK_MAX_BYTES	65536
PAD_BYTES	4096
SELAGEM_MS	5000
PERIODO_HB_MS	2000
SUSPEITA_MS	6000
MORTA_MS	10000
TOKEN_VALIDADE_MS	600000
R	3
W_MIN	2
ACK_TIMEOUT_MS	4000
MAX_RONDAS	3
MARGEM_BYTES	65536
ALFA	1.0
BACKOFF_MIN_MS	1000
BACKOFF_MAX_MS	30000


Protocolo de comunicação
Mensagens de texto separadas por ponto e vírgula; campos binários em Base64.
Mensagem	Sentido / finalidade
OLA;<id>;<chavePublicaB64>;<token>	Réplica → hub: primeiro registo
OLA;<id>	Réplica → hub: religação
DESAFIO;<nonceB64>	Hub → réplica: desafio
PROVA;<id>;<assinaturaB64>	Réplica → hub: assinatura Ed25519
SUB;<topico>	Réplica → hub: subscrição
PUB;<topico>;<mensagem>	Réplica → hub: publicação
PUB;tpf-lider;HB;<id>;<usados>;<quota>	Heartbeat e capacidade
PUB;tpf-lider;INVENTARIO;<id>;<chunkId1>,<chunkId2>,...	Inventário após ligação
STORE;<chunkId>;<hdrB64>;<binB64>	Líder → réplica: armazenamento
PUB;tpf-lider;ACK;<id>;<chunkId>;<sha256>	Confirmação de armazenamento


Tópicos: tpf-r-<id> (STORE dirigido), tpf-ctl (controlo, reservado para evolução) e tpf-lider (mensagens das réplicas para o líder). Cada réplica só subscreve o seu tópico e tpf-ctl e só publica em tpf-lider.
Autenticação
O hub passa por NOVA → DESAFIADA → AUTENTICADA. O nonce de 32 bytes é gerado com SecureRandom, novo por ligação e descartado após a tentativa. A prova assina em UTF-8 tpf-registo|<id>|<nonceB64>. A chave pública é X.509 e a privada PKCS#8. O token de uso único, válido durante dez minutos, só é consumido após prova válida. O registo replicas.txt é atualizado atomicamente. Mensagens fora de ordem, provas inválidas e tópicos não autorizados são recusados. O callback do líder recebe o id autenticado da ligação.
Heartbeats e religação
O Registry guarda quota, usados, reservados, estado e último heartbeat. HeartbeatMonitor determina VIVA, SUSPEITA (6 s) e MORTA (10 s). Um novo heartbeat repõe VIVA. O backoff de religação segue 1, 2, 4, 8, 16 e 30 segundos, limitado a 30 segundos e reiniciado após sucesso. O inventário é enviado em cada ligação e registado pelo líder, sem reconciliação automática.
Colocação e escrita replicada
O espaço livre efetivo é max(0, quota - usados - reservados). São elegíveis réplicas não MORTAS, não excluídas e com espaço livre suficiente para tamanho + margem. Weighted Rendezvous Hashing usa a pontuação livre^ALFA / -ln(u), sendo u obtido dos primeiros 53 bits do SHA-256 de chunkId|replicaId, pela expressão (v + 0.5)/2^53. A implementação ordena pela forma logarítmica equivalente para estabilidade numérica. A escolha é determinística para o mesmo estado e devolve até R réplicas distintas.

Após selagem, o chunk entra no catálogo como SELADO. O líder reserva espaço atomicamente através de reserveAndChoose, envia STORE e aguarda ACK. A réplica verifica SHA-256 e quota, grava os dois ficheiros através de temporários e ATOMIC_MOVE, atualiza usados e só então envia ACK. Um STORE duplicado válido é confirmado sem reescrita.

O líder aceita ACK apenas com hash igual ao chunkId, id igual ao autenticado e reserva pendente para essa réplica. Confirma a cópia e contabiliza a reserva. A durabilidade exige max(W_MIN, floor(R/2)+1) confirmações distintas. Após 4 s, liberta reservas pendentes e tenta outras réplicas, excluindo as já tentadas, até três rondas no total, mesmo se o chunk já estiver DURAVEL.

O catálogo é persistido atomicamente a cada alteração e carregado no arranque. Formato:
chunkId;lsnDe;lsnAte;tamanho;replicas;estado
As réplicas confirmadas são separadas por vírgulas. SELADO e DURAVEL são os estados; subreplicado significa menos de R cópias e pode coexistir com DURAVEL. O formato persistente não guarda R por chunk: manter o mesmo R ao reabrir um catálogo existente.
Ficheiros locais
- dados-lider/master.key: chave mestra de 32 bytes, leitura restrita ao dono.
- dados-lider/registos.log: WAL lsn;instante;autor;canal;textoBase64, com FileChannel.force(true) antes da resposta de registo local.
- dados-lider/selados/: pares .bin e .hdr.
- dados-lider/replicas.txt: id;chavePublicaB64.
- dados-lider/catalogo.txt: catálogo persistente.
- dados-lider/eventos-lider.txt: instante;evento;detalhe, incluindo REGISTO, SELADO, ESTADO, INVENTARIO, STORE, ACK, ACK-REJEITADO, DURAVEL, SUBREPLICADO e RONDA.
- tpf-replica/dados-<id>/: identidade e pares cifrados .bin/`.hdr`.
- tpf-replica/eventos-<id>.txt: LIGADO, DESLIGADO, RELIGAR, STORE, QUOTA e ERRO.
Não versionar dados locais, chaves, tokens, logs ou artefactos target.
Formato binário do Chunk e do .hdr
Chunk em claro (antes da cifra, big-endian)
1. Cabeçalho: 4 bytes (int) — numRegistos ($N$).
2. Corpo: $N$ registos sequenciais, cada um com:
   - lsn (8 bytes, long)

   - instante (8 bytes, long em milissegundos desde epoch UTC)

   - autor (4 bytes int comprimento + bytes UTF-8)

   - canal (4 bytes int comprimento + bytes UTF-8)

   - texto (4 bytes int comprimento + bytes UTF-8)
3. Padding: bytes 0x00 no final até ao menor múltiplo de PAD_BYTES (4096). Na leitura inversa, leem-se exatamente $N$ registos e os restantes bytes de padding são ignorados.
Cifra e ficheiro .hdr
- Derivação de chave: DEK = HKDF-SHA256(MK, salt, info = "tpf-chunk-v1") (Extract com salt como chave e MK como dados; Expand de 1 bloco com PRK como chave e info || 0x01).
- Cifra: AES-256-GCM com nonce aleatório de 12 bytes, tag de 128 bits e AAD = "tpf-v1" || keyVersion (4B big-endian) || salt (32B) || nonce (12B).
- <chunkId>.bin: texto cifrado com tag GCM de 16 bytes no final; chunkId = SHA-256 em hexadecimal (64 caracteres) deste conteúdo.
- <chunkId>.hdr: linha de texto UTF-8 no formato keyVersion;saltBase64;nonceBase64 (ex.: 1;<salt_em_Base64>;<nonce_em_Base64>).
Comandos Discord
Comando	Função
/registar	Registo local durável
/estado	Estado, ocupação e chunks por réplica; totais SELADO, DURAVEL e subreplicados
/replica-token	Token de uso único, resposta efémera, admin-arquivo
/replica-remover id:r4	Revogação da identidade e desconexão, admin-arquivo
/rajada n:50 intervalo:100	Geração de registos de teste, admin-arquivo
/config e /recuperar	Respostas provisórias; evolução em sprint posterior


## Concorrência

A partir da E2-04 há quatro fontes de concorrência sobre o catálogo e o registo de réplicas:

- o reconciliador;
- o processamento de `ACK`, `INVENTARIO` e `POSSE` nas threads do hub;
- a selagem;
- a recuperação.

Juntam-se a estas os eventos do Discord e os temporizadores que já existiam.

### Threads do líder

| Thread | O que faz |
|---|---|
| Threads do `PubSubHub` (Java-WebSocket, várias) | Recebem `HB`, `ACK`, `INVENTARIO`, `POSSE`, `DATA` e `MANIFESTO` e chamam `LeaderBot.processarMensagemReplica` |
| Eventos JDA | `/registar`, mensagens em `#arquivo`, `/rajada`, `/config`, `/estado`, `/recuperar` |
| `chunk-selagem-timer` (scheduler) | Selagem por tempo (`SELAGEM_MS`), estados dos heartbeats e expiração das reservas (`ACK_TIMEOUT_MS`) |
| `reconciliador` | Uma ronda a cada `RECONCILIACAO_MS` (5 s): reparar, remover excesso, desafiar posse, publicar o manifesto |
| `recuperacao-total` | `Recovery.recuperarTudo` no arranque sem catálogo |
| `CompletableFuture.runAsync` | `/recuperar` (recuperação parcial) e `/rajada`, fora da thread do JDA |

### Estruturas partilhadas e sincronização

| Estrutura | Quem a usa | Mecanismo |
|---|---|---|
| `Catalogo` (chunks, R, versão do manifesto, `alterado`) | Todas as fontes | Métodos `synchronized`. Cada alteração (por exemplo, `confirmar`: acrescentar a cópia e persistir) é uma secção crítica; se a escrita falhar, a alteração é desfeita. As leituras devolvem cópias imutáveis (`ChunkInfo` com `Set.copyOf`) |
| `Registry` (estado, quota, usados, reservas) | Hub, scheduler, reconciliador, colocação | Métodos `synchronized`; `reserveAndChoose` escolhe e reserva na mesma secção crítica |
| `pendentes`, `rondas`, `tentadas`, `revogadas`, `chunkAtual`, `ultimoLsn`, `registos.log` | Hub (ACK), scheduler, selagem, reconciliador (decisões), recuperação total (reescrita) | Monitor do `LeaderBot`. Só se acede a estas estruturas dentro dele |
| `HeartbeatMonitor` (um por réplica) | Hub (HB) e scheduler | Métodos `synchronized`; o mapa de monitores é `ConcurrentHashMap` |
| `Desafios` (`desafios.txt`) | Selagem, reconciliador, recuperação total | Métodos `synchronized`; um desafio é consumido e persistido **antes** de ser enviado |
| Desafios em curso (`emCurso`), cópias por verificar, `confirmadasEm` | Reconciliador e hub (POSSE, ACK) | `ConcurrentHashMap`. A corrida entre uma resposta `POSSE` e a expiração resolve-se com `remove(chave, valor)` atómico: quem o tirar primeiro decide |
| `pedidosFetch` | Reconciliador e recuperação (pedem) e hub (`DATA` completa o futuro) | `ConcurrentHashMap` de `CompletableFuture`; quem pede espera **fora** de qualquer lock |
| `fase`, `aRecolherManifestos`, `replicasComDados` | Recuperação total, hub, JDA | `volatile`; `manifestosRecebidos` é uma lista sincronizada |
| `mortas`, `versoesManifesto` | Scheduler, hub, `/estado` | `ConcurrentHashMap` |
| Estado do hub (sessões, tokens, subscrições) | Threads do hub | Monitor do `PubSubHub`. A mensagem é entregue ao líder **fora** desse lock |
| Campos só da ronda (`subreplicadosAnunciados`, `ultimaPublicacao`, `primeiraRonda`) | Só a thread `reconciliador` | Confinamento a uma thread |

**Ordem dos locks.** A ordem é sempre `LeaderBot` → (`Catalogo` | `Registry` | `Desafios` |
`PubSubHub`), nunca a inversa. Nenhum dos locks da direita chama o líder, e nunca se seguram
dois deles ao mesmo tempo: `copiasNaoMortas` lê o catálogo e depois o registo, um de cada vez.
Por isso não há espera circular.

### Como o reconciliador não lê o catálogo a meio de um `ACK`

O tratamento de um `ACK` tem vários passos:

1. validar a reserva;
2. `catalogo.confirmar`, que acrescenta a cópia e persiste;
3. `registry.confirmarReserva`;
4. retirar a reserva de `pendentes`;
5. registar `DURAVEL` se for o caso.

Todos estes passos correm dentro do monitor do `LeaderBot`. O reconciliador está protegido em
dois níveis:

1. **Nunca vê uma entrada a meio.** O passo 2 é uma secção crítica do `Catalogo`, e
   `listar`/`obter` são `synchronized` e devolvem cópias imutáveis. Uma leitura vê a cópia ou
   antes ou depois de confirmada e persistida, e nunca uma confirmação que depois é desfeita.
2. **Nunca decide com dados velhos.** A ronda percorre uma cópia do catálogo **fora** do lock
   (decisão do grupo: não segurar o monitor durante a ronda inteira). Essa cópia é só uma lista
   de candidatos. A decisão sobre cada chunk é tomada **dentro** do monitor do líder e relê tudo:
   - **reparação:** `reparar` relê o catálogo, os `pendentes` e as cópias que contam, e não envia
     nada se o chunk já tiver uma reparação em curso ou já tiver R cópias;
   - **excesso:** a contagem e a remoção são feitas dentro do monitor;
   - **COPIA_PERDIDA e POSSE:** como `ACK`, `INVENTARIO` e `POSSE` correm sob o mesmo monitor,
     nenhum deles pode estar a meio quando a decisão é tomada.
   - Um chunk com reservas em `pendentes` não é reparado nem tem o excesso removido, porque a
     contagem ainda vai mudar com os `ACK`.

As esperas de rede ficam **fora** do monitor: o `FETCH` espera até `ACK_TIMEOUT_MS` por fonte, e a
recolha de manifestos dura `ESPERA_MANIFESTO_MS`. Só os envios, que não bloqueiam, são feitos
dentro dele. O `/estado` mostra o tempo máximo que uma decisão segurou o monitor. Nos ensaios
11(a) (8 de dezembro de 2026), a pior decisão demorou entre 4 e 26 ms, a mais lenta logo a seguir
à recuperação total. Isto é cerca de 400 vezes menos do que `MORTA_MS` (10 000 ms), por isso uma
decisão nunca atrasa o processamento dos heartbeats o suficiente para declarar uma réplica morta. Os testes
`ReconcilerTest.decisaoDeReparacaoReleAsCopiasDepoisDoFetch` (um `ACK` que chega durante o
`FETCH`) e `copiaConfirmadaHaPoucoNaoERetiradaPorInventarioAtrasado` cobrem estes casos.

### Outras corridas e como se resolvem

| Corrida | Resolução |
|---|---|
| `ACK` que chega depois de a reserva expirar | Ignorado (`ACK-REJEITADO`): não há reserva para essa réplica. A ronda seguinte vê a contagem verdadeira e repara ou remove o excesso. O `STORE` é idempotente na réplica |
| `POSSE` depois da expiração do desafio | Ignorada. `remove(pedido, desafio)` atómico garante que o mesmo desafio nunca dá falha e sucesso ao mesmo tempo |
| `INVENTARIO` construído antes de uma escrita e recebido depois do seu `ACK` | Uma cópia confirmada há menos de `COPIA_RECENTE_MS` não é retirada (`COPIA_PERDIDA-ADIADA`) |
| `INVENTARIO` durante a recuperação total | Em `AGUARDA_MANIFESTO` é ignorado: o catálogo ainda está vazio e apagaria tudo. Em `RECONSTRUINDO` acrescenta cópias, mas não retira nenhuma. No fim, o líder passa a `NORMAL` e só então pede um `INVENTARIO` a todas as réplicas |
| Réplicas que só se religam depois da janela `ESPERA_MANIFESTO_MS` | Sem manifesto e sem réplicas com dados, o catálogo vazio só é aceite quando uma maioria das réplicas de `replicas.txt` já respondeu. Até lá o líder continua à espera |
| `INVENTARIO` com chunks desconhecidos de uma réplica mais recente do que o líder | Só há `DELETE` se a versão do manifesto anunciada no `HB` for ≤ à do líder. Se for maior, ou ainda desconhecida (o `INVENTARIO` chega antes do primeiro `HB`), regista `DELETE-ADIADO`. No segundo caso o líder pede novo `INVENTARIO` quando chega o `HB` |
| Escritas durante a recuperação total | O reconciliador só arranca no fim. `/registar`, `/rajada`, `/config` e `/recuperar` são recusados, e as mensagens em `#arquivo` recebem ⏳. `/estado` continua disponível |
| Selagem e reconciliador ao mesmo tempo | A selagem regista o chunk no catálogo e distribui-o dentro do monitor. O chunk fica em `pendentes` até aos `ACK`, por isso o reconciliador não o repara a meio |
| Versão do manifesto | `paraManifesto` incrementa a versão e serializa sob o mesmo lock do catálogo. O `manifesto.bin` é gravado de forma durável antes de ser enviado, por isso uma versão nunca fica associada a dois conteúdos |

### Réplica

`lockDados` protege a ocupação e os ficheiros: o inventário é construído sob este lock, por
isso nunca inclui um ficheiro a meio de ser escrito. `lockEnvio` e a cadeia de `CompletableFuture`
serializam os envios, e os campos da ligação são `volatile`. A escrita atómica (ficheiro
temporário, fsync e `ATOMIC_MOVE`) nunca deixa ver um ficheiro substituído a meio. No líder,
o `ATOMIC_MOVE` repete-se durante até cerca de 1,5 s se o Windows recusar o acesso, por exemplo
porque o antivírus ou o indexador têm o destino aberto por instantes.

Testes e experiências
Executar a partir de E2-03:
mvn clean test
(cd tpf-replica && mvn clean package)
Resultados obtidos em 2 de dezembro de 2026: 133 testes no líder e 27 na réplica, total 160, sem falhas, erros ou testes ignorados. A réplica foi novamente compilada e testada após restaurar o código original usado na experiência de falhas.
Experiência	Resultado observado
Registo de três réplicas	Autenticação e ligação de r1, r2 e r3
Token reutilizado, expirado, prova inválida, replay e tópicos indevidos	Testes automatizados PubSubHubTest e TokenExpiracaoTest
Paragem de r3 e r2	VIVA → SUSPEITA → MORTA; religação e inventário
Reinício do líder	Backoff até 30 s, religação e recuperação do catálogo
Rajada de 50 registos	LSN 1–50, dois chunks DURAVEL, três cópias cada; SHA-256 coincidente nos oito ficheiros binários
Duas réplicas vivas	Chunk DURAVEL e subreplicado 2/3
Uma réplica viva	Chunk SELADO e subreplicado 1/3; limite de três rondas observado
Quota pequena	r4 com 32768 bytes não selecionada; rejeição de STORE acima da quota validada em ReplicaServiceTest
ACK incorreto e identidade falsa	r4 com 6 MiB enviou ambos os ACK inválidos para dois chunks; ambos rejeitados
Nova ronda	Primeiro chunk completado por r3; segundo por r2; ambos DURAVEL com dois ACK antes da terceira confirmação
Revogação	r4 desligada e tentativas sucessivas de religação sem sucesso; também coberta por PubSubHubTest


A versão temporária de r4 foi restaurada antes da compilação final. Não faz parte da implementação a entregar.
Distribuição de colocação
RendezvousPlacementTest: 10 000 identificadores, escolha direta sem reservas, quotas de 8, 2, 4 e 6 MiB. Percentagens observadas da primeira escolha:
ALFA	8 MiB	2 MiB	4 MiB	6 MiB
0	25,09%	24,63%	25,21%	25,07%
1	39,39%	9,84%	20,73%	30,04%
2	52,54%	3,39%	13,64%	30,43%


Os valores aproximam-se das probabilidades teóricas proporcionais a livre^ALFA: uniformes para ALFA=0, proporcionais à capacidade livre para ALFA=1 e ao quadrado para ALFA=2.

Para consultar evidência local:
cat dados-lider/catalogo.txt
grep -E 'ESTADO|INVENTARIO|ACK-REJEITADO|RONDA|STORE|DURAVEL|SUBREPLICADO' dados-lider/eventos-lider.txt
find . -type f -name '*.bin' -exec shasum -a 256 {} \;
Questões de reflexão
1. Porque é necessário o token? E se for intercetado?
Ed25519 prova a posse da chave privada, mas não autoriza por si só uma identidade nova. O token concede autorização inicial de registo. Se intercetado antes de ser consumido e de expirar, um atacante pode tentar registar a sua própria chave primeiro. Deve ser entregue por canal seguro e protegido durante o transporte. Depois do registo, a chave privada é necessária para religar a identidade.
2. Porque assinar o id e um prefixo além do nonce?
O id vincula a prova à identidade pretendida e o prefixo separa o domínio deste protocolo de outros usos da mesma chave. O nonce fresco impede reutilizar uma prova antiga. Assinar apenas o nonce não oferece a mesma vinculação explícita ao contexto.
3. Porque escolher e reservar na mesma secção sincronizada?
Sem atomicidade, dois chunks de 1 MiB podem observar simultaneamente uma réplica com 1 MiB livre além da margem e ambos selecioná-la. A reserva conjunta impede que ambos usem a mesma capacidade. O ACK converte a reserva em ocupação; o timeout liberta a reserva não confirmada.
4. Porque exigir W_MIN e maioria de R?
O mínimo absoluto impede considerar durável uma única cópia quando W_MIN=2; a maioria adapta o limiar a R. Com R=3 são necessários dois ACK, com R=5 são necessários três. W=1 deixa o chunk dependente de uma única réplica confirmada. Exigir R confirmações aumenta a redundância inicial, mas atrasa ou impede a durabilidade quando há falhas ou falta de capacidade.
5. Porque não há aqui o problema de consistência entre vários escritores?
Há um único líder a ordenar os registos e produzir chunks imutáveis identificados pelo hash. As réplicas armazenam cópias desses objetos, não versões concorrentes de um registo mutável. A maioria serve sobretudo como limiar de redundância, não como protocolo de consenso entre escritores.
6. Qual o efeito de ALFA? E quando ALFA=0?
ALFA=0 dá peso igual aos candidatos elegíveis; ALFA=1 favorece proporcionalmente o espaço livre e ALFA=2 acentua esse efeito. Mesmo com ALFA=0, a capacidade livre influencia a elegibilidade através do tamanho e da margem de segurança.
7. Porque enviar ACK só depois de ATOMIC_MOVE?
Um ACK anterior à escrita poderia fazer o líder contabilizar uma cópia inexistente ou incompleta após uma falha. A escrita em temporário, force e substituição atómica de cada ficheiro evitam confirmar uma escrita parcial. Os dois ficheiros têm de estar gravados antes do ACK; a atomicidade individual não garante uma transação conjunta nem, por si só, resistência a todas as falhas de energia.
8. Porque usar o id autenticado da ligação?
O campo id do ACK é controlado pelo emissor. Se fosse aceite sem comparação com a identidade autenticada, uma réplica poderia simular confirmações de outras e inflacionar a redundância. O líder valida a identidade, o hash e a reserva pendente antes de contabilizar a cópia.
Limites do sprint
Não inclui manifesto cifrado, reconciliação automática, reparação de cópias após falha ou revogação, convergência após alteração de R, DELETE, POSSE?, FETCH, recuperação a partir das réplicas ou ArquivoCheck. Os inventários são registados, não usados para reparar o catálogo. As experiências foram locais e não constituem validação de todas as falhas possíveis de rede, disco ou energia.