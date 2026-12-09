# TPF · Sprint E2-04 — Manutenção da Replicação, Manifesto e Recuperação

Issue #23 · Sistemas Distribuídos 2026/2027

## Objetivo e arquitetura

O LeaderBot é o líder do arquivo distribuído zero-knowledge. Na E2-03 já registava, selava e
cifrava chunks e colocava cada um em R = 3 réplicas, com `DURAVEL` a partir de W_MIN = 2 `ACK`.
Na E2-04 o sistema passa a **manter** as R cópias ao longo do tempo e a **recuperar** os dados a
partir das réplicas:

- **Manutenção** (`Reconciler`): uma ronda a cada 5 s repõe as cópias de réplicas mortas, remove
  as cópias em excesso, desafia as réplicas a provar que guardam os bytes e publica o
  **manifesto**, uma cópia cifrada e versionada do catálogo.
- **Recuperação parcial** (`/recuperar <de> <ate>`): com o líder a funcionar, lê um intervalo de
  LSN só a partir das réplicas.
- **Recuperação total** (`Recovery.recuperarTudo`): um líder novo, só com `master.key` e
  `replicas.txt`, reconstrói `catalogo.txt` e `registos.log` a partir dos manifestos e
  inventários das réplicas.

O PubSubHub WebSocket continua no processo do líder e cada ReplicaService é um processo próprio,
com identidade Ed25519 e quota. As réplicas guardam apenas texto cifrado (chunks e manifesto) e
nunca decifram nada. A integridade verifica-se pelo hash (`chunkId` = SHA-256 do texto cifrado) e
a autenticidade pela tag GCM, que só o líder, com a master key, consegue verificar.

Fora do âmbito, como na Issue: eleição ou replicação do líder, códigos de apagamento, rotação da
master key, comunicação entre réplicas e deduplicação.

## Pré-requisitos e execução

Java 17+ (testado com Java 27), Maven 3 e uma aplicação Discord com bot, instalada no servidor com
os scopes `bot` e `applications.commands`, acesso ao canal `#arquivo` e Message Content Intent
ativado. O cargo `admin-arquivo` dá acesso aos comandos de administração.

A partir de `Sprints/E2-04`, em PowerShell (Windows):

```powershell
$s = Read-Host "Token do Discord" -AsSecureString
$env:DISCORD_TOKEN = [Runtime.InteropServices.Marshal]::PtrToStringAuto([Runtime.InteropServices.Marshal]::SecureStringToBSTR($s))
$env:DISCORD_GUILD_ID = "ID_DO_SERVIDOR"
mvn compile exec:java "-Dexec.mainClass=tpf.LeaderBot"
```

Em macOS/Linux: `read -s "DISCORD_TOKEN?Token: "; export DISCORD_TOKEN DISCORD_GUILD_ID=...` e o
mesmo `mvn`. Os tokens nunca vão para o Git.

Réplicas, noutros terminais (uma por terminal, token novo de `/replica-token` para cada identidade
nova):

```powershell
cd tpf-replica
mvn clean package
java -jar target/tpf-replica-1.0-SNAPSHOT.jar A ws://localhost:8765 10485760 <token>
java -jar target/tpf-replica-1.0-SNAPSHOT.jar A ws://localhost:8765 10485760    # religar (sem token)
```

Noutra máquina, trocar `localhost` pelo endereço do líder (os ensaios ao vivo usaram Tailscale).
O transporte é `ws://`: em redes não confiáveis seria preciso TLS (`wss://`). O guia passo a passo
dos ensaios, incluindo a demonstração em vários terminais, está em [ENSAIOS.md](ENSAIOS.md).

## Parâmetros `Wire`

Todos configuráveis com `-Dtpf.*`. Os da E2-03 mantêm-se.

| Constante | Valor | Propriedade |
|---|---|---|
| `PORTO` | 8765 | `tpf.porto` |
| `CHUNK_MAX_BYTES` | 65536 | `tpf.CHUNK_MAX_BYTES` (8192 nos ensaios, para haver mais chunks) |
| `PAD_BYTES` | 4096 | `tpf.PAD_BYTES` |
| `SELAGEM_MS` | 5000 | `tpf.SELAGEM_MS` |
| `PERIODO_HB_MS` / `SUSPEITA_MS` / `MORTA_MS` | 2000 / 6000 / 10000 | `tpf.PERIODO_HB_MS`, ... |
| `R` / `W_MIN` | 3 / 2 | `tpf.R`, `tpf.W_MIN` |
| `ACK_TIMEOUT_MS` / `MAX_RONDAS` | 4000 / 3 | |
| `MARGEM_BYTES` / `ALFA` | 65536 / 1.0 | `tpf.MARGEM_BYTES`, `tpf.ALFA` |
| `TOKEN_VALIDADE_MS`, `BACKOFF_MIN_MS`, `BACKOFF_MAX_MS` | 600000, 1000, 30000 | |
| **`RECONCILIACAO_MS`** | 5000 | `tpf.reconciliacao` |
| **`MANIFESTO_MS`** | **30000** (decisão do grupo) | `tpf.manifesto` |
| **`ESPERA_MANIFESTO_MS`** | 10000 | `tpf.esperaManifesto` |
| **`REPARACOES_POR_RONDA`** | 20 | `tpf.reparacoes` |
| **`DESAFIOS_POR_CHUNK`** / **`DESAFIO_BYTES`** | 8 / 1024 | — |
| `COPIA_RECENTE_MS` (do grupo) | 5000 | `tpf.copiaRecente` |

**Porquê `MANIFESTO_MS` = 30 s:**

- As alterações ao catálogo já disparam uma publicação imediata na ronda seguinte. O período só
  serve para pôr em dia uma réplica que esteve em baixo ou acabou de entrar: fica no máximo
  ~30 s com uma versão antiga.
- Numa falha como a da Figura 4 (62 s), há pelo menos duas publicações enquanto A está fora. Por
  isso A regressa com uma versão já ultrapassada, e vê-se a regra "só a versão mais alta".
- É múltiplo de `RECONCILIACAO_MS` (6 rondas). A publicação é feita dentro da ronda, por isso um
  valor abaixo de 5 s não teria efeito.
- Evita enviar o catálogo inteiro cifrado a todas as réplicas, e gravá-lo em disco, a cada 5 s.

`COPIA_RECENTE_MS`: um `INVENTARIO` que não traga uma cópia confirmada há menos de 5 s não a retira
do catálogo, porque pode ter sido construído antes do `ACK` (ver Concorrência).

## Protocolo

Mensagens de texto com campos separados por `;` e bytes em Base64. As réplicas publicam em
`tpf-lider` dentro de `PUB;tpf-lider;<mensagem>`. O hub só aceita uma resposta cujo campo
`<replica>` seja a identidade autenticada da ligação (as respostas `MANIFESTO`, que não têm esse
campo, são atribuídas à ligação).

Da E2-03 (sem alterações, exceto o `HB`): `OLA`, `DESAFIO`, `PROVA`, `SUB`, `PUB`, `STORE`,
`ACK`. O `HB` ganhou a versão do manifesto guardado: `HB;<id>;<usados>;<quota>;<versaoManifesto>`.

Novas na E2-04 (cada uma é um `record` em `Wire` com `encode()` e `decode(String)`):

```
FETCH;<pedido>;<chunkId>                                              líder → tpf-r-<id>
DATA;<replica>;<pedido>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados> réplica → tpf-lider
DELETE;<chunkId>                                                       líder → tpf-r-<id>
MANIFESTO;<versao>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados>      líder → tpf-r-<id> | réplica → tpf-lider
MANIFESTO?;<pedido>                                                    líder → tpf-ctl
INVENTARIO?;<pedido>                                                   líder → tpf-r-<id> | tpf-ctl
INVENTARIO;<replica>;<pedido>;<n>;<chunkId>,<chunkId>,...              réplica → tpf-lider
POSSE?;<pedido>;<chunkId>;<inicio>;<comprimento>;<nonce>               líder → tpf-r-<id>
POSSE;<replica>;<pedido>;<sha256(nonce || bytes)>                      réplica → tpf-lider
```

- `<pedido>` é gerado pelo líder e associa a resposta ao pedido; as respostas atrasadas são
  descartadas. O `INVENTARIO` espontâneo, enviado após cada ligação autenticada, leva `-`.
- A réplica envia o `INVENTARIO` espontâneo **antes** do primeiro `HB`. Por isso o líder pode
  receber um inventário de uma réplica cuja versão do manifesto ainda não conhece (ver
  Recuperação total).

| Tópico | Quem publica | Quem subscreve | Uso |
|---|---|---|---|
| `tpf-r-<id>` | líder | réplica `<id>` | `STORE`, `FETCH`, `DELETE`, `MANIFESTO`, `POSSE?`, `INVENTARIO?` dirigido |
| `tpf-ctl` | líder | todas as réplicas | `MANIFESTO?` e `INVENTARIO?` difundidos (recuperação total) |
| `tpf-lider` | réplicas | líder | `HB`, `ACK`, `DATA`, `INVENTARIO`, `MANIFESTO` (resposta), `POSSE` |

## Réplica (`ReplicaService`)

| Pedido | O que a réplica faz |
|---|---|
| `STORE` | Como na E2-03: verifica SHA-256 e quota, grava `.bin` e `.hdr` (temporário, `force`, `ATOMIC_MOVE`) e só depois envia `ACK` |
| `FETCH` | Lê `.bin` e `.hdr` e responde `DATA`. Não verifica nem corrige: quem verifica é o líder. Se o chunk não existir, não responde |
| `DELETE` | Apaga `.bin` e `.hdr`, atualiza `usados` e regista `REMOVIDO` |
| `MANIFESTO` | Guarda em `manifesto.bin` só se a versão for **estritamente superior** à guardada; caso contrário regista `MANIFESTO <v> IGNORADO`. A versão vai dentro do próprio ficheiro (a mensagem completa), escrito de forma atómica, por isso versão e conteúdo mudam sempre juntos |
| `MANIFESTO?` | Responde com o `manifesto.bin` tal como está (não o consegue abrir) |
| `INVENTARIO?` | Responde com os `chunkId` presentes |
| `POSSE?` | Responde `SHA-256(nonce ‖ bytes[inicio, inicio+comprimento[)`. Chunk inexistente ou intervalo fora do ficheiro: não responde, e o líder trata a falta de resposta como falha |

O `manifesto.bin` não conta para a quota. Os acessos a ficheiros estão todos sob `lockDados`.

## Catálogo e manifesto

O manifesto é o `catalogo.txt` cifrado. Os dois partilham o mesmo formato (um só serializador e
um só parser):

```
TPF-CATALOGO;1;<versao>;<R>;<proximoLsn>;<nLinhas>
<chunkId>;<lsnDe>;<lsnAte>;<tamanho>;<replicas>;<estado>
...
```

- As linhas são as da E2-03 (réplicas separadas por vírgulas; estado `SELADO` ou `DURAVEL`).
- O cabeçalho está **dentro** dos dados autenticados:
  - a **versão**, porque a da mensagem `MANIFESTO;<versao>;...` vai em claro e não entra no `aad`.
    Sem a cópia interna, uma réplica podia trocar v1 por v99 sem invalidar a tag. Ao abrir, o
    líder exige que as duas coincidam;
  - o **R**, porque a recuperação total só tem `master.key` e `replicas.txt`, e depois de um
    `/config r 4` tem de voltar com R = 4;
  - o **número de linhas** e o **próximo LSN**, para detetar um manifesto truncado ou incoerente.
- O manifesto é cifrado com `ChunkCrypto` (o mesmo HKDF, AES-256-GCM e `aad` dos chunks). O seu
  `chunkId` é o SHA-256 do texto cifrado.
- **Versões.** `selarManifesto` incrementa a versão e serializa sob o lock do catálogo. Grava
  `manifesto.bin` e depois `catalogo.txt`, ambos de forma durável, e só depois envia. Uma versão
  nunca fica associada a dois conteúdos. No arranque usa-se o máximo das duas versões gravadas.
  Depois de uma recuperação total, a versão seguinte é superior à mais alta recuperada, senão as
  réplicas rejeitavam os manifestos novos.
- Métodos usados pelo reconciliador: `adicionarReplica`, `removerReplica`, `chunksEntre` e
  `copiasNaoMortas` (VIVA e SUSPEITA contam). Todas as alterações reescrevem `catalogo.txt` de
  forma atómica.
- Um `catalogo.txt` da E2-03, sem cabeçalho, continua a abrir (versão 0, R = `Wire.R`).

## Reconciliador (`Reconciler`)

`ronda()` corre a cada `RECONCILIACAO_MS` num `ScheduledExecutorService` próprio (thread
`reconciliador`). Por ordem:

1. **`repararSubreplicados`.** Conta as cópias em réplicas não `MORTA`: as de uma `SUSPEITA`
   continuam a contar, para não reparar quando uma máquina só reinicia ou perde a rede por
   instantes.
   - Com menos de R cópias: regista `SUBREPLICADO` e põe o chunk numa fila de prioridade (menos
     cópias primeiro), até `REPARACOES_POR_RONDA` chunks.
   - O destino escolhe-se com `reserveAndChoose`, excluindo as réplicas que já têm o chunk.
   - Os bytes vêm de `selados/`. Se lá não estiverem, pede-os com `FETCH` a uma réplica viva e
     verifica o hash antes de os reenviar.
   - Envia `STORE` e regista `REPARACAO;<chunkId>;<origem>;<destino>`. O `ACK` segue o caminho da
     E2-03.
   - Um chunk com `STORE` ainda à espera de `ACK` não é reparado nem anunciado como
     `SUBREPLICADO`: a contagem ainda vai mudar.
2. **`removerExcesso`.** Com mais de R cópias, regista `EXCESSO` e envia `DELETE` às réplicas com
   **menos espaço livre**, até restarem R.
3. **`desafiarPosse`.** Um `POSSE?` por ronda, a um par (réplica, chunk) escolhido ao acaso.
   - Na selagem, o líder pré-calcula `DESAFIOS_POR_CHUNK` desafios sobre intervalos aleatórios de
     `DESAFIO_BYTES`. Ficam em `desafios.txt` (`chunkId;inicio;comprimento;nonce;esperado`).
   - Cada desafio é consumido, e o ficheiro gravado, **antes** de ser enviado.
   - Resposta errada ou nenhuma resposta em `ACK_TIMEOUT_MS`: regista `POSSE_FALHOU`, retira a
     cópia do catálogo e a ronda seguinte repara.
   - **Decisão do grupo:** a falta de resposta só conta como falha se a réplica continuar `VIVA`
     e tiver mandado algum `HB` desde o desafio. Se estiver parada por inteiro (pausa, rede,
     processo morto), regista `POSSE-ADIADA` e a cópia fica: não há prova de que perdeu os bytes,
     e se a falha for real `MORTA` trata dela. Sem esta regra, uma pausa de 8 s provocava uma
     reparação, o que contraria "uma réplica `SUSPEITA` não provoca reparações". Uma resposta
     errada é sempre falha.
   - Quando os desafios de um chunk se esgotam, geram-se mais a partir de `selados/`.
4. **`publicarManifesto`.** Se o catálogo mudou ou passou `MANIFESTO_MS`: sela, incrementa a
   versão e envia `MANIFESTO` a todas as réplicas vivas. Regista `MANIFESTO;<versao>`.

**`onInventario(replica, chunkIds)`**, em cada `INVENTARIO`:

- acrescenta ao catálogo as cópias de chunks conhecidos que não estavam registadas. Regista
  `REGRESSO` se a réplica estava `MORTA`;
- retira do catálogo as cópias que a réplica diz não ter (`COPIA_PERDIDA`). Não retira uma cópia
  confirmada há menos de `COPIA_RECENTE_MS` (`COPIA_PERDIDA-ADIADA`);
- envia `DELETE` dos chunks que o catálogo não conhece, só se a réplica não for mais recente do que
  o líder (ver Recuperação total).

## Recuperação parcial (`/recuperar <de> <ate>`)

`Recovery.recuperar(lsnDe, lsnAte)` lê **só a partir das réplicas** (nunca `selados/` nem
`registos.log`):

1. obtém do catálogo os chunks que cobrem o intervalo;
2. para cada chunk, `pedirChunk`:
   - ordena as réplicas não `MORTA` que o têm: VIVA antes de SUSPEITA, depois pelo atraso médio
     dos últimos 5 heartbeats (`HeartbeatMonitor`);
   - envia `FETCH` e espera `DATA` até `ACK_TIMEOUT_MS`;
   - verifica **SHA-256(dados) = chunkId antes de decifrar** e só depois `ChunkCrypto.open`
     (versão da chave, `aad`, tag GCM);
   - se o hash ou a tag falharem, regista `INTEGRIDADE;<chunkId>;<replica>` e passa à réplica
     seguinte. Se não houver resposta, passa à seguinte sem `INTEGRIDADE`;
3. desserializa, filtra o intervalo e devolve por ordem de LSN;
4. sem nenhuma cópia válida de um chunk, regista `ERRO` e indica os LSN em falta.

A ordem por heartbeats só afeta o tempo, não a correção. Limitação: os heartbeats não veem o
caminho dos dados (um disco lento não atrasa os `HB`). Uma sonda `POSSE?` de tamanho fixo mediria
melhor.

## Recuperação total (`recuperarTudo`)

Corre no arranque quando existe `master.key` mas não existe `catalogo.txt`. O líder passa por três
fases:

| Fase | O que acontece |
|---|---|
| `AGUARDA_MANIFESTO` | Aceita as ligações das réplicas de `replicas.txt`, publica `MANIFESTO?` em `tpf-ctl` e recolhe durante `ESPERA_MANIFESTO_MS`. Os `INVENTARIO` são ignorados (o catálogo vazio mandaria apagar tudo). Escritas recusadas, `/estado` disponível |
| `RECONSTRUINDO` | Abre cada manifesto (hash, tag, versão interna = versão em claro) e **aceita a versão mais alta que autentica**: os antigos (`MANIFESTO-IGNORADO`), adulterados e forjados (`MANIFESTO-REJEITADO`) ficam de fora. `deManifesto`, `INVENTARIO?` e `onInventario` só para acrescentar cópias. Obtém **todos** os chunks com `pedirChunk`, reescreve `registos.log` e `catalogo.txt` atomicamente e guarda os bytes em `selados/` |
| `NORMAL` | Regista `RECUPERADO;<lsnDe>;<lsnAte>;<nRegistos>`, retoma no LSN seguinte, arranca o reconciliador e pede `INVENTARIO?` a todas as réplicas |

Duas regras acrescentadas depois do ensaio ao vivo de 8/12/2026, em que as réplicas só se
religaram depois da janela de 10 s (backoff de religação) e o líder novo começou com o catálogo
vazio e apagou os chunks delas:

- **Maioria.** Sem manifesto e sem réplicas com dados, o catálogo vazio só é aceite quando já
  responderam `⌊N/2⌋+1` das N réplicas de `replicas.txt` (ou se N = 0). Até lá regista
  `RECUPERACAO sem manifesto: responderam k/N ...; a aguardar` e volta a perguntar.
- **`DELETE` só de quem não é mais recente.** Um chunk desconhecido só recebe `DELETE` se a versão
  do manifesto anunciada no `HB` dessa réplica for ≤ à do líder. Se for maior, ou ainda
  desconhecida (o `INVENTARIO` chegou antes do primeiro `HB`), regista `DELETE-ADIADO`. Nesse
  segundo caso, o líder volta a pedir `INVENTARIO?` quando chega o primeiro `HB`.

**Janela de durabilidade.** Os registos do chunk aberto, ou selados mas ainda sem `DURAVEL`,
perdem-se numa falha do disco do líder. Um registo escrito em *t* fica durável o mais tardar em
*t* + `SELAGEM_MS` + `ACK_TIMEOUT_MS` = *t* + 9 s (sem contar a transmissão). Medido: em média
1,21 s e no máximo 5,08 s (tabela 13). Em 11(a) perderam-se os 5 registos ainda não
selados (LSN 91–95) e em 11(e) 9 (LSN 163–171), também todos nunca selados.

## Comandos Discord

| Comando | Função |
|---|---|
| `/registar texto` | Registo local durável (E2-02) |
| `/estado` | Fase, R, versão do manifesto, chunks com `<R`, `=R` e `>R` cópias, reparações em curso, estado e ocupação das réplicas, tempo máximo que uma decisão segurou o monitor |
| `/recuperar de ate` | Lê o intervalo só das réplicas. Responde com os registos (ou anexo, se forem muitos), o tempo, os LSN sem cópia válida e os ainda não selados. As `INTEGRIDADE` ficam nos eventos |
| `/config r n` | Altera R em execução (`W_MIN` ≤ n ≤ réplicas conhecidas). O reconciliador converge sozinho. R fica no catálogo e no manifesto |
| `/replica-token`, `/replica-remover id` | Como na E2-03 (admin-arquivo) |
| `/rajada n intervalo` | Registos sintéticos pelo caminho normal (admin-arquivo) |

Durante a recuperação total, `/registar`, `/rajada`, `/config` e `/recuperar` são recusados e as
mensagens em `#arquivo` recebem ⏳.

## Ferramenta de análise (`ArquivoCheck`)

```
ArquivoCheck <pastaLider> <pastaReplica>... [falhas.txt] [--referencia <eventos-lider-antes.txt>] [--cabecalhos]
```

Lê apenas ficheiros (não usa a master key nem a rede). `falhas.txt` tem linhas
`<replica>;<instante>`. A referência são os eventos do líder antes de lhe apagar o disco, para
saber que LSN foram aceites.

| Secção | O que mede |
|---|---|
| 1. Durabilidade | LSN aceites que faltam no `registos.log` final: nunca selados, selados sem `DURAVEL` e **duráveis perdidos** (têm de ser 0). Também os LSN reutilizados pelo líder novo |
| 2. Replicação final | Por chunk, as réplicas que o têm de facto (SHA-256 = nome) comparadas com o catálogo. Contagens `<R`, `=R`, `>R`, diferenças e órfãos |
| 3. Ocupação | Por réplica, bytes usados, quota e percentagem; média e desvio-padrão. **Sobreposição de quotas** (Falha 1): pico de bytes prometidos (confirmados + `STORE` à espera de `ACK`) acima da quota, ou `STORE` recusados por quota |
| 4. Reparações | Com `falhas.txt`: instante de `MORTA`, primeira `REPARACAO`, último `ACK` e número de chunks reparados |
| 5. Zero-knowledge | Nenhum ficheiro das réplicas contém uma sequência de 9 caracteres (mais de 8) de `registos.log` |
| 6. Integridade | `INTEGRIDADE`, `POSSE_FALHOU` e `COPIA_PERDIDA` por réplica; `.bin` cujo nome não é o SHA-256 (Falha 2); com `--cabecalhos`, nonces repetidos (Falha 6) |

## Ficheiros locais

| Ficheiro | Conteúdo |
|---|---|
| `dados-lider/master.key` | Chave mestra (32 bytes), só leitura |
| `dados-lider/replicas.txt` | `id;chavePublicaB64` |
| `dados-lider/registos.log` | WAL `lsn;instante;autor;canal;textoBase64` |
| `dados-lider/catalogo.txt` | Catálogo com cabeçalho `TPF-CATALOGO` |
| `dados-lider/manifesto.bin` | Último manifesto publicado (bytes exatos, para reenviar no arranque) |
| `dados-lider/desafios.txt` | Desafios de posse por usar |
| `dados-lider/selados/` | Pares `.bin`/`.hdr` dos chunks selados |
| `dados-lider/eventos-lider.txt` | `instante;evento;detalhe` |
| `tpf-replica/dados-<id>/` | Identidade, pares `.bin`/`.hdr` e `manifesto.bin` |
| `tpf-replica/eventos-<id>.txt` | `ARRANQUE`, `LIGADO`, `STORE`, `QUOTA`, `REMOVIDO`, `MANIFESTO`, `ERRO`, ... |

Eventos novos do líder: `SUBREPLICADO`, `REPARACAO`, `EXCESSO`, `DELETE`, `DELETE-ADIADO`,
`REMOVIDO`, `POSSE`, `POSSE_FALHOU`, `POSSE-ADIADA`, `COPIA_PERDIDA`, `COPIA_PERDIDA-ADIADA`, `REGRESSO`,
`MANIFESTO`, `MANIFESTO-ESCOLHIDO`, `MANIFESTO-IGNORADO`, `MANIFESTO-REJEITADO`, `INTEGRIDADE`,
`RECUPERACAO`, `RECUPERADO`, `RECUPERAR`, `INVENTARIO-IGNORADO`, `CONFIG`.

Não versionar dados locais, chaves, tokens, logs ou artefactos `target` (ver `.gitignore`).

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

## Testes

```powershell
mvn clean test
(cd tpf-replica; mvn clean package)
```

Resultado em 8 de dezembro de 2026: 222 testes no líder e 34 na réplica, sem falhas (1 teste da réplica é ignorado no Windows,
porque verifica permissões POSIX). Os testes novos da E2-04:
- `ReconcilerTest`, `RecoveryTest` e `CatalogoManifestoTest`;
- `WireMensagensTest`, `ArquivoCheckTest` e `FalhasTest`;
- na réplica, `ReplicaServiceTest`: `FETCH`, `DELETE`, manifesto, `INVENTARIO?`, `POSSE?` e Falha 3.

## Experiências

As experiências 11(a)–11(f) e as falhas injetadas correm de forma automática com
`tpf.Experiencias` (sem Discord; o líder corre num processo próprio, que pode ser terminado à força
como num `kill -9`). Os comandos estão em [ENSAIOS.md](ENSAIOS.md), secção 4.

**Condições comuns:**
- 4 réplicas (A, B, C, D), R = 3, α = 1, `CHUNK_MAX_BYTES` = 8192 (para haver mais chunks com
  poucos registos);
- os outros parâmetros como na tabela `Wire`;
- Windows 11, todos os processos na mesma máquina, a 8/12/2026;
- `kill -9`: `Process.destroyForcibly`;
- `kill -STOP`/`kill -CONT`: [suspender.ps1](suspender.ps1) (`NtSuspendProcess`/`NtResumeProcess`).

Cada experiência termina com o `ArquivoCheck`. Os relatórios ficam em
`ensaios-saida/exp-<nome>/` (fora do Git).

Ao vivo, 11(a) foi também feito com três máquinas por Tailscale e o Discord: líder numa, A e B
noutra, C e D numa terceira. Resultado:
- A: `SUSPEITA` +5,1 s, `MORTA` +9,1 s e `REPARACAO` +12,6 s;
- recuperação total com o manifesto v13, `RECUPERADO;1;95;95` e nenhum `DELETE`;
- `/recuperar 1 95` em 283 ms;
- o registo seguinte com LSN 96.

### Resultados por experiência

| Experiência | Resultado medido |
|---|---|
| 11(a) Figura 4 | A `MORTA` +11,9 s; 3 chunks reparados até +12,1 s. O líder terminou antes de `SELAGEM_MS`. Recuperação total: `MANIFESTO-IGNORADO v3 de A (antigo)`, `MANIFESTO-ESCOLHIDO v6`, `RECUPERADO;1;90;90`, `EXCESSO 4/3` e `DELETE` no regresso de A. Perdidos: LSN 91–95 (nunca selados). Duráveis perdidos: 0. Registo seguinte: 91 |
| 11(b) α = 0 / 1 / 2 | Primeiro `SUBREPLICADO` depois de 2 / 3 / 3 rajadas de 400. Volume (soma das réplicas) 1,40 / 1,68 / 1,71 MB. Desvio-padrão 17,9 / 12,1 / 11,3 pp. Com α = 0, B (256 KiB) encheu aos 30 s com A em 15 % |
| 11(c) | Três falhas a meio de `/rajada 300 100` (A, depois B, depois C; cada uma volta 60 s depois de R reposto). `MORTA` em +9,5 / +9,1 / +9,5 s. Primeira `REPARACAO` em +12,6 / +9,6 / +9,5 s. Último `ACK` em +12,7 / +9,9 / +14,9 s. Chunks reparados: 2 / 12 / 26. No regresso, 2 / 12 / 26 cópias removidas por `EXCESSO`. Registos aceites durante cada falha: 119 / 93 / 141. Fim: 36 chunks com R cópias, 900 registos, 0 buracos |
| 11(d) (3 corridas) | `/config r 2`, `4`, `3` convergiram em média em 1,8 / 5,5 / 5,1 s. Com E (10 MB) e mais 200 registos, E recebeu 10 dos 21 chunks novos (47,6 %; 2/7, 3/7 e 5/7). O esperado com 5 réplicas de espaço livre quase igual é 3/5 = 60 %: com 7 chunks por corrida a variação é grande. No fim, todos os chunks com R cópias |
| 11(e) | O líder terminou a meio de `/rajada 300 100` com 171 registos aceites. Recuperação total em 14,6 s: `RECUPERADO;1;162;162`, manifesto v4. Perdidos: 9 (LSN 163–171), todos **nunca selados** (o chunk aberto). Selados sem `DURAVEL`: 0. Duráveis perdidos: 0 |
| 11(e) variante | `manifesto.bin` de D trocado pela cópia v1: `MANIFESTO-IGNORADO v1 de D (antigo)`, `MANIFESTO-ESCOLHIDO v4`, o mesmo resultado (162 registos, 9 perdidos nunca selados) |
| 11(f) | Fase 1 (Épico: processos a correr, `/recuperar` de tudo e 3 minutos): as 6 cópias adulteradas foram retiradas e repostas. 5 por `POSSE_FALHOU` (entre +71 s e +163 s). A sexta (uma das trocadas em C) não foi desafiada nos 3 minutos e caiu no `INVENTARIO` depois da recuperação. Fase 2 (Issue: 6 alterações novas e recuperação total logo a seguir): as 6 detetadas por `COPIA_PERDIDA` +14,9 s e repostas. Duráveis perdidos: 0; no fim 12 chunks com R cópias e 0 diferenças entre catálogo e ficheiros. Noutra corrida, o `/recuperar` leu de B e de C e detetou o byte alterado e um dos trocados por `INTEGRIDADE` em +0,1 s. Em 3 corridas, a fase 1 detetou nos 3 minutos 6, 5 e 2 das 6 alterações (os desafios são sorteados). As restantes foram todas apanhadas pelo `INVENTARIO` na recuperação total, e a fase 2 detetou sempre as 6 |
| `suspeita` | A suspensa 8 s: `VIVA → SUSPEITA` em +5,9 a +6,5 s, `→ VIVA` em +9,8 a +10,1 s, sem `MORTA`. **0 `REPARACAO`, 0 `EXCESSO`** nas 6 corridas com o código final. Antes da regra `POSSE-ADIADA` houve uma corrida com 1 `REPARACAO` (ver nota) |

**Nota sobre `suspeita`.** Numa corrida anterior à regra `POSSE-ADIADA`:
1. um `POSSE?` foi enviado a A quando ainda estava `VIVA`, mas já suspensa (A só fica `SUSPEITA`
   6 s depois do último `HB`);
2. sem resposta em `ACK_TIMEOUT_MS`, deu `POSSE_FALHOU`, a cópia saiu do catálogo e foi "reparada"
   para a própria A, que estava intacta (o `POSSE?` seguinte deu `OK`).

O mesmo viu-se em 11(c) com `kill -9`. Daí a decisão do grupo: um desafio sem resposta de uma
réplica parada por inteiro (já não `VIVA`, ou sem `HB` desde o desafio) regista `POSSE-ADIADA` e
não retira a cópia (secção Reconciliador). Nas 6 corridas seguintes, nenhum desafio calhou a A
durante a suspensão: há 9 pares (réplica, chunk) e cerca de um desafio na janela, ~15–20 % por
corrida. Os três casos estão cobertos por testes (`ReconcilerTest.semRespostaDeReplicaSemHbFicaAdiada`,
`semRespostaDeReplicaSuspeitaFicaAdiada` e `respostaErradaDeReplicaSuspeitaFalhaNaMesma`). Com a
Falha 4, pelo contrário, o reconciliador reparou 3 s depois de A ficar `SUSPEITA`.

### 12 · Falhas injetadas

Cada falha ativa-se com `-Dtpf.falhas=<n>` (líder; a Falha 3 na réplica) e foi corrida sozinha,
com o código correto nas restantes.

| Falha introduzida | Lado onde surgiu | Detetada por `ArquivoCheck`? | O que permitiu concluir |
| --- | --- | --- | --- |
| 1. Reserva de espaço desativada, `/rajada 200 10` (quotas 24 KiB, `MARGEM_BYTES` = 0) | Líder (colocação). Até ao `HB` seguinte, o espaço livre não desconta o que já foi enviado. As réplicas recusaram 7 `STORE` por quota | **Sim**, secção 3: `SOBREPOSICAO DE QUOTAS` nas 4 réplicas, com picos prometidos de 100–200 % da quota. Sem a falha (`falha1-base`, mesmas condições): picos de 50–67 %, 0 recusas | Escolher e reservar têm de ser atómicos. Sem reserva, o líder promete o mesmo espaço a vários chunks e as recusas transformam-se em rondas extra e `SUBREPLICADO`. Com a margem de 64 KiB, a falha não se vê a este volume (seria preciso prometer mais de 8 chunks à mesma réplica entre dois `HB`): a margem esconde o erro, mas não o corrige |
| 2. `chunkId` sobre o texto em claro | Réplicas: recusaram todos os `STORE` (`Conteudo invalido`, 12 recusas), porque verificam SHA-256(bin) = `chunkId`. Líder: 11 `INTEGRIDADE` ao reparar a partir de `selados/` | **Sim**, secção 6: 3 `.bin` cujo nome não é o SHA-256 do conteúdo. Secção 1/2: nenhum chunk `DURAVEL` | O hash tem de ser do texto cifrado, para ser verificável por quem não tem a chave. A falha fecha o sistema de forma segura (nada é guardado), mas o nome passaria a ser uma impressão digital do conteúdo em claro |
| 3. Réplica que envia `ACK` antes de gravar e termina | Réplica D. O líder marcou `DURAVEL` com o `ACK` falso de D e o de B, quando só havia 1 cópia real (o `ACK` de C chegou 11 ms depois) | **Sim**, secção 2: `catalogo diferente da realidade = 1` (o catálogo lista D, mas o ficheiro não existe). A reparação começou quando D ficou `MORTA` (+8,4 s depois do fim do processo) | A durabilidade assenta no que as réplicas afirmam. O `ACK` só pode sair depois do `ATOMIC_MOVE`. Uma réplica que continuasse viva com a cópia em falta seria apanhada por `POSSE_FALHOU` ou pelo `INVENTARIO` |
| 4. Reconciliador que só conta réplicas `VIVA`, A suspensa 10 s | Líder (reconciliador): `SUBREPLICADO` e 2 `REPARACAO` 3 s depois de A ficar `SUSPEITA`, antes de `MORTA`. No regresso, `EXCESSO 4/3` e um `DELETE` | **Não** diretamente: o estado final está correto (R cópias, nada perdido). Vê-se nos eventos (`REPARACAO` durante `SUSPEITA`, `EXCESSO` no regresso) | As `SUSPEITA` têm de contar: senão uma pausa curta gera trabalho que é logo desfeito. Comparar com `suspeita`, onde o reconciliador não reparou por causa da suspensão |
| 5. `recuperarTudo` aceita o primeiro manifesto (ensaio 11(e) com o manifesto antigo) | Líder novo: `MANIFESTO-ESCOLHIDO v1 de D (FALHA 5: o primeiro)`, `RECUPERADO;1;27;27`, registo seguinte com LSN 28 | **Sim**, secção 1: 135 registos **duráveis** perdidos (LSN 28–162, `VIOLACAO`) e o LSN 28 reutilizado. Secção 2: 5 chunks órfãos | É preciso escolher a versão mais alta. A regra do `DELETE` (decisão do grupo) limitou o dano: A, B e C anunciavam v4 > v1 e os seus chunks ficaram (`DELETE-ADIADO`), recuperáveis por um líder correto. D, cujo manifesto era v1, perdeu 4 chunks por `DELETE` |
| 6. `nonce` fixo a zero em todos os chunks | Líder (cifra). Nada falha: `/recuperar` devolveu os 54 registos já selados | **Não** com as 6 secções especificadas. **Sim** com `--cabecalhos`: `NONCE REPETIDO` (1 nonce em 2 chunks) | A cifra autenticada não deteta o seu próprio mau uso, porque decifrar continua a funcionar. Aqui o salt aleatório por chunk dá uma DEK diferente a cada chunk e evita a reutilização do keystream, mas a segurança passa a depender só do salt |

### 13 · Comparação

Métricas (11(a) a 11(d), média das corridas):

| Métrica | Valor |
| --- | --- |
| Tempo de um registo até `DURAVEL` (médio / máximo, s) | 1,21 / 5,08. Por corrida: 11(a) 2,53 / 5,07 (90 registos em 15 s, a selagem é por tempo); 11(b) 0,79 / 1,64 (a selagem é por tamanho); 11(c) 1,47 / 5,07; 11(d) 0,90 / 5,08. Sempre abaixo da janela teórica de 9 s |
| Volume guardado até ao primeiro `SUBREPLICADO`: α = 0 / 1 / 2 (MB, soma das réplicas) | 1,40 / 1,68 / 1,71 |
| Desvio-padrão da ocupação relativa no fim de 11(b): α = 0 / 1 / 2 (pp) | 17,9 / 12,1 / 11,3 |
| Início da reparação após a falha de uma réplica (mínimo / médio / máximo, s) | 9,5 / 10,6 / 12,6 (11(c), três falhas; 11(a): 12,0) |
| Duração da reparação, de `MORTA` ao último `ACK` (s) | 3,2 / 0,8 / 5,4 em 11(c) (2 / 12 / 26 chunks); 0,2 em 11(a) (3 chunks) |
| Convergência após `/config r` (2 / 4 / 3, s) | 1,8 / 5,5 / 5,1 (média de 3 corridas: 2,3 · 1,8 · 1,2 / 5,1 · 5,7 · 5,6 / 5,1 · 5,1 · 5,1) |
| Parte dos chunks novos recebida pela réplica E em 11(d) (%) | 47,6 % (10 de 21 chunks novos: 2/7, 3/7 e 5/7 em 3 corridas; com 5 réplicas de espaço livre quase igual, o esperado é 3/5 = 60 %, e com 7 chunks por corrida a variação é grande) |
| Chunks com número de cópias diferente de R no fim de cada ensaio | 0 em 11(a), 11(c), 11(d), 11(e), 11(e) variante e 11(f). Em 11(b) o ensaio termina de propósito no primeiro `SUBREPLICADO` |
| Ocorrências de texto em claro nas pastas das réplicas | 0 em todas as experiências e falhas |

Cenários de falha (11(c), 11(e), 11(f)):

| Cenário (ensaio) | Escritas aceites durante a falha? | Menor número de cópias de um chunk | Registos perdidos | Quem detetou e quando | Reposição sem intervenção? |
| --- | --- | --- | --- | --- | --- |
| Falha de uma réplica (c) | Sim: 119 / 93 / 141 registos durante cada falha | 2 (R − 1) | 0 | `HeartbeatMonitor`: `MORTA` +9,5 / +9,1 / +9,5 s depois da falha; primeira `REPARACAO` +12,6 / +9,6 / +9,5 s | Sim: R reposto e, no regresso, 2 / 12 / 26 cópias em excesso removidas |
| Perda do disco do líder (e) | Não: com o líder em baixo, e durante a recuperação, as escritas são recusadas (14,6 s desde a queda até `RECUPERADO`) | 3 (as réplicas não foram afetadas) | 9 (LSN 163–171, nunca selados) | O líder novo, no arranque (`master.key` sem `catalogo.txt`) | Sim, depois de voltar a arrancar o líder (o arranque é manual) |
| Manifesto antigo numa réplica (e) | Não (como acima) | 3 | 9 (os mesmos) | `recuperarTudo`, ao fim de `ESPERA_MANIFESTO_MS` (10 s): `MANIFESTO-IGNORADO v1 de D` | Sim: a escolha é automática e D recebe a versão nova na publicação seguinte |
| Byte alterado (f) | Sim | 1 (o mesmo chunk também foi apagado em D) | 0 | Fase 1: `POSSE_FALHOU` +162,5 s (noutra corrida, `INTEGRIDADE` no `/recuperar`, +0,0 s). Fase 2: `COPIA_PERDIDA` +14,9 s (o `INVENTARIO` da réplica só lista ficheiros cujo SHA-256 é o nome) | Sim |
| Chunks trocados (f) | Sim | 1 (um dos chunks trocados também foi apagado em D) | 0 | Fase 1: `POSSE_FALHOU` +97,3 s num. O outro não foi desafiado em 3 min e caiu no `INVENTARIO` depois da recuperação (noutra corrida: `INTEGRIDADE` +0,1 s e `POSSE_FALHOU` +153 s). Fase 2: `COPIA_PERDIDA` +14,9 s | Sim |
| Chunks apagados sem falha do processo (f) | Sim | 1 | 0 | Fase 1: `POSSE_FALHOU` +71,1 / +76,2 / +106,3 s (noutra corrida: +26,6 / +41,6 / +111,9 s). Fase 2: `COPIA_PERDIDA` +14,9 s | Sim |

## Questões de reflexão (Issue #23)

**1. Porque é o catálogo, e não as réplicas, que torna os dados recuperáveis?**
As réplicas guardam blobs cifrados com o hash como nome. Não sabem que LSN estão em cada chunk, a
que chunk pertence cada cópia, quantas cópias devia haver, nem se um chunk é válido ou um resto
apagado. O catálogo liga cada intervalo de LSN ao `chunkId` e às réplicas, e guarda R e o próximo
LSN. Só os chunks não chegariam:
- com a master key ainda se decifrava cada chunk encontrado, mas não se sabia o que **falta**. Um
  chunk de que todas as réplicas perderam a cópia, ou os últimos LSN, desapareciam sem deixar
  rasto;
- não se distinguia um chunk atual de um que devia ter sido apagado;
- não se sabia o R pretendido nem onde retomar a numeração.

O manifesto é o que faz o catálogo sobreviver à perda do disco do líder: em 11(a) e 11(e), o
líder novo não tinha nada além de `master.key` e `replicas.txt`.

**2. Figura 4: o que acontece a c1 quando A regressa com v1? Porque é v1 ignorado?**
A cópia de c1 que A traz é aceite: é o mesmo `chunkId`, e o hash prova que os bytes são os
mesmos. O `INVENTARIO` de A acrescenta-a ao catálogo, c1 fica com 4/3 cópias, e a ronda seguinte
regista `EXCESSO` e envia `DELETE` à réplica com menos espaço livre. O manifesto v1 é ignorado
porque há uma versão autenticada mais alta (v3).

Uma réplica não consegue forjar um manifesto porque não tem a master key: o hash é verificado
antes de decifrar e a tag GCM falha. Também não consegue trocar a versão em claro, porque a versão
vai dentro do texto autenticado e o líder exige que coincidam. O que pode fazer é devolver um
manifesto antigo, e é por isso que ganha o mais alto.

Medido em 11(a): `MANIFESTO-IGNORADO v3 de A (antigo)`, `MANIFESTO-ESCOLHIDO v6`,
`RECUPERADO;1;90;90`, `EXCESSO 4/3` e `REMOVIDO`, e os LSN 91–95 perdidos.

**3. Que informação dá o manifesto v3 a uma réplica que o guarda?**
Quase nenhuma: é texto cifrado com AES-256-GCM, com chave derivada da master key, que as réplicas
não têm. Fica a saber:
- a versão (em claro na mensagem), e portanto quantas vezes o catálogo foi publicado;
- o tamanho do texto cifrado, que dá uma ideia aproximada do número de chunks.

Não fica a saber os LSN, os textos, nem que réplicas guardam cada chunk. Sobre as outras réplicas
também não aprende nada, porque essa lista está dentro do texto cifrado. É o modelo zero-knowledge:
as réplicas guardam e devolvem bytes, mas só o líder os interpreta. O `ArquivoCheck` (secção 5)
confirma 0 ocorrências de texto dos registos nas pastas das réplicas em todas as experiências.

**4. Porque é o `chunkId` calculado sobre o texto cifrado? (Falha 2)**
- A réplica tem de conseguir verificar o que guarda (`STORE`) e o líder o que recebe (`FETCH`,
  hash antes de decifrar) sem a chave. Só o hash do texto cifrado é verificável por quem não pode
  decifrar.
- Um hash do texto em claro seria uma impressão digital do conteúdo. Quem adivinhasse um registo
  podia confirmar a suspeita calculando o hash (ataque de dicionário), e chunks iguais seriam
  reconhecíveis. Isto quebra o zero-knowledge.

Com a Falha 2, todas as réplicas recusaram os `STORE` (`Conteudo invalido`, 12
recusas). Nenhum chunk ficou `DURAVEL` e o líder registou 11 `INTEGRIDADE`. O
`ArquivoCheck` mostrou 3 ficheiros `.bin` cujo nome não é o SHA-256 do conteúdo.

**5. Onde se constrói o `aad`, onde se verifica o hash antes de decifrar e como se escolhe a versão mais alta?**
- `aad`: [ChunkCrypto.java:156](src/main/java/tpf/ChunkCrypto.java#L156) (`buildAad`:
  `"tpf-v1" ‖ keyVersion ‖ salt ‖ nonce`), usado na cifra
  ([linha 82](src/main/java/tpf/ChunkCrypto.java#L82)) e na decifra
  ([linha 113](src/main/java/tpf/ChunkCrypto.java#L113)). A DEK vem do HKDF com
  `info = "tpf-chunk-v1"` (`deriveDek`).
- Hash antes de decifrar: [ChunkCrypto.java:100-104](src/main/java/tpf/ChunkCrypto.java#L100-L104)
  (passo 1 de `open`, antes da versão da chave e da tag). Na recuperação, também
  [Recovery.java:120](src/main/java/tpf/Recovery.java#L120), que regista `INTEGRIDADE` e passa à
  réplica seguinte. Os manifestos usam o mesmo `open` (`Catalogo.abrirManifesto`).
- Versão mais alta: `Recovery.escolherManifesto`
  ([Recovery.java:295](src/main/java/tpf/Recovery.java#L295)) abre cada manifesto, rejeita os que
  não autenticam e fica com o de versão autenticada maior. Os outros são registados como
  `MANIFESTO-IGNORADO`. Com a Falha 5, devolve logo o primeiro que autentica.

**6. Que inconsistência pode ocorrer se o reconciliador ler o catálogo durante um `ACK`?**
Ver a secção Concorrência. Sem proteção, o reconciliador podia:
- ver a cópia antes de o `ACK` estar persistido, ou não a ver por um instante, e reparar um chunk
  que já tem R cópias. O resultado seria um `STORE` inútil, uma cópia a mais e um `DELETE` na
  ronda seguinte (tráfego e escrita em disco desperdiçados);
- remover uma cópia que acabou de chegar.

Foi evitado em dois níveis:
1. as leituras e a confirmação são secções críticas do `Catalogo` e devolvem cópias imutáveis;
2. a decisão sobre cada chunk é tomada dentro do monitor do líder, o mesmo do tratamento do `ACK`,
   e relê o catálogo e os `pendentes`. Um chunk com `STORE` à espera de `ACK` não é reparado nem
   tem o excesso removido.

**7. Porque é que as cópias de réplicas `SUSPEITA` continuam a contar? (Falha 4)**
`SUSPEITA` quer dizer só que faltaram heartbeats durante 6 s: pode ser um reinício, uma pausa do
GC ou uma falha de rede curta. Reparar logo copiava chunks que vão voltar segundos depois, e esse
tráfego tinha de ser desfeito com `DELETE` quando a réplica regressasse.

Medido:
- **sem a falha** (experiência `suspeita`, A suspensa 8 s): A ficou `SUSPEITA` e voltou a `VIVA` em
  ~10 s, sem chegar a `MORTA`. 0 `REPARACAO` e 0 `EXCESSO` em 6 corridas (ver a nota na secção
  Experiências sobre `POSSE-ADIADA`);
- **com a Falha 4** (A suspensa 10 s): `SUBREPLICADO` e 2 `REPARACAO` 3 s depois de A ficar
  `SUSPEITA`, ainda antes de `MORTA`. Quando A voltou, `EXCESSO 4/3` e um `DELETE`: trabalho feito
  e desfeito por uma pausa de 10 s.

O preço de contar as `SUSPEITA` é ficar até `MORTA_MS` com uma cópia a menos em risco, o que é
aceitável porque o chunk continua com R − 1 cópias.

**8. No ensaio 11(e), quantos registos se perderam?**
Perderam-se **9** registos (LSN 163–171) dos 171 aceites. O `ArquivoCheck` classifica-os todos
como **nunca selados**, com 0 selados sem `DURAVEL` e 0 duráveis perdidos, e coincidem com o chunk
aberto:
- os 6 chunks selados cobriam os LSN 1–162 (27 registos cada);
- os 9 registos seguintes ainda estavam no chunk aberto quando o líder caiu;
- não havia nenhum chunk à espera de `ACK`, porque localmente os `ACK` chegam em ~30 ms.

A janela de durabilidade é *t* + `SELAGEM_MS` + `ACK_TIMEOUT_MS` = *t* + 9 s. A 10 registos/s
podiam perder-se até ~90 registos, mas o chunk fecha por tamanho a cada ~2,7 s (27 registos), por
isso na prática perde-se no máximo um chunk aberto. Em 11(a), com 5 registos e o líder a cair antes
de `SELAGEM_MS`, perderam-se exatamente esses 5 (LSN 91–95). O tempo medido de um registo até
`DURAVEL` foi 1,37 s em média e 4,22 s no máximo nesta corrida.

O LSN 163 foi reutilizado pelo líder novo para outro registo. Isto é aceitável, porque o registo
antigo nunca foi confirmado como durável, mas mostra que um LSN só identifica um registo depois de
`DURAVEL`.

**9. Porque é que os desafios de posse são pré-calculados e não podem ser reutilizados?**
- O líder tem de saber a resposta certa sem guardar nem pedir o chunk. Calcula-a na selagem,
  quando tem os bytes, e guarda só `(início, comprimento, nonce, esperado)`.
- Os desafios não podem ser reutilizados porque a réplica vê o pedido e a resposta. Uma réplica
  maliciosa podia guardar `(nonce, intervalo) → resposta` e apagar os dados. Se o mesmo desafio
  voltasse, respondia certo sem ter os bytes.
- O nonce novo obriga a ter os bytes no momento. Uma réplica que guarde só o hash do chunk não
  consegue calcular `SHA-256(nonce ‖ bytes)`.
- Por isso cada desafio é consumido e gravado em `desafios.txt` antes de ser enviado: um líder que
  morra a meio não o reenvia.
- Os desafios esgotam-se (8 por chunk) e o líder gera mais a partir de `selados/`.

**10. Que problema surge ao substituir o líder por um conjunto de candidatos com a master key?**
- **Segurança.** A master key passa a existir em várias máquinas, e basta comprometer uma para
  decifrar tudo. O conjunto é tão seguro como o candidato mais fraco.
- **Coordenação.** É preciso eleição (Bully, anel, Raft) e garantir um único líder de cada vez.
  Com uma partição de rede, dois líderes podiam:
  - atribuir o mesmo LSN a registos diferentes;
  - publicar manifestos diferentes com a mesma versão, e as réplicas aceitariam o primeiro;
  - mandar `DELETE` dos chunks um do outro, como chunks desconhecidos.
- **O que seria preciso:**
  - um termo/época dentro da versão do manifesto e nos pedidos (fencing), e as réplicas a
    rejeitarem épocas antigas;
  - o `registos.log` replicado entre candidatos antes de responder ao utilizador, senão a janela
    de durabilidade continua a perder registos;
  - partilhar a chave de forma mais segura, por exemplo com partilha de segredo (*k* de *n*) ou um
    HSM, em vez de uma cópia inteira em cada candidato.

## Comparação e reflexão crítica (Épico 2, secção 14)

**Colocação (11(b)).**
- **α = 0.** Todas as réplicas elegíveis têm o mesmo peso e recebem, em média, o mesmo número de
  chunks em bytes absolutos, por isso a mais pequena enche primeiro. B (256 KiB) chegou ao limite
  (70,4 %, quota − `MARGEM_BYTES`) aos 30 s, quando A (1 MiB) estava em 15 %.
- **α = 1.** O peso é proporcional ao espaço livre, por isso cada réplica recebe chunks em
  proporção à capacidade que lhe resta, o que tende a igualar a ocupação relativa.
- **Resultados.** Desvio-padrão de 17,9 → 12,1 → 11,3 pp e volume até ao primeiro `SUBREPLICADO`
  de 1,40 → 1,68 → 1,71 MB para α = 0 / 1 / 2.
- **Porque o α ajuda tão pouco.** Com N = 4 e R = 3, cada chunk vai para 3 das 4 réplicas e
  nenhuma recebe duas cópias do mesmo chunk. A tem 40 % da capacidade total, mas pode receber no
  máximo 1/3 das cópias: a colocação só escolhe qual das quatro **fica de fora**. Em todos os α, o
  primeiro `SUBREPLICADO` surgiu quando B e C (512 KiB) deixaram de ter espaço para chunk +
  margem.
- **α = 2.** Acentua a preferência pelo espaço livre, mas aqui o ganho foi marginal (0,7 pp) pela
  mesma razão.
- **Outro critério.** Seria razoável usar a fiabilidade ou a latência (atraso dos heartbeats,
  falhas recentes) e o domínio de falha (não pôr duas cópias na mesma máquina). Com Rendezvous
  pesado, a probabilidade de escolha é proporcional ao peso. Basta multiplicar:
  `peso = livre^α · fiabilidade^β`, e a proporcionalidade mantém-se em relação ao novo peso. O
  domínio de falha entra melhor como restrição (excluir candidatos) do que como peso.

**Fator de replicação (11(c), 11(d)).**
- **Janela de reparação.** Uma réplica que falha em *t*f mandou o último `HB` em
  ]*t*f − 2 s, *t*f]. Fica `MORTA` `MORTA_MS` = 10 s depois, mas o estado só é avaliado a cada
  `PERIODO_HB_MS` = 2 s. Logo, `MORTA` entre *t*f + 8 s e *t*f + 12 s, e a reparação na ronda
  seguinte, até `RECONCILIACAO_MS` = 5 s depois: entre *t*f + 8 s e *t*f + 17 s.
- **Medido.** `MORTA` em +9,1 a +9,5 s e primeira reparação em +12,6 / +9,6 / +9,5 s nas três
  falhas de 11(c), e +12,0 s em 11(a), dentro da janela. Repor R depois de `MORTA` levou
  3,2 / 0,8 / 5,4 s, conforme o número de chunks a reparar (2 / 12 / 26 chunks) e o instante da
  ronda seguinte. Com `REPARACOES_POR_RONDA` = 20, os 26 chunks da
  terceira falha precisaram de duas rondas.
- **Reinícios curtos.** Uma réplica que volta antes de `MORTA_MS` não gera tráfego, porque as
  `SUSPEITA` contam. Uma que volta depois gera tráfego a dobrar: a reparação e, no regresso, os
  `DELETE` do excesso (2 / 12 / 26 em 11(c)).
- **Compromisso.** Aumentar `MORTA_MS` reduz as reparações inúteis, mas alarga o tempo com R − 1
  cópias. Diminuir `RECONCILIACAO_MS` encurta a janela à custa de mais rondas.
- **11(d).** `/config r` convergiu em média em 1,8 / 5,5 / 5,1 s (r = 2 / 4 / 3), cerca de uma ronda: baixar R só exige `DELETE`, subir exige `STORE` e `ACK`.
- **Probabilidade de perda.** Um chunk só se perde se todas as R réplicas falharem na mesma
  janela. Com falhas independentes de probabilidade *p*, perde-se com *p*² para R = 2 e *p*³ para
  R = 3. Para *p* = 0,01: 10⁻⁴ contra 10⁻⁶. Para *p* = 0,1: 1 % contra 0,1 %.

**Zero-knowledge (11(f), Falha 6).**
- **O que a cifra protege.** O AES-256-GCM protege a confidencialidade e a integridade do conteúdo
  (registos, catálogo no manifesto) e autentica o `aad` (versão da chave, salt, nonce).
- **O que não protege:**
  - a disponibilidade: uma réplica pode apagar ou estragar bytes, e isso é detetado mas não
    evitado;
  - a repetição de um manifesto antigo, que se resolve com a versão mais alta;
  - os metadados que chegam às réplicas: tamanho dos chunks (arredondado a 4096 pelo padding),
    número de chunks, versão do manifesto, momento das escritas e padrão de `FETCH`/`POSSE?`.
- **Sem `wss://`, quem observa a rede vê ainda:**
  - os tokens de registo, e pode registar-se no lugar da réplica;
  - todos os `chunkId` e a colocação (que réplica guarda o quê);
  - as quotas e os usos dos `HB`.
  Não vê texto em claro, porque o conteúdo continua cifrado.
- **Porque o `ArquivoCheck` normal não detetou o nonce fixo.** As 6 secções olham para conteúdo,
  nomes, cópias e texto em claro. O nonce está nos `.hdr`, e só comparando cabeçalhos de chunks
  diferentes se vê. A opção `--cabecalhos` acrescentada pelo grupo deteta-o
  (`NONCE REPETIDO`: 1 nonce em 2 chunks).
- **Dois chunks com a mesma chave e o mesmo nonce.** O GCM é CTR por baixo: o mesmo keystream dá
  C1 ⊕ C2 = P1 ⊕ P2. O padding de zeros revela diretamente o keystream nessa zona. A chave de
  autenticação GHASH pode ser recuperada, o que permite forjar tags.
- **Neste desenho o dano é contido.** A DEK de cada chunk deriva de um salt aleatório (HKDF), por
  isso o mesmo nonce com DEKs diferentes não repete o keystream. O nonce fixo só seria grave se o
  salt também se repetisse. Continua errado, porque a garantia passa a depender de uma única
  aleatoriedade.

**Catálogo e manifesto (11(e)).**
- **Porque o catálogo é tão crítico como a master key.** Sem a chave nada se decifra. Sem o
  catálogo não se sabe o que existe, o que falta, o R nem onde retomar o LSN.
- **A Falha 5 mostra-o.** Com o manifesto antigo (v1), o `ArquivoCheck` acusou 135 registos
  duráveis perdidos (LSN 28–162) e o LSN 28 reutilizado para outro registo, o que é pior do que
  perder. Os bytes continuavam nas réplicas: a regra do `DELETE` adiou o apagamento em A, B e C,
  que anunciavam v4 > v1, e ficaram 5 chunks órfãos. D, cujo manifesto era v1, recebeu `DELETE`
  de 4 chunks.
- **Registos perdidos em 11(e).** Perderam-se 9 registos (LSN 163–171), todos **nunca selados**:
  estavam no chunk aberto. Selados sem `DURAVEL`: 0. Com `/rajada 300 100` (10 registos/s) e
  chunks de ~27 registos, o chunk fecha por tamanho antes de `SELAGEM_MS`. Por isso perde-se no
  máximo um chunk aberto, abaixo dos 9 s × 10/s = 90 da janela teórica.
- **Manifesto só em R réplicas.** A recuperação dependeria dessas R estarem ligadas no arranque do
  líder novo. Se não estivessem, não havia manifesto: o líder esperava pela maioria e acabava a
  aceitar um catálogo vazio, e as cópias das outras réplicas pareceriam desconhecidas. Enviá-lo a
  todas custa pouco (alguns KB por réplica) e maximiza a probabilidade de a versão mais recente
  sobreviver.

**Integridade e réplicas maliciosas (11(f)).**
- **Hash na leitura.** Deteta no momento em que se lê: +0,0 s para os chunks lidos pelo
  `/recuperar` (na primeira corrida, o byte alterado em B e um dos chunks trocados em C, por `INTEGRIDADE` em +0,0 e +0,1 s). Mas só vê o que é lido, e cada verificação transfere o chunk
  inteiro.
- **Desafio de posse.** Corre em fundo e custa pouco: 1 KiB lido na réplica e uma mensagem curta.
  O custo para o líder está na selagem (calcular 8 desafios e guardar `desafios.txt`). É lento a
  cobrir tudo: um desafio por ronda (5 s) sobre um par (réplica, chunk) ao acaso. Medido:
  na fase 1, entre +71 s e +163 s. Um dos chunks trocados não foi desafiado nos 3 minutos: há 36 pares (réplica, chunk) e um desafio a cada 5 s, ou seja, em média 180 s até sair um par concreto. Foi apanhado pelo terceiro mecanismo, o `INVENTARIO`: a réplica só lista ficheiros cujo SHA-256 coincide com o nome, por isso na fase 2 as 6 alterações deram `COPIA_PERDIDA` 14,9 s depois do arranque do líder novo.
- **Porque os desafios se esgotam.** Cada um só pode ser usado uma vez, porque a réplica vê a
  resposta. São 8 por chunk, e o líder gera mais a partir de `selados/`.
- **Uma réplica que guarde só o hash não passa.** A resposta é `SHA-256(nonce ‖ bytes[intervalo])`,
  com nonce novo e intervalo aleatório, e exige os bytes.

**O líder único.**
- **Porque as leituras dependem do líder.** Só o líder tem a master key (decifrar e verificar a
  tag) e o catálogo (que chunk tem que LSN e onde está). As réplicas não falam com os clientes nem
  conseguem verificar a autenticidade.
- **Mecanismo para o substituir.** Eleição de líder (Bully ou anel, das fichas anteriores), com
  heartbeats entre candidatos e o registo replicado antes de responder.
- **O problema de partilhar a master key:**
  - aumenta a superfície de ataque (basta comprometer um candidato);
  - com uma partição, dois líderes podem atribuir os mesmos LSN, publicar manifestos diferentes
    com a mesma versão e apagar os chunks um do outro.
  - Seria preciso uma época dentro da versão (fencing) e, para a chave, partilha de segredo
    *k*-de-*n* ou um HSM.

**Limites (códigos de apagamento).**
- Com *k* fragmentos de dados e *m* de paridade, guarda-se (*k* + *m*)/*k* vezes o volume. Por
  exemplo, *k* = 4, *m* = 2 dá 1,5× em vez de 3×, e tolera *m* = 2 perdas, tantas como R = 3.
- A reparação fica mais cara: para reconstruir um fragmento é preciso ler *k* fragmentos de *k*
  réplicas diferentes (tráfego *k* vezes maior) e fazer contas, em vez de copiar um chunk de uma
  réplica.
- Também complica os desafios de posse e a colocação: *k* + *m* réplicas distintas por chunk.
- Está explicitamente fora do âmbito deste trabalho.

## Limites

- **Líder único.** Enquanto o líder está em baixo não há escritas nem leituras, e a janela de
  durabilidade (até ~9 s) perde-se com o disco do líder.
- **Transporte sem TLS** (`ws://`). Quem observa a rede vê os tokens de registo, os nomes dos
  chunks, os tamanhos e o padrão de acessos. Os dados continuam cifrados.
- **`POSSE-ADIADA`.** Uma réplica maliciosa podia deixar de mandar `HB` durante ~4 s sempre que
  recebe um `POSSE?` e escapar aos desafios. Continua a ser apanhada pelo hash na leitura. Correção
  possível: à terceira `POSSE-ADIADA` seguida, tratar como falha.
- **Ordem por heartbeats** na recuperação: não vê o caminho dos dados (secção Recuperação
  parcial).
- **Colocação com N pequeno.** Com 4 réplicas e R = 3, cada chunk vai para 3 das 4, e o α quase
  não consegue igualar a ocupação (11(b)).
- **Experiências locais.** As falhas foram processos terminados ou suspensos, e ficheiros
  alterados. Não cobrem falhas de energia a meio de um `fsync`, discos que mentem nem partições de
  rede prolongadas. No Windows não se faz fsync da pasta depois de renomear: é o journal do NTFS
  que torna a renomeação persistente.
