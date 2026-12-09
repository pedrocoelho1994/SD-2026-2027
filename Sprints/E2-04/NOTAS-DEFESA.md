# E2-04 · Notas de defesa (registo de trabalho)

Registo do que foi feito em cada etapa, das decisões tomadas e do porquê.
As decisões das partes avaliadas são do Tiago; aqui fica escrito o raciocínio dele.

## Sprint goal

> Passar de um sistema que **guarda** R = 3 cópias de cada chunk para um sistema que
> **mantém** essas cópias ao longo do tempo e **recupera** os dados a partir das réplicas,
> mesmo que o disco do líder se perca, sem que as réplicas alguma vez vejam texto em claro.

Na Issue #23, isto divide-se em três partes:

1. **Manutenção (`Reconciler`)**: uma ronda periódica que
   - repõe as cópias perdidas quando uma réplica morre;
   - remove as cópias em excesso quando uma réplica regressa;
   - verifica por desafios de posse que as réplicas guardam mesmo os bytes;
   - publica o **manifesto**, uma cópia cifrada e versionada do catálogo.
2. **Recuperação parcial (`/recuperar <de> <ate>`)**: com o líder a funcionar, lê um intervalo
   de LSN pedindo os chunks às réplicas, verificando o hash e decifrando.
3. **Recuperação total (`recuperarTudo()`)**: um líder novo, só com `master.key` e `replicas.txt`,
   reconstrói `catalogo.txt` e `registos.log` a partir dos manifestos e inventários das réplicas.

Fecha com a ferramenta `ArquivoCheck`, os ensaios 11(a)–11(f), as falhas injetadas 1–6 e as
tabelas da secção 13 do README.

**Fora do âmbito:** eleição ou replicação do líder, códigos de apagamento, rotação da master key,
comunicação entre réplicas, deduplicação, sistemas de armazenamento distribuído existentes.

## Etapa 0 · Preparação (02/12/2026)

- Branch `Sprint-E2-04` criado a partir do `master` (igual ao `origin/master`).
- `Sprints/E2-04` criada como cópia da E2-03 (34 ficheiros), para partir do código já funcional.
- O Maven não está instalado nesta máquina; o código foi verificado com `javac`.
  Para correr os testes com `mvn test`, é preciso instalar o Maven.

## Etapa 1 · Parâmetros (`Wire`)

Acrescentadas em `Wire` (líder e réplica, ficheiros iguais), configuráveis com `-Dtpf.*`:

| Constante | Valor | Propriedade |
|---|---|---|
| `RECONCILIACAO_MS` | 5000 | `tpf.reconciliacao` |
| `ESPERA_MANIFESTO_MS` | 10000 | `tpf.esperaManifesto` |
| `REPARACOES_POR_RONDA` | 20 | `tpf.reparacoes` |
| `DESAFIOS_POR_CHUNK` | 8 | — |
| `DESAFIO_BYTES` | 1024 | — |

**Decisão do grupo:** `MANIFESTO_MS` = 30000 ms (30 s), propriedade `tpf.manifesto`.
Justificação (do grupo):

- Com este período, o reconciliador publica pelo menos duas versões do manifesto numa falha
  de 62 s (Figura 4, ensaio 11(a)). Isso permite observar a regra de substituição apenas por
  versão superior: A regressa com v1 e é ignorada.
- 30 s é múltiplo de `RECONCILIACAO_MS` (6 rondas de 5 s). A publicação acontece dentro da
  `ronda()`, por isso um valor abaixo de 5 s não teria efeito prático.
- Evita o tráfego de um período de 5 s (catálogo inteiro cifrado, enviado a todas as réplicas
  e gravado em disco em cada ronda) sem ganho para as experiências.
- As alterações ao catálogo já disparam uma publicação imediata. O período serve sobretudo para
  pôr em dia uma réplica que estava em baixo ou acabou de entrar: fica no máximo ~30 s com uma
  versão antiga.

## Etapa 2 · Mensagens novas (`Wire`)

Cada mensagem é um `record` dentro de `Wire`, com `encode()` e `decode(String)`:
`Fetch`, `Data`, `Delete`, `Manifesto`, `PedidoManifesto` (`MANIFESTO?`),
`PedidoInventario` (`INVENTARIO?`), `Inventario`, `PedidoPosse` (`POSSE?`), `Posse`.

- Bytes (salt, nonce, dados) em Base64; o hash da `POSSE` em hexadecimal, como no `ACK` da E2-03.
- `decode` valida o tipo e o número de campos e lança `IllegalArgumentException` se o formato for inválido.
- O `INVENTARIO` espontâneo (após cada ligação) leva `<pedido>` = `-` (`Wire.PEDIDO_ESPONTANEO`).
- Teste de ida e volta: `src/test/java/tpf/WireMensagensTest.java`.

**Nota:** estas mensagens são o conteúdo útil. A réplica continua a enviá-las dentro de
`PUB;tpf-lider;<mensagem>`, e o líder envia-as com `publish(topico, mensagem)`, como na E2-03.

## Etapa 3 · Réplica (`ReplicaService`)

**Decisão do Tiago (manifesto):** a versão fica **dentro** do `manifesto.bin`, junto com o
conteúdo, e o ficheiro é escrito de forma atómica (temporário + `force` + `ATOMIC_MOVE`).
Assim, versão e conteúdo mudam sempre juntos: não há nenhum instante em que um ficheiro de
versão diga uma coisa e o manifesto outra, mesmo que a réplica morra a meio.

- Na prática, o `manifesto.bin` guarda a mensagem `MANIFESTO;<versao>;...` completa (UTF-8).
  No arranque, a réplica lê a versão desse ficheiro (0 se não existir).
- Só aceita um manifesto com `versao` **estritamente superior** à guardada; caso contrário
  regista `MANIFESTO <v> IGNORADO`.
- A versão guardada vai no `HB`: `HB;<id>;<usados>;<quota>;<versaoManifesto>`.
- `MANIFESTO?` responde com o conteúdo do ficheiro tal como está (a réplica não o abre).

Tratadores novos (seguem a Issue à letra):

| Pedido | O que a réplica faz |
|---|---|
| `FETCH` | Lê `.bin` e `.hdr` e responde `DATA`. Não verifica nada. Se não existir, não responde. |
| `DELETE` | Apaga `.bin` e `.hdr`, recalcula `usados`, regista `REMOVIDO`. |
| `INVENTARIO?` | Responde `INVENTARIO` com os chunks presentes (e o `pedido`). |
| `POSSE?` | Responde `SHA-256(nonce ‖ bytes[inicio, inicio+comprimento[)` em hexadecimal. |

- O `INVENTARIO` espontâneo após cada ligação passou ao formato novo, com `pedido` = `-`.
- Todos os acessos a ficheiros estão dentro de `lockDados`, como o `STORE` da E2-03.
- As mensagens chegam numa só thread (o listener do WebSocket); o `HB` corre no scheduler e
  lê `usados` e `versaoManifesto` sob o mesmo `lockDados`.

Escolhas pequenas (a confirmar pelo grupo):
- O `manifesto.bin` **não conta** para `usados`/quota: só contam os ficheiros `<sha256>.bin`.
- `POSSE?` de um chunk inexistente ou com intervalo fora do ficheiro: a réplica **não responde**,
  e o líder trata a falta de resposta como `POSSE_FALHOU`.

Ajuste no líder: o `HB` com 5 campos passou a ser aceite (antes só 4), senão as réplicas
novas pareceriam mortas. Guardar a versão do manifesto no `Registry` fica para o Objetivo 8
(`/estado`).

**A ter em conta mais à frente:** a resposta `MANIFESTO` da réplica não tem o campo `<replica>`.
O líder vai ter de usar o id autenticado da ligação para saber de quem veio.

## Etapa 4 · Catálogo e manifesto (`Catalogo`)

**Decisão do Tiago (formato do manifesto):** reaproveitar as linhas do `catalogo.txt`
(`chunkId;lsnDe;lsnAte;tamanho;replicas;estado`) e acrescentar um cabeçalho, em vez de inventar
um formato novo. Porquê: o formato do catálogo já está testado em disco, e usar a mesma
serialização evita ter dois parsers que é preciso manter em sincronia.

**Decisão do Tiago (cabeçalho):** versão, próximo LSN, número de linhas e R, todos **dentro dos
dados autenticados**.

- *Porquê a versão lá dentro:* a mensagem `MANIFESTO;<versao>;...` leva a versão em claro, e o `aad`
  do GCM (`"tpf-v1" ‖ keyVersion ‖ salt ‖ nonce`) não a inclui. Uma réplica podia trocar a versão
  de um manifesto v1 para 99 e a tag continuava válida. Como a regra é "aceitar a versão mais alta
  que autentica", o líder escolheria o manifesto antigo. Com a versão no texto cifrado, o líder
  compara as duas versões e rejeita a mensagem se forem diferentes.
- *Porquê o R:* o `catalogo.txt` não guarda R, e a recuperação só usa `master.key` e `replicas.txt`.
  Sem R no manifesto, o líder recuperado arrancava com o valor por omissão, e não com o 4 de um
  `/config r 4` anterior. Daí duas regras:
  1. R é estado do catálogo: `/config r` marca o catálogo como alterado e provoca um manifesto novo.
  2. Na recuperação ganha o R do manifesto autenticado. Se a configuração local for diferente,
     regista-se um aviso.
- *Porquê o número de linhas e o próximo LSN:* permitem detetar um manifesto truncado ou incoerente.

**Implementação** (`Catalogo`):

```
TPF-CATALOGO;1;<versao>;<R>;<proximoLsn>;<nLinhas>
<chunkId>;<lsnDe>;<lsnAte>;<tamanho>;<replicas>;<estado>      ← linhas iguais às do catalogo.txt
...
```

- O texto é cifrado com `ChunkCrypto.seal`, com o mesmo HKDF, AES-256-GCM e `aad` dos chunks. O
  `chunkId` do manifesto é o SHA-256 do texto cifrado.
- **Um só parser:** `persistir()` e `paraManifesto()` usam o mesmo `linhasCatalogo()`, e `carregar()`
  e `deManifesto()` usam o mesmo `lerLinhas()`. O `catalogo.txt` fica exatamente no formato da E2-03,
  e o teste `CatalogoPersistenciaTest` não muda.
- `paraManifesto()` incrementa a versão e serializa **sob o mesmo lock**, por isso a versão
  corresponde sempre ao conteúdo. Devolve `Serializado(versao, texto)`.
- `selarManifesto(masterKey)` serializa, cifra e devolve logo o `Wire.Manifesto`.
- `abrirManifesto(m, masterKey)` (estático, para a recuperação total) faz isto por esta ordem:
  1. **hash** (`chunkId`), dentro de `ChunkCrypto.open`, antes de decifrar;
  2. versão da chave e tag GCM;
  3. cabeçalho e linhas;
  4. versão em claro = versão autenticada (se não for, `SecurityException`).
- `deManifesto(texto)` valida tudo **antes** de mexer no estado. Fica com a versão recuperada, por
  isso o manifesto seguinte é superior e as réplicas aceitam-no.
- `proximoLsn` = último `lsnFinal` + 1. É o "LSN seguinte ao último recuperado". Os registos ainda
  não selados não estão em nenhum chunk e perdem-se (LSN 91–95 do ensaio 11(a)).
- Métodos para o reconciliador:
  - `adicionarReplica` e `removerReplica(chunkId, replica)`;
  - `chunksEntre`;
  - `copiasNaoMortas(chunkId, registry)`, em que VIVA e SUSPEITA contam;
  - `definirFatorReplicacao(r)` e `alteradoDesdeManifesto()`.
- **Concorrência:** `copiasNaoMortas` não é `synchronized`. Tira uma cópia das réplicas sob o lock do
  catálogo e só depois consulta o `Registry`. Nunca segura os dois locks ao mesmo tempo, o que evita
  deadlock.
- Teste: `CatalogoManifestoTest`, com 6 casos:
  - ida e volta;
  - versão em claro 1→99 rejeitada;
  - texto cifrado alterado (falha o hash);
  - chave errada (falha a tag);
  - linha cortada;
  - `/config r` gera um manifesto com o R novo.
  Verificado com um programa equivalente (sem Maven): 12/12 OK.

**Para a pergunta de reflexão 3:** o manifesto não revela nada do conteúdo. O que se vê em claro é
a versão, e o tamanho do texto cifrado dá uma ideia aproximada do número de chunks.

### Persistência da versão e do R no líder

**Problema:** a versão e o R estavam só em memória. Se o líder reiniciasse com as réplicas em v7:
- voltava a publicar a partir de v1, e todas essas publicações eram rejeitadas, porque só se
  aceita uma versão superior à guardada. Seriam cerca de 7 × 30 s ≈ 3,5 min sem manifesto novo;
- voltava ao R por omissão. Pior: depois de um `/config r 4`, os estados gravados no catálogo
  deixavam de bater certo com R = 3, o `carregar()` dava "Estado inconsistente" e o líder não
  arrancava.

**Decisões do Tiago:**
1. **Cabeçalho também no `catalogo.txt`**, igual ao do manifesto. Versão, R e linhas são o mesmo
   estado e devem mudar numa única escrita atómica.
2. **Gravar antes de enviar**, sempre, com **escrita durável**: temporário, fsync, renomear e
   fsync à pasta. A regra é: *um número de versão nunca pode ficar associado a dois conteúdos
   diferentes*. Gravar antes de enviar garante-o.
3. **Guardar também os bytes exatos do último manifesto publicado.** No arranque reenvia-se
   exatamente o que as réplicas já receberam, sem ter de voltar a gerar o conteúdo.

**Implementação:**
- Formato comum: `TPF-CATALOGO;1;<versao>;<R>;<proximoLsn>;<nLinhas>`, seguido das linhas. O texto
  em claro do manifesto **é** o `catalogo.txt` cifrado: um só `serializar(versao)` e um só
  `lerCatalogo(...)`.
- No `catalogo.txt`, `<versao>` é a última versão atribuída (0 = nunca publicado). No manifesto,
  é a versão desse manifesto.
- `selarManifesto(masterKey)`, sob o lock do catálogo:
  1. incrementa a versão e serializa;
  2. cifra;
  3. grava `manifesto.bin` (a mensagem `MANIFESTO` completa) de forma durável;
  4. regrava `catalogo.txt` com a versão nova no cabeçalho;
  5. só então devolve a mensagem para o reconciliador enviar.
- Se o líder morrer:
  - **antes do passo 3**, a versão nunca saiu do processo;
  - **entre 3 e 4**, o arranque usa `max(versão do catalogo.txt, versão do manifesto.bin)`, por isso
    a versão já usada nunca é reutilizada;
  - **depois de 4**, `ultimoManifesto()` devolve os bytes exatos para reenviar.
- Se a gravação falhar, a versão fica "gasta" (fica um buraco na numeração, o que não faz mal) e o
  catálogo volta a contar como alterado, para a próxima ronda tentar de novo.
- `gravarDuravel(destino, bytes)`: temporário na mesma pasta, `FileChannel.force(true)`,
  `ATOMIC_MOVE` e `force` da pasta. **No Windows não se consegue abrir uma pasta para fsync.** Esse
  passo é ignorado, e aí é o journal do NTFS que torna a renomeação persistente. (É uma pergunta
  provável na defesa.)
- No arranque, o R do `catalogo.txt` ganha ao `-Dtpf.R`. O `LeaderBot` regista
  `AVISO;R guardado no catalogo (x) difere de -Dtpf.R (y); usado o guardado`. É a mesma regra da
  recuperação total: o estado autenticado/persistido ganha à configuração local.
- O `LeaderBot` regista os chunks novos com `catalogo.fatorReplicacao()` em vez de `Wire.R`.
- **Compatibilidade:** um `catalogo.txt` da E2-03, sem cabeçalho, continua a abrir (versão 0,
  R = `Wire.R`) e é reescrito com cabeçalho na primeira alteração.
- O `catalogo.txt` passa a usar sempre `\n` (antes, `Files.write` usava `\r\n` no Windows).

**Testes:**
- `CatalogoManifestoTest`, com mais 3 casos:
  - o reinício mantém a versão e o R, e reenvia os mesmos bytes;
  - morte entre `manifesto.bin` e `catalogo.txt` não reutiliza a versão;
  - um catálogo da E2-03 sem cabeçalho continua a abrir.
- `CatalogoPersistenciaTest`: 3 asserts ajustados ao cabeçalho.

**Verificação (sem Maven):**
- Criei no scratchpad uma versão mínima da API JUnit (`@Test`, `@TempDir`, `Assertions`, ...) e
  um runner por reflexão.
- O Java-WebSocket 1.5.7, dependência do `pom.xml`, foi descarregado do Maven Central e o SHA-1
  conferido.
- Resultado: **todos os 150 testes do líder passam**. O `TokenExpiracaoTest` corre com
  `-Dtpf.TOKEN_VALIDADE_MS`, como no `pom.xml`.
- O líder completo compila.

## Etapa 5 · Reconciliador (`Reconciler`)

### Concorrência entre a ronda e os ACK

**Cenário analisado pelo Tiago:** um chunk tem 2 de 3 cópias. A ronda 1 envia `STORE` a D. A
ronda 2 corre 5 s depois, antes do `ACK` de D.

- A ronda 2 vê 2 cópias, porque só contam as réplicas que já confirmaram com `ACK`. Repara de novo
  para outra réplica E. Quando os dois `ACK` chegam, o chunk fica com 4 cópias e o
  `removerExcesso()` apaga uma. Funciona, mas gasta um `STORE` e um `DELETE` desnecessários.
- Regras do Tiago:
  - contam-se **réplicas distintas**, e cada réplica aparece no máximo uma vez por chunk;
  - o `removerExcesso()` apaga **por identificador de réplica**, nunca por posição numa lista.
- **Já garantido pelo código da E2-03:**
  - `replicasConfirmadas` é um `Set<String>`, e `confirmar()` devolve `false` se a réplica já lá
    estiver. Uma réplica nunca conta duas vezes;
  - o `DELETE` é dirigido ao tópico `tpf-r-<id>` e o catálogo retira a cópia com
    `removerReplica(chunkId, id)`. É sempre por identificador.
- **Reparações em curso** (`/estado`) = tamanho do mapa `pendentes` (em memória), e **não** um
  estado "em reparação" no `catalogo.txt`. Assim, não se põe estado transitório no disco. Depois de
  um reinício o mapa fica vazio e a ronda seguinte recalcula tudo.
- O Tiago identificou um risco: um `ACK` que chega **depois** de `ACK_TIMEOUT_MS`. A cópia existe,
  mas o catálogo não a conhece. É preciso decidir se um `ACK` tardio é aceite ou ignorado.

Opções propostas pelo Tiago para haver "um único dono do estado":
1. um lock único que protege o catálogo e os `pendentes`. A ronda decide e marca as reparações
   como pendentes dentro do lock;
2. uma fila de eventos consumida por uma única thread (o `ACK` e o timeout passam a ser mensagens).

**Decisão do Tiago: opção 1, sem segurar o monitor a ronda inteira.**
- A ronda percorre o catálogo **fora do lock**, numa cópia (`catalogo.listar()`), e chama a
  decisão de cada chunk candidato separadamente.
- Como `distribuirChunk` começa por `if (pendentes.containsKey(chunkId)) return;`, uma decisão
  tomada a partir de uma cópia antiga continua segura.
- O monitor fica preso só durante a decisão de **um** chunk. Os `ACK` e `HB` intercalam-se entre
  chunks.

Pontos que o Tiago pediu para verificar, com o que se confirmou no código:
1. **Envio de rede dentro do `synchronized`?** Não bloqueia. `PubSubHub.publish` chama `conn.send`
   do Java-WebSocket, que só põe a frame numa fila. A escrita no socket é feita pela thread do
   selector do servidor.
   - O hub chama o líder **fora** do seu próprio lock (`tratarPub`).
   - A ordem dos locks é sempre `LeaderBot → Catalogo / Registry / PubSubHub`, nunca a inversa.
     Por isso não há deadlock.
2. **Atraso dos `HB` contra `MORTA_MS`** (10 s): cada decisão de reparação mede quanto tempo
   segurou o monitor (`maxDecisaoNs`). O pior caso vai aparecer no `/estado` e é medido nos
   ensaios. Esperam-se milissegundos: leitura do `.bin`, Base64 e `reserveAndChoose` em memória.

**Decisão do Tiago: ACK tardio é ignorado.** Fica como na E2-03: `ACK-REJEITADO`.
- *Porquê:* sem um identificador de pedido no `STORE`/`ACK`, o líder não sabe a que `STORE`
  responde um `ACK` tardio. Pode ser de um `STORE` anterior a um `DELETE`, e confirmaria uma cópia
  que já não existe. Se o aceitasse, perdia também a garantia de espaço (a reserva já foi
  libertada) e podia contar uma cópia falsa, com um estado DURAVEL falso.
- Ignorar não custa durabilidade: o chunk continua sub-replicado no catálogo e a ronda seguinte
  repara-o. O `INVENTARIO` é a fonte que diz o que a réplica tem.
- Garantias necessárias, verificadas:
  - o `STORE` é idempotente na réplica. Se o chunk já existe com o mesmo hash, a réplica regista
    `STORE <id> DUPLICADO` e reenvia o `ACK`;
  - sobre o hash: o catálogo **guarda** o hash, porque `chunkId = SHA-256(texto cifrado)`. O `ACK`
    traz o hash calculado pela réplica e o líder compara-o com o `chunkId`. Isto prova que a
    réplica recebeu os bytes certos, mas não que os continua a guardar. Para isso servem os
    desafios de posse.

### Implementação (`Reconciler`, 1.ª parte: reparação, excesso e manifesto)

- **Thread própria** (`scheduleWithFixedDelay`, de `RECONCILIACAO_MS` em `RECONCILIACAO_MS`). Com
  atraso fixo, uma ronda nunca se sobrepõe à seguinte. Cada passo está isolado num `try`, para uma
  exceção não matar o agendamento.
- O reconciliador fala com o líder através da interface `Reconciler.Lider`, implementada por
  `LeaderBot.LiderReconciler`. Isto permite testá-lo sem Discord, com um líder falso.

**`repararSubreplicados()`**
- Conta `copiasNaoMortas` (VIVA e SUSPEITA contam) e põe numa fila os chunks com menos de R cópias.
- A fila está ordenada por **menos cópias primeiro** e, em empate, pelo LSN mais antigo. São
  reparados no máximo `REPARACOES_POR_RONDA` chunks.
- `SUBREPLICADO` é registado só quando o chunk **passa** a sub-replicado, para não encher o
  `eventos-lider.txt` de 5 em 5 s.
- Os chunks pendentes são saltados.
- **Bytes:** se estão em `selados/`, a origem é "selados". Se não estão, faz-se `FETCH` às réplicas
  VIVA que têm o chunk. O SHA-256 é verificado **antes** de guardar e reenviar; se falhar, regista
  `INTEGRIDADE;<chunkId>;<replica>` e tenta a seguinte. Os bytes bons ficam em `selados/` (escrita
  durável).
- A decisão é tomada por `LiderReconciler.reparar`, dentro do monitor do líder:
  1. volta a verificar os pendentes;
  2. reinicia `tentadas` e `rondas` do chunk (os limites da E2-03, `MAX_RONDAS`, bloqueariam o
     chunk para sempre ao fim de algumas falhas);
  3. chama `distribuirChunk(info, copiasValidas, origem)`, que reserva com `reserveAndChoose`
     (exclui quem já tem o chunk), marca os pendentes, envia `STORE` e regista
     `REPARACAO;<chunkId>;<origem>;<destino>`.
- O `ACK` volta pelo caminho da E2-03, sem alterações.

**`removerExcesso()`**
- Salta os chunks pendentes, porque a contagem ainda vai mudar com os `ACK`.
- Se as cópias não mortas forem mais do que R, regista `EXCESSO` e envia `DELETE` às réplicas
  **VIVA com menos espaço livre**, por identificador.
- Logo a seguir faz `catalogo.removerReplica(chunkId, id)` e regista `REMOVIDO`.
- Converge também depois de `/config r` baixar R.

**`publicarManifesto()`**
- Publica se o catálogo mudou ou se passou `MANIFESTO_MS`.
- `selarManifesto` grava antes de enviar (Etapa 4). Envia a todas as réplicas VIVA e regista
  `MANIFESTO;<versao>`.
- Na **primeira ronda após o arranque**, se o catálogo não mudou, reenvia os **bytes exatos** do
  último manifesto (decisão do Tiago), sem gastar uma versão.

**`FETCH`/`DATA` no líder**
- `pedidosFetch` (`ConcurrentHashMap` de pedido → `CompletableFuture`).
- O reconciliador espera **fora do monitor** até `ACK_TIMEOUT_MS`. O caso `DATA` em
  `processarMensagemReplica` só completa o futuro.
- Este mecanismo vai ser reutilizado pela recuperação (`pedirChunk`).

**Testes:** `ReconcilerTest` (7 casos):
- cópia em réplica MORTA não conta e em SUSPEITA conta;
- a ronda seguinte não repara de novo um chunk pendente;
- menos cópias primeiro;
- `FETCH` com hash errado numa réplica (`INTEGRIDADE`) e certo na outra;
- excesso apagado nas réplicas com menos espaço livre;
- chunk pendente ignorado, e convergência para R = 2;
- manifesto enviado só às VIVA e só quando há alterações;
- reenvio do último manifesto no arranque.

Suite completa do líder: **157/157**.

### Validação das cópias anunciadas pelo `INVENTARIO`

O Tiago tinha pedido que uma cópia desconhecida anunciada no `INVENTARIO` fosse validada antes de
contar. O problema é que o `INVENTARIO` só traz `chunkId`s. Validar o hash obrigaria a transferir o
chunk inteiro (opção a), o que na recuperação total seria cerca de 3 vezes os dados todos. Confiar
e esperar pelo sorteio normal (opção b) é lento: com 1 desafio a cada 5 s e, por exemplo, 900 pares
réplica/chunk, uma cópia falsa levaria em média cerca de 75 min a ser apanhada.

**Decisão do Tiago: opção (c).** A cópia entra logo no catálogo e recebe **imediatamente** um
`POSSE?`, fora do sorteio normal. Cada desafio custa cerca de 1 KiB de leitura na réplica e 32
bytes de resposta.

### Implementação (`Reconciler`, 2.ª parte: desafios de posse e `INVENTARIO`)

**`Desafios` (`desafios.txt`)**
- Formato de cada linha: `chunkId;inicio;comprimento;nonce;esperado`, com o nonce de 16 bytes em
  Base64 e `esperado` = SHA-256(nonce ‖ bytes[inicio, inicio+comprimento[) em hexadecimal.
- O cálculo é **byte a byte o mesmo da réplica** (verificado no `tratarPosse`).
- O líder gera `DESAFIOS_POR_CHUNK` desafios **no momento da selagem**, porque é quando tem os bytes.
  O intervalo é aleatório, com `DESAFIO_BYTES` (ou o chunk inteiro, se for mais pequeno).
- Cada desafio é **usado uma vez**: sai do ficheiro quando é enviado (escrita durável). Assim, uma
  réplica não consegue guardar só as respostas e apagar os dados.
- Quando os desafios de um chunk acabam, geram-se mais a partir de `selados/` (por exemplo, os
  bytes guardados por um `FETCH` de reparação). Se não houver bytes, não há desafio.

**`desafiarPosse()`**
1. Primeiro trata as cópias "por verificar": as que vieram de um `INVENTARIO` numa altura em que
   ainda não havia desafio possível.
2. Depois faz o **sorteio normal**: **um** `POSSE?` a um par (réplica VIVA, chunk que ela tem),
   escolhido ao acaso com `SecureRandom`.

**Verificação da resposta**
- Os pedidos à espera ficam em `emCurso` (`ConcurrentHashMap` de pedido → réplica, chunk e
  resposta esperada). O timeout é agendado no executor do reconciliador, com `ACK_TIMEOUT_MS`.
- Resposta certa: regista `POSSE <chunk> <replica> OK`.
- Resposta errada ou sem resposta a tempo: regista `POSSE_FALHOU;<chunkId>;<replica>` e faz
  `catalogo.removerReplica`. A reparação acontece na ronda seguinte.
- Resposta tardia, ou vinda de outra réplica: é **ignorada**, pela mesma lógica do `ACK` tardio.

**`onInventario(replica, chunkIds, estavaMorta)`**
- Chunk desconhecido do catálogo: `DELETE`. É o caso dos LSN 91–95 depois da recuperação total na
  Figura 4.
- Chunk conhecido sem esta cópia registada: acrescenta-a e desafia-a logo (opção c). Se ainda não
  houver desafio possível, fica "por verificar".
- **Cópia no catálogo mas ausente do inventário: é retirada** (`COPIA_PERDIDA`). A Issue não o
  pede, mas segue a regra do Tiago: "o `INVENTARIO` é a fonte que diz o que a réplica tem". A
  ronda seguinte repara.
  - Não há corrida com `STORE`s em curso. Cada ligação é FIFO e a réplica processa as mensagens
    uma a uma, por isso um inventário enviado antes de um `STORE` chega ao líder antes do `ACK`.
- `REGRESSO`: o `LeaderBot` guarda as réplicas que passaram a MORTA (`mortas`) e passa
  `estavaMorta` no primeiro `INVENTARIO` seguinte.
- No `LeaderBot`, os casos `INVENTARIO` e `POSSE` delegam no reconciliador. O `INVENTARIO` passou
  ao formato novo, `INVENTARIO;<replica>;<pedido>;<n>;<ids>`.

**Concorrência:** o `onInventario` e o `onPosse` correm na thread do WebSocket, e o
`desafiarPosse` na do reconciliador.
- `Desafios` é `synchronized`; `emCurso` e "por verificar" são estruturas concorrentes.
- Nenhum método segura dois locks ao mesmo tempo, exceto a ordem já fixada
  `LeaderBot → (Catalogo | Registry | Desafios | PubSubHub)`.

**Testes:** `ReconcilerTest` com mais 9 casos (16 no total):
- posse certa dá OK, errada retira a cópia;
- sem resposta falha, e a resposta tardia é ignorada;
- resposta de outra réplica é ignorada;
- nenhum desafio é repetido e regeneram-se quando acabam;
- o sorteio só escolhe réplicas VIVA;
- `INVENTARIO` apaga desconhecidos e desafia logo as cópias novas;
- cópia "por verificar" é desafiada quando há bytes;
- `COPIA_PERDIDA` e `REGRESSO`;
- persistência do `desafios.txt`.

Suite do líder: **166/166**. A réplica compila.

**Falta testar de ponta a ponta** (líder e réplicas reais). Fica para os ensaios, quando houver
`/estado`.

## Etapa 6 · Recuperação parcial (`Recovery.recuperar`, `/recuperar`)

### Ordem das réplicas: "tempo de resposta dos últimos heartbeats"

O texto da Issue (secção 6, passo 2) é: *"ordenar as réplicas não `MORTA` que têm o chunk pelo
tempo de resposta dos últimos heartbeats (`HeartbeatMonitor`)"*. O critério de aceitação do
`/recuperar` não fala da ordem: exige os registos exatos e que as cópias corrompidas sejam
contornadas.

**Análise do Tiago:**
- Com só o instante do último HB, a medida possível é a idade desse HB (agora − último HB). Isso
  não é tempo de resposta, porque o HB só vai num sentido e o líder nunca responde.
- A idade mede o agendamento e não a latência: oscila entre 0 e `PERIODO_HB_MS`, seja a réplica
  rápida ou lenta.
- Não vê o caminho dos dados: uma réplica com o disco lento continua a enviar HB pontuais.
- Do HB só se aproveita a variação entre chegadas consecutivas, medida pelo próprio líder, sem
  precisar de relógios sincronizados.
- Uma alternativa melhor seria medir nos pedidos com resposta, usando o `POSSE?` como sonda de
  tamanho fixo, com uma média móvel.

**Decisão do Tiago: seguir a letra da Issue, para evitar desvios.** Mantém-se a interpretação
"últimos heartbeats", no plural, como um histórico:
- o `HeartbeatMonitor` guarda as chegadas dos últimos `HB_HISTORICO` = 5 intervalos;
- `atrasoMedioMs()` = média dos intervalos − `PERIODO_HB_MS` (mínimo 0), ou −1 se ainda não há dois
  HB;
- uma réplica sobrecarregada (CPU, rede, fila de mensagens) entrega os HB mais tarde e o atraso
  cresce;
- um intervalo longo, por exemplo depois de um reinício, sai do histórico ao fim de 5 HB.

Ordem dentro de `Recovery.ordenar`:
1. VIVA antes de SUSPEITA; as MORTA não entram;
2. com medição, pelo atraso; depois, as sem medição;
3. em empate, pelo identificador (ordem determinística, testes reproduzíveis).

**Porque é aceitável, mesmo sendo uma medida fraca:** a ordem não afeta a correção, só o tempo.
A correção vem do hash verificado antes de decifrar e da passagem à réplica seguinte.

**Limitação conhecida (para o README e a defesa):** os HB não veem o caminho dos dados. Melhoria
possível: sondar com `POSSE?` de tamanho fixo (nonce novo, sem gastar desafios nem retirar
cópias) e uma média móvel por réplica.

### Implementação

**`Recovery.recuperar(de, ate)`**, a seguir a Issue passo a passo:
1. `catalogo.chunksEntre`;
2. `pedirChunk` para cada chunk;
3. filtrar o intervalo e ordenar por LSN;
4. sem nenhuma cópia válida: regista `ERRO` e devolve os LSN em falta.

O resultado traz também os LSN **não cobertos** por nenhum chunk (ainda não selados, ou
inexistentes). A partir das réplicas, a recuperação parcial só vê o que já foi selado.

**`pedirChunk(chunkId)`**, reutilizado pela recuperação total:
- percorre as réplicas pela ordem acima e envia `FETCH`, à espera de `DATA` até `ACK_TIMEOUT_MS`;
- verifica **SHA-256(dados) = chunkId antes de decifrar**;
- só depois chama `ChunkCrypto.open` (versão da chave, `aad`, tag GCM) e `Chunk.desserializar`;
- hash ou autenticação falhados: regista `INTEGRIDADE;<chunkId>;<replica>` e passa à seguinte;
- sem resposta: passa à seguinte, sem `INTEGRIDADE`.

**Não lê `selados/` nem `registos.log`.** A `Recovery` nem tem acesso a esses caminhos: só recebe
o catálogo, o `Registry`, os monitores e uma `Fonte` que faz `FETCH`.

**`/recuperar <de> <ate>`**
- Usa `deferReply` (o Discord exige resposta em 3 s) e corre fora da thread do JDA.
- Responde com um resumo: número de registos, tempo, LSN em falta e não cobertos.
- Os registos vão no corpo da mensagem ou, se passarem de cerca de 1900 caracteres, num anexo
  `.txt`.
- Regista `RECUPERAR` no `eventos-lider.txt`.

**Testes:** `RecoveryTest` (10 casos):
- intervalo exato e ordenado, a atravessar 3 chunks;
- `.bin` corrompido contornado com `INTEGRIDADE`;
- nonce alterado (hash certo, mas a tag GCM falha);
- sem resposta passa à seguinte sem `INTEGRIDADE`;
- nenhuma cópia válida dá LSN em falta e `ERRO`;
- LSN não cobertos;
- réplica MORTA não é pedida;
- ordem pelo atraso dos HB (VIVA com atraso, sem medição, SUSPEITA);
- desempate pelo identificador;
- o histórico só guarda os últimos HB.

Suite do líder: **176/176**.

## Etapa 7 · Recuperação total (`Recovery.recuperarTudo`)

### O perigo identificado pelo Tiago

No arranque da recuperação total o catálogo está **vazio**. As réplicas, ao ligarem, enviam um
`INVENTARIO` espontâneo (Etapa 3), e o `onInventario` envia `DELETE` de tudo o que o catálogo não
conhece (Etapa 5). O resultado seria apagar **exatamente os dados que a recuperação precisa de
ler**. É um bug catastrófico, e aparece sem nenhuma falha adicional: basta as réplicas ligarem-se.

### Decisões do Tiago

1. **Fase `RECUPERANDO` explícita.** Enquanto dura:
   - o reconciliador não corre (sem `STORE`, `DELETE`, excesso nem `POSSE?`);
   - os `INVENTARIO` que chegam antes de o catálogo estar reconstruído são **ignorados**. O passo
     4 publica `INVENTARIO?` depois disso, e a resposta é mais fresca do que qualquer coisa
     guardada;
   - os comandos de escrita estão bloqueados: `/registar`, `/rajada`, `/config`, `/recuperar` e as
     mensagens no `#arquivo`. Um `/registar` receberia o LSN 1, porque o líder ainda não sabe onde
     retomar;
   - o **`/estado` continua disponível**, porque é de leitura e mostra que o líder está a
     recuperar;
   - **à saída**, o líder pergunta `INVENTARIO?` a todas as réplicas ligadas nesse momento, para
     apanhar as que ligaram a meio.
2. **Desafios gerados no passo 5 para o `desafios.txt`**, e não no catálogo. Pô-los no catálogo
   mudaria dois formatos e obrigaria a uma versão nova do manifesto por cada desafio gasto.
   - Condição do Tiago: marcar o desafio como gasto **antes** de o enviar, senão um líder que morra
     a meio reutilizaria o nonce. **Já é assim:** `Desafios.consumir()` retira o desafio e grava o
     ficheiro de forma durável antes de o `POSSE?` sair.
3. **Bytes guardados em `selados/`.**
   - O líder recuperado fica no mesmo estado de um líder normal.
   - Quando os 8 desafios de um chunk se gastam, geram-se mais.
   - As reparações usam os bytes locais em vez de `FETCH`.
   - Os bytes são **autoverificáveis**: o `chunkId` é o SHA-256.
   - Não contam para as R cópias (o catálogo só conta réplicas).
   - Custo: espaço, mais ou menos o mesmo do `registos.log`.

**Correção do Tiago:** o catálogo e o manifesto **já guardam o hash**, porque `chunkId =
SHA-256(texto cifrado)`. Não é preciso acrescentar nenhum campo.

### Implementação

**Arranque** (`LeaderBot.main`)
- Se `master.key` existia e `catalogo.txt` não, a fase passa a `AGUARDA_MANIFESTO`. A recuperação
  corre numa thread própria depois de o hub arrancar, e o reconciliador só arranca no fim.
- No **primeiro arranque** (a `master.key` acabou de ser criada), o líder cria logo um
  `catalogo.txt` vazio, com cabeçalho. Sem isto, um reinício antes da primeira selagem seria
  confundido com perda do disco, e a recuperação reescreveria o `registos.log` vazio.

**Fases**
- `AGUARDA_MANIFESTO`: os `INVENTARIO` são ignorados (`INVENTARIO-IGNORADO`). O líder anota se
  alguma réplica anunciou chunks.
  - Se uma réplica ligar **depois** da difusão `MANIFESTO?`, o líder pergunta-lhe diretamente em
    `tpf-r-<id>`, quando chega o `INVENTARIO` espontâneo dela.
- `RECONSTRUINDO`: o catálogo já foi reconstruído e os `INVENTARIO` são aplicados (passo 4).
- `NORMAL`: no fim, `INVENTARIO?` a todas as réplicas e o reconciliador arranca. Se a recuperação
  lançar uma exceção, o líder **fica** em recuperação: sem reconciliador e sem escritas.

**A resposta `MANIFESTO`** não tem o campo `<replica>`. O `LeaderBot` trata-a antes da verificação
de identidade e usa o **id autenticado da ligação**. Fora da recolha é ignorada.

**`recuperarTudo`**, pelos passos da Issue:
1. As réplicas ligam-se com a autenticação da E2-03.
2. O líder publica `MANIFESTO?` em `tpf-ctl` e recolhe as respostas durante
   `ESPERA_MANIFESTO_MS`.
3. Cada manifesto é aberto com `abrirManifesto`: hash antes de decifrar, tag GCM e versão em claro
   igual à autenticada. Fica a **versão autenticada mais alta**.
   - Regista `MANIFESTO-ESCOLHIDO`, e `MANIFESTO-IGNORADO` para os antigos ou repetidos.
   - Regista `MANIFESTO-REJEITADO` para os adulterados ou forjados.
   - **Sem nenhum válido**: se alguma réplica anunciou chunks, **não avança** com um catálogo vazio
     (os `INVENTARIO` seguintes apagariam tudo) e tenta de novo. Se nenhuma tiver dados, o
     catálogo fica vazio.
   - **Falha 5** (`-Dtpf.falhas=5`): aceita o primeiro que autentica.
4. `deManifesto`: o R do manifesto ganha (regista `AVISO` se for diferente de `-Dtpf.R`). Depois
   `INVENTARIO?` em `tpf-ctl` e espera de `ACK_TIMEOUT_MS`. O `onInventario` incorpora as cópias
   posteriores e apaga os chunks desconhecidos (os LSN 91–95 da Figura 4).
5. `pedirChunk` para todos os chunks, por ordem de LSN. Cada chunk válido vai para `selados/`
   (escrita durável) e recebe `DESAFIOS_POR_CHUNK` desafios novos.
6. `registos.log` reescrito de forma atómica (canal fechado, `gravarDuravel` e canal reaberto). A
   numeração retoma a seguir ao **último LSN do catálogo**: os LSN de um chunk sem cópia válida
   não são reutilizados.
7. Regista `RECUPERADO;<lsnDe>;<lsnAte>;<nRegistos>`.

O manifesto seguinte tem uma versão superior à recuperada, por isso as réplicas aceitam-no.

**Também nesta etapa:**
- **Bytes locais verificados:** antes de usar `selados/` numa reparação, o reconciliador confirma o
  SHA-256. Se não bater certo, regista `INTEGRIDADE;<chunk>;selados` e vai por `FETCH`, e os bytes
  bons substituem os estragados.
- **`Falhas`:** `-Dtpf.falhas=4,5`. Os ganchos das falhas 4 (contar só VIVA) e 5 (primeiro
  manifesto) já estão no código.

**Testes:**
- `RecoveryTest`, mais 6 casos:
  - Figura 4: v1 de A ignorado, v2 escolhido, 90 registos, retoma no 91, versão seguinte 3;
  - versão em claro adulterada e manifesto forjado com outra chave, ambos rejeitados;
  - sem manifesto mas com réplicas com dados, tenta de novo;
  - sem manifesto e sem dados, catálogo vazio;
  - chunk sem cópia válida: os seus LSN não são reutilizados;
  - leitura de `Falhas`.
- `ReconcilerTest`, mais 1 caso: `selados/` corrompido.

Suite do líder: **183/183**.

**Confirmação do Tiago (cópias desconhecidas no `INVENTARIO`): mantém-se a opção (c).** A cópia
entra logo no catálogo e recebe um `POSSE?` imediato.
- A alternativa (a), `FETCH` + SHA-256 antes de entrar, seria aceitável em custo, porque estas
  cópias são raras. Aparecem na recuperação total, ou quando uma réplica volta depois de um
  `POSSE_FALHOU` por timeout ou de um `ACK` tardio ignorado.
- Mas a (a) obrigaria a uma fila na thread do reconciliador. Feito diretamente no `onInventario`,
  o `FETCH` daria **deadlock**: o `onInventario` corre dentro do monitor do líder, e o `DATA`
  precisa desse mesmo monitor para entrar.

## Etapa 8 · `/config r` e `/estado`

**`/config r <n>`** (só admin, bloqueado durante a recuperação)
- Chama `catalogo.definirFatorReplicacao(n)`. R fica no cabeçalho do `catalogo.txt` e o catálogo
  fica marcado como alterado, por isso o manifesto seguinte já leva o R novo.
- Regista `CONFIG;R x -> y`. O reconciliador converge sozinho: repara se R subiu e remove o excesso
  se R desceu.
- **Validação, a confirmar pelo Tiago:**
  - recusa `n < W_MIN`;
  - recusa `n` maior do que o número de réplicas conhecidas e não revogadas, porque nunca
    convergiria e os chunks ficariam `SUBREPLICADO` para sempre.

**`/estado`**
- Mostra a fase (`⏳ RECUPERANDO` durante a recuperação), R, W_MIN e a versão do manifesto do líder.
- Por réplica:
  - estado, usados/quota e número de chunks;
  - a **versão do manifesto que anuncia no HB**;
  - o atraso médio dos HB (o critério de ordem da recuperação parcial).
- Chunks: total, DURAVEL/SELADO, e quantos têm **menos de R, exatamente R e mais de R** cópias
  (contando réplicas não MORTA, o mesmo critério do reconciliador).
- **Reparações em curso** = tamanho de `pendentes`, decisão do Tiago na Etapa 5.
- Desafios em curso, **cópias por verificar** (pedido do Tiago na Etapa 7) e o **pior tempo** que
  uma decisão de reparação segurou o monitor (ponto 2 da Etapa 5).

**Correção a um comportamento da E2-03:** quando chegava o último `ACK` de um chunk, este
continuava em `pendentes` até o timer expirar (até `ACK_TIMEOUT_MS`). O `/estado` mostrava
"reparações em curso" já terminadas, e o reconciliador saltava o chunk sem necessidade. Agora sai
de `pendentes` assim que não há mais reservas à espera.

## Ensaio de ponta a ponta (sem Discord), 07/12/2026

**Montagem**
- Para testar sem Discord, o arranque do `main` foi dividido em `arrancarLocal(dataDir)`, que
  decide se há recuperação total, e `iniciarServicos()`, que arranca o hub, o detetor e o
  reconciliador ou a recuperação. O `main` usa os dois.
- Programa de ensaio no scratchpad: o líder corre no mesmo processo e as 4 réplicas (A–D) correm
  como **processos separados**. Uma falha é `destroyForcibly`, o equivalente a `kill -9`.
- Usa `-Dtpf.CHUNK_MAX_BYTES=8192`, para haver vários chunks com 90 registos.

**Problema encontrado (código da E2-03):** a réplica **não arrancava no Windows**. O
`ReplicaIdentity` usava permissões POSIX sem verificar se o sistema as suporta. Ficou com a mesma
verificação que o líder já tinha em `ChunkCrypto.loadOrCreateMasterKey`. Em Linux e macOS nada
muda; no Windows a pasta do utilizador já é privada por ACL.

**Resultado (cenário da Figura 4 / 11(a)):**

| Passo | Resultado |
|---|---|
| 4 réplicas ligadas | 2,3 s |
| 90 registos | 7 chunks, todos DURAVEL com 3 cópias, manifesto v2 |
| `kill -9` de A | A MORTA ao fim de 10 s; **6 chunks reparados 14,2 s depois da falha** (`REPARACAO`=6) |
| +5 registos (91–95) | chunk DURAVEL, manifesto v4 nas réplicas |
| Disco do líder apagado (fica só `master.key` e `replicas.txt`) | novo líder arranca em `AGUARDA_MANIFESTO` |
| `INVENTARIO` espontâneos | **ignorados**: A=4, B=8, C=8, D=8 chunks. Sem a fase `RECUPERANDO`, tudo isto teria levado `DELETE` |
| Manifestos | **v2 de A ignorado (antigo)**; v4 escolhido |
| Recuperação | `RECUPERADO;1;95;95` em cerca de 15 s; `registos.log` com 95 linhas; próximo LSN 96 |
| Regresso de A | 4 chunks com 4 cópias: `EXCESSO` e `DELETE` em B (a réplica com menos espaço livre) até ficarem 3 |
| Depois | novo registo recebeu o LSN 96; manifesto v5 publicado |

**Diferença em relação à Figura 4:** na figura, os LSN 91–95 perdem-se. Aqui recuperaram-se,
porque o ensaio esperou que o manifesto com esses LSN fosse publicado antes de "matar" o líder.
Perdem-se os registos que ainda não estavam num manifesto quando o líder falhou. O ensaio 5 (11(e))
mede isto com uma rajada a decorrer.

**Decisões do Tiago (Etapa 8):**
- `/config r` **recusa** `n < W_MIN` e `n` maior do que o número de réplicas conhecidas.
- O programa de ensaio fica no repositório. **Requisito do professor:** na defesa, o sistema tem de
  ser demonstrado **em vários terminais**. Por isso, o `ENSAIOS.md` tem as duas formas:
  - automática: `tpf.Ensaio11a`, em `src/test/java`, com saída em `ensaios-saida/` (que está no
    `.gitignore`);
  - **manual com Discord**: 1 terminal para o líder, 4 para as réplicas e 1 para os eventos, com a
    tabela de passos e o que se deve ver em cada um, e os comandos para macOS/Linux e para Windows
    (`kill -9` / `taskkill /F`, apagar o disco do líder).
- O `Ensaio11a` foi executado a partir do repositório e repetiu o resultado: reparação 10 s depois
  da falha, v2 de A ignorado, `RECUPERADO;1;95;95` e próximo LSN 96.

## Etapa 9 · `ArquivoCheck` (verificação a partir dos ficheiros), 08/12/2026

### O problema (identificado pelo Tiago)

Depois de apagar o disco do líder, **nenhum ficheiro do sistema sabe que LSN foram aceites**. O
`registos.log` reconstruído só tem o que estava nos chunks do manifesto. Por isso, a referência tem
de vir de **fora** do líder. A separação entre "nunca selado" e "selado sem `DURAVEL`" também só se
consegue em parte, e o relatório tem de o mostrar.

### Decisões do Tiago

- **Fonte principal: `--referencia <eventos-lider-antes.txt>`.** É uma cópia do
  `eventos-lider.txt` do líder antigo, feita depois de ele morrer e antes de apagar o disco.
  **Argumento para o README:** a referência é um instrumento do experimentador que o sistema nunca
  lê. Não é um mecanismo de recuperação, e por isso não contradiz "o disco do líder perdeu-se".
- **Três verificações pedidas pelo Tiago, e o que se encontrou no código:**
  1. **Ordem `REGISTO` / resposta ao cliente.** `LeaderBot.registar()` faz o fsync do
     `registos.log`, depois o evento `REGISTO;lsn=N`, e só então devolve o LSN para a resposta.
     Logo, todo o LSN que um cliente viu confirmado tem `REGISTO` nos eventos. **Uma lista
     separada de LSN confirmados aos clientes seria redundante**: daria o mesmo conjunto, ou um
     conjunto mais pequeno se o líder morrer entre o evento e a resposta.
  2. **Sem buffer.** `registarEvento` usa `Files.writeString(..., APPEND)` em cada chamada, e cada
     linha fica no ficheiro quando a chamada termina. Não há buffer na JVM. A cópia tem de ser
     feita **depois** de o líder morrer (passo 6b no `ENSAIOS.md`). Se fosse feita antes, a cauda
     da rajada ficaria de fora. O `Ensaio11a` copia depois de `bot.parar()`.
  3. **Argumentos.** `--referencia` aceita-se **em qualquer posição** (está documentado no
     `ENSAIOS.md` §5). Pastas são réplicas e um ficheiro regular é o `falhas.txt`. Um caminho
     inexistente, um segundo ficheiro, ou `--referencia` sem ficheiro ou com um ficheiro que não
     existe, **terminam com erro** (código 2). Não se passa sem aviso para o modo "indeterminados".

### Implementação (`ArquivoCheck`)

`ArquivoCheck <pastaLider> <pastaReplica>... [falhas.txt] [--referencia <ficheiro>]`. Só lê
ficheiros: não abre ligações e não usa a `master.key`. Tem seis secções:

| Secção | Como |
|---|---|
| 1. Durabilidade | Aceites = `REGISTO lsn=` da referência; presentes = `registos.log` final. Cada LSN em falta é classificado com os `SELADO chunkId=X lsn=a-b` e os `DURAVEL;X`: **nunca selado** (nenhum intervalo o cobre), **selado sem `DURAVEL`** e **durável perdido**. Os duráveis perdidos têm de ser 0; se não forem, o relatório marca `VIOLACAO`. Sem referência, só se detetam os buracos em [1, máx], e os LSN acima do máximo ficam "indeterminados" |
| 2. Replicação final | Para cada chunk do catálogo, conta as cópias **reais e válidas** (`.bin` com SHA-256 igual ao nome, e `.hdr` presente). Mostra as corrompidas, os órfãos (ficheiros que o catálogo não conhece) e as contagens `<R` / `=R` / `>R` com o R do cabeçalho do `catalogo.txt` |
| 3. Ocupação | Bytes dos `.bin` a dividir pela quota. A quota só existia como argumento de arranque da réplica, por isso a réplica passou a escrever o evento `ARRANQUE;<id> quota=<bytes>` em `eventos-<id>.txt`. Calcula a média e o desvio-padrão populacional, em pontos percentuais |
| 4. Reparações | `falhas.txt` tem linhas `<replica>;<instante>` (ISO-8601 ou epoch em ms). Usa os eventos da referência e do líder atual. Para cada falha mostra o tempo até `ESTADO <id> ... -> MORTA`, até à primeira `REPARACAO` e até ao último `ACK` dos pares (chunk, destino) reparados, e o número de chunks reparados. A janela termina na falha seguinte |
| 5. Zero-knowledge | Todas as sequências de 9 caracteres do autor, do canal e do texto de cada registo, em bytes UTF-8, são procuradas em **todos** os ficheiros das pastas das réplicas. Esperado: 0 |
| 6. Integridade | `INTEGRIDADE` e `POSSE_FALHOU` por réplica. `selados` é a cópia local do líder |

O `Ensaio11a` passou a escrever o `falhas.txt` no momento do `kill`, a correr o `ArquivoCheck` no
fim e a guardar o relatório em `ensaios-saida/11a/arquivocheck.txt`.

**Limitação a dizer na defesa:** a classificação "nunca selado" versus "selado sem `DURAVEL`" vem
dos eventos do líder antigo. Se o líder morrer entre o fsync do chunk e o evento `SELADO`, esse
intervalo aparece como "nunca selado". Essa janela é curta, mas existe.

### Resultado no ensaio 11(a) (08/12/2026)

| Secção | Resultado |
|---|---|
| Durabilidade | 95 aceites, **0 em falta, 0 duráveis perdidos**; o LSN 96 aparece como "posterior à recuperação" |
| Replicação | 8 chunks, todos `=R` (3); catálogo igual à realidade; 0 órfãos |
| Ocupação | A 0,66 %, B 0,16 %, C 0,82 %, D 0,82 %; desvio-padrão 0,27 p.p. |
| Reparações (A) | MORTA +10,2 s; 1.ª `REPARACAO` +14,6 s; último ACK +14,8 s; 6 chunks |
| Zero-knowledge | 60 ficheiros, 785 sequências, **0 com texto em claro** |
| Integridade | nenhum evento |

**Observação para o relatório:** a ocupação fica desequilibrada. As reparações foram para B, e
quando A regressou, o `removerExcesso` apagou de B (a réplica com menos espaço livre) as cópias
em excesso. Resultado: B ficou com 2 chunks e C e D com 8. A regra cumpre a Issue, mas desfaz o
trabalho da reparação.

Testes: `ArquivoCheckTest` com 12 casos (argumentos, as três classificações, `VIOLACAO`, modo
sem referência, replicação com corrompida e órfão, ocupação, reparações, zero-knowledge com uma
fuga simulada, integridade). Total: **195/195**.

## `COPIA_PERDIDA`: confirmado pelo Tiago, com condições (08/12/2026)

Regra: se o `INVENTARIO` de uma réplica já não tem uma cópia que o catálogo lista, essa cópia sai
do catálogo. O reconciliador repara depois. Condições do Tiago e como ficaram:

| Condição | Como ficou |
|---|---|
| Só em estado normal | `onInventario(..., removerPerdidas)` recebe `fase == NORMAL`. Em `AGUARDA_MANIFESTO` o `INVENTARIO` já era ignorado. Em `RECONSTRUINDO` continua a acrescentar cópias e a apagar chunks desconhecidos (decisão da Etapa 7), mas **não retira** cópias. O líder passa a `NORMAL` **antes** do `INVENTARIO?` final, por isso essas respostas já aplicam a regra |
| Só com um inventário completo | **Já era garantido**, por isso não foi preciso alterar nada. O inventário é **uma só mensagem** WebSocket, e o Java-WebSocket só entrega mensagens completas. O `decode` verifica que `n` é igual ao número de ids. A réplica constrói a lista sob `lockDados`: se houver erro de leitura, a exceção sai, regista `ERRO` e **não envia nada**. Não há paginação |
| Corrida com um ACK recente | O handler do ACK chama `reconciler.copiaConfirmada(chunk, réplica)`. Se uma cópia em falta no inventário foi confirmada há menos de `COPIA_RECENTE_MS` (5 s, uma ronda), não sai: fica o evento `COPIA_PERDIDA-ADIADA;<chunk> <réplica> (ACK ha N ms)`. Escolheu-se a janela em vez de um número de sequência porque não muda o protocolo |
| Evento e nova versão do manifesto | O evento `COPIA_PERDIDA;<chunk> <réplica>` já existia. `removerReplica` persiste o catálogo e marca-o como alterado, e a ronda seguinte publica uma nova versão (teste `copiaPerdidaMudaOCatalogoParaHaverNovoManifesto`). A secção 6 do `ArquivoCheck` conta `COPIA_PERDIDA` por réplica |
| Não mexer no histórico `DURAVEL` | **`DURAVEL` definitivo** (decisão do Tiago, ver abaixo) |

**`DURAVEL` definitivo (decisão do Tiago).** No código herdado da E2-03, o estado era calculado a
partir do número de cópias. Um chunk `DURAVEL` que ficasse abaixo do mínimo (depois de
`COPIA_PERDIDA` ou `POSSE_FALHOU`) voltava a `SELADO` no catálogo. Quando a reparação o repunha,
o handler do ACK escrevia um **segundo** evento `DURAVEL`. Agora:

- `Catalogo.Entrada.foiDuravel`: depois de um chunk atingir o mínimo, fica `DURAVEL` para sempre,
  no catálogo e no manifesto. As cópias em falta aparecem como `<R` e o reconciliador repara-as.
- A marca só é posta **depois** de o catálogo ser persistido. Se a escrita falhar, a confirmação
  não conta.
- `/config r`: um chunk que era `DURAVEL` com o R antigo continua `DURAVEL` com um R maior
  (teste `duravelContinuaDuravelQuandoRSobe`).
- Ao carregar: um `DURAVEL` com menos cópias do que o mínimo é válido. Um `SELADO` que já atinge o
  mínimo continua a ser rejeitado como "Estado inconsistente".
- O evento `DURAVEL` só sai na **primeira** transição: o handler do ACK compara o estado antes e
  depois, em vez das contagens.
- **Testes herdados alterados** (mudança de regra, não correção de erro):
  `CatalogoTest.removerConfirmacao`, `CatalogoPersistenciaTest.persistirRemocaoDeConfirmacao` e
  `rejeitarEstadoInconsistente` (que passou a usar `SELADO` com 2 de 3 cópias).

Testes novos:
- 3 no `ReconcilerTest`: não retirar fora de `NORMAL`, janela do ACK, manifesto alterado;
- 1 caso no `ArquivoCheckTest`;
- 2 para o `DURAVEL` definitivo: `duravelContinuaDuravelQuandoRSobe` e
  `duravelComMenosCopiasDoQueOMinimoEValidoEContinuaDuravel`.

Total: **200/200**.

## Incidente no ensaio 11(a): LSN 91–95 nunca selados (08/12/2026)

**O que se viu.** Numa repetição do `Ensaio11a`, os LSN 91–95 nunca foram selados.
Erros no output: `Erro ao gravar catalogo.txt`, `Erro ao gravar desafios.txt` e
`ERRO PubSubHub: falha de persistencia`. O líder novo deu o LSN 91 a outro registo.

**Causas e correções:**

1. **Erro meu (E2-04): a selagem dependia da escrita dos desafios.** O `selarChunk` chamava
   `desafios.gerar(...)` depois de `chunkAtual = null`. Se a escrita do `desafios.txt` falhasse,
   a exceção abortava a selagem e o chunk perdia-se. Os registos já estavam no `registos.log` e o
   cliente já tinha recebido o LSN, mas nunca seriam selados. **Correção:** os desafios na
   selagem passaram a ser opcionais. Uma falha regista `AVISO` e a selagem continua; o
   reconciliador gera mais desafios a partir de `selados/` quando se esgotarem.
2. **Windows:** o rename atómico por cima de um ficheiro que outro processo (antivírus,
   indexador) abriu por instantes falha com `AccessDeniedException`. **Correção:**
   `Catalogo.moverAtomico` repete até 20 vezes, com espera exponencial até 100 ms (cerca de
   1,5 s no total). Usa-se no `gravarDuravel` (catálogo, manifesto, desafios) e no
   `PubSubHub` (`replicas.txt`). A garantia mantém-se: o destino fica com o conteúdo novo
   completo ou com o antigo. A mensagem de erro passou a incluir a causa.
3. **Fragilidade herdada da E2-03 (não corrigida):** qualquer outra exceção no `selarChunk`
   depois de `chunkAtual = null`, por exemplo uma falha a gravar o catálogo, também perde o
   chunk. As correções 1 e 2 tornam isto muito menos provável, mas não o eliminam.

**Reutilização de LSN: está de acordo com a Issue.** A Issue (ponto 6 da recuperação total) manda
"retomar a numeração no LSN seguinte ao último recuperado", e o ensaio 11(a) espera "LSN 91–95
perdidos". Por isso, um LSN aceite pelo líder antigo e perdido **é dado a outro registo**. Esta
repetição reproduziu a Figura 4 por acaso.

**Consequência para o `ArquivoCheck`.** Antes desta correção, o LSN 91 contava como "presente",
o que escondia uma perda. Agora um LSN só conta como presente se o instante do registo no
`registos.log` não for posterior ao evento `REGISTO` da referência. O registo original é criado
antes do fsync e do evento; o reutilizado é posterior à morte do líder antigo. Os reutilizados
contam como em falta, são classificados como os outros, e aparecem na linha "LSN reutilizados
pelo líder novo".

**Depois das correções:** o `Ensaio11a` repetido não teve erros de escrita.

| Verificação | Resultado |
|---|---|
| Durabilidade | 95 aceites, 0 em falta, 0 duráveis perdidos |
| Replicação | 8 chunks `=R` |
| Reparação | MORTA +8,3 s, último ACK +9,8 s (4 chunks) |
| Zero-knowledge | 0 ficheiros com texto em claro |

Testes: novo `lsnReutilizadoPeloLiderNovoContaComoEmFalta`. Total: **201/201**.

## Etapa 10 · Concorrência (README), 08/12/2026

A Issue pede que se identifique cada estrutura partilhada e o mecanismo de sincronização, e que
se explique como o reconciliador não lê o catálogo a meio de um `ACK`. A secção "Concorrência" do
README foi reescrita com: as threads do líder, uma tabela com cada estrutura e o seu mecanismo, a
ordem dos locks, a resposta em dois níveis à pergunta do `ACK`, as outras corridas e a réplica.

### Dois erros encontrados ao verificar o README contra o código (corrigidos)

1. **A reparação decidia com dados velhos.** A decisão do Tiago era "cada chunk decide-se dentro
   do monitor". O `reparar` tomava o monitor, mas usava o `info` e as cópias calculados **fora**
   dele, antes do `FETCH`, que pode demorar até 4 s por fonte. Um `ACK` de uma reparação anterior
   que chegasse nesse intervalo acrescentava uma cópia que a decisão não via. Resultado: `STORE`
   a mais, apagados depois pelo `removerExcesso` (ruído e tráfego, sem perda).
   **Correção:**
   - `Lider.reparar(chunkId, Supplier<Set<String>> copias, origem)` relê o catálogo, os
     `pendentes` e as cópias dentro do monitor, e não faz nada se o chunk já tiver R cópias;
   - novo `Lider.sobMonitor(...)`, usado pelo `removerExcesso`: cada chunk é contado e retirado
     dentro do monitor (antes era feito sem ele).

   O `FETCH` continua fora do monitor. Teste: `decisaoDeReparacaoReleAsCopiasDepoisDoFetch`.
   Com o código antigo, este teste falhava: a decisão via 2 cópias em vez de 3.
2. **`POSSE` vs expiração.** O `onPosse` fazia `get` e depois `remove`. Se a expiração corresse
   entre os dois, o mesmo desafio dava falha (a cópia era retirada) **e** sucesso. **Correção:**
   `emCurso.remove(pedido, desafio)`, que é atómico; quem perde a corrida ignora o desafio.

**Pergunta provável na defesa:** "porque não segurar o monitor durante a ronda inteira?" Resposta:
a ronda inclui `FETCH`, que pode esperar segundos. Segurar o monitor durante esse tempo bloquearia
os `HB` e os `ACK`, e uma réplica podia passar a `SUSPEITA` ou `MORTA` sem ter falhado. Por isso:
lista de candidatos fora do lock, decisão curta e relida dentro dele. O `/estado` mostra a pior
duração de uma decisão.

Testes: **202/202**.

### Incidente: o `ArquivoCheck` apanhou 95 registos duráveis "perdidos" (08/12/2026)

Numa repetição do `Ensaio11a`, o líder novo arrancou em `NORMAL`, sem recuperação total. O
`registos.log` ficou vazio e o registo seguinte recebeu o **LSN 1**. O `ArquivoCheck` assinalou
`Registos DURAVEIS perdidos: 95 [1-95] <-- VIOLACAO`. Para isto mesmo é que a ferramenta serve.

**Causa (ensaio):** o `catalogo.txt` não foi apagado. Tinha a versão 3 do líder antigo, e o líder
antigo não fez nada depois de parar. O `File.delete()` do programa de ensaio falha **em silêncio**
no Windows quando outro processo (antivírus, indexador) tem o ficheiro aberto. **Correção:**
`Files.deleteIfExists` com repetição, e o ensaio aborta se não ficarem só `master.key` e
`replicas.txt`.

**Erro real do sistema que o incidente mostrou (corrigido):** com o catálogo presente e o
`registos.log` em falta, o líder retomava a numeração a partir do `registos.log`, ou seja, no
LSN 1. **O mesmo LSN ficava em dois registos diferentes.** **Correção:** no arranque,
`ultimoLsn = max(registos.log, último LSN do catálogo)`, com um evento `AVISO`. Teste:
`LeaderBotLsnTest`.

**Também:** `LeaderBot.parar()` e `Reconciler.parar()` passaram a esperar até 5 s pelo fim de uma
ronda ou selagem em curso (antes só a interrompiam), para nada ser escrito depois de parar.

**Depois das correções:** **203/203** testes. `Ensaio11a`: o líder novo arranca em
`AGUARDA_MANIFESTO`, `registos.log` reconstruído com os LSN 1–95, registo seguinte com o LSN 96.
`ArquivoCheck`: 0 em falta, 0 duráveis perdidos, 8 chunks `=R`, 0 ficheiros com texto em claro.
Pior decisão sob o monitor: 4–26 ms nas três últimas execuções (número que está no README).

### Testes da réplica com o Maven (08/12/2026)

Com o Maven instalado, o `mvn package` da réplica falhou em 4 testes **herdados da E2-03**. Até
aqui eu só tinha corrido os testes do líder.
- **3 falhas:** os testes esperavam os formatos antigos. A Issue E2-04 (objetivo 2) mudou-os: o
  `HB` leva a versão do manifesto e o `INVENTARIO` leva `<pedido>;<n>`. Os testes foram
  atualizados para os formatos novos.
- **1 erro:** `ReplicaIdentityTest.garantirPermissoesRestritas` verifica permissões POSIX, que
  o Windows não tem. O teste passa a ser ignorado (`assumeTrue`) fora de sistemas POSIX, como a
  própria `ReplicaIdentity`.

Resultado com o Maven: líder **203/203**; réplica **27** testes (1 ignorado no Windows).

## Incidente no ensaio ao vivo (3 máquinas): a recuperação total apagou os dados (08/12/2026)

Ensaio 11(a) manual, via Discord e Tailscale: líder na máquina do Tiago, réplicas A e B na de um
colega, C e D na de outro. Disco do líder apagado (ficaram `master.key` e `replicas.txt`) e líder
reiniciado.

**O que aconteceu** (eventos do líder):

| Hora | Evento |
|---|---|
| 18:59:29 | `RECUPERACAO inicio (master.key sem catalogo.txt)` |
| 18:59:39 | `RECUPERACAO nenhum manifesto e nenhuma replica com dados: catalogo vazio` (10 s depois) |
| 18:59:43 | `RECUPERADO 0`, fase `NORMAL`, próximo LSN 1 |
| 18:59:56 | B, C e D religam-se: **`DELETE` dos 5 chunks** em cada uma (`desconhecido do catalogo`) |
| 19:00:21 | `/registar` recebe o **LSN 1** (reutilizado) |

**Causa.** A recuperação só tentava de novo se uma réplica tivesse anunciado chunks durante a
espera. Nenhuma réplica se ligou nos 10 s de `ESPERA_MANIFESTO_MS`: com o líder em baixo, o
backoff de religação das réplicas cresce até 30 s. O líder confundiu **"ninguém respondeu"** com
**"o sistema não tinha dados"**, passou a `NORMAL` com o catálogo vazio, e o `onInventario` fez
exatamente o que a Etapa 7 queria evitar: apagou os dados que a recuperação devia ler. Os testes
e o `Ensaio11a` não o apanharam porque, neles, as réplicas estão na mesma máquina e religam-se em
menos de 10 s. Os dados desse ensaio perderam-se e o ensaio tem de ser repetido.

### Decisões do Tiago

Propus três correções; o Tiago escolheu duas:
1. **Maioria antes de concluir "catálogo vazio".** Sem manifesto e sem réplicas com dados, só se
   aceita o catálogo vazio quando uma **maioria das réplicas registadas** (`replicas.txt`; as
   revogadas já não estão lá) respondeu. Caso contrário o líder continua à espera, com um evento
   `RECUPERACAO sem manifesto: responderam k/N replicas, maioria m; a aguardar` a cada tentativa.
   Sem réplicas registadas, nenhuma pode ter dados e conclui logo.
2. **Proteção contra `DELETE` em massa.** Em `NORMAL`, um chunk desconhecido só recebe `DELETE` se
   a réplica anunciou no `HB` uma versão do manifesto **menor ou igual** à do líder. Se for maior,
   quem está atrasado é o líder (perdeu o catálogo), não a réplica: não se apaga nada e regista-se
   `DELETE-ADIADO`. É uma segunda linha de defesa: teria evitado a perda mesmo com o erro da
   janela.
3. Rejeitada: aumentar `ESPERA_MANIFESTO_MS` para mais de 30 s. Sozinha não garante nada (uma
   réplica pode demorar mais) e as outras duas já resolvem.

### Implementação

- `Recovery.recuperarTudo`: depois de cada recolha sem manifesto, se há réplicas com dados →
  `ERRO` e nova tentativa (como antes); senão compara `replicasQueResponderam()` com
  `replicasConhecidas() / 2 + 1`.
- `LeaderBot`: um conjunto `responderam` recebe o id autenticado de cada `INVENTARIO` e `MANIFESTO`.
  Só contam as réplicas que estão em `replicas.txt` (`PubSubHub.replicasRegistadas()`).
- **Porque é que a maioria chega:** o reconciliador difunde o manifesto a todas as réplicas `VIVA`
  a cada `MANIFESTO_MS` (30 s). Uma réplica que tenha estado ligada a um líder com dados tem um
  manifesto. Se a maioria responde sem manifesto e sem chunks, o sistema não tinha dados.
- `Reconciler.onInventario` recebe a versão de `Lider.versaoManifestoDe(replica)` e devolve o
  número de `DELETE` adiados.
- **Pormenor encontrado ao implementar:** a réplica envia o `INVENTARIO` **antes** do primeiro
  `HB` (`ReplicaService`, ao receber `OK`). Logo, no momento do `INVENTARIO` o líder ainda não
  sabe a versão dela. Nesse caso (versão desconhecida) o `DELETE` também fica adiado, e o
  `LeaderBot` pede um `INVENTARIO?` a essa réplica assim que chega o primeiro `HB`. Se a versão
  dela não for maior, os órfãos são apagados nessa altura. Não foi preciso mudar a réplica (os
  colegas não têm de recompilar o jar).
- O resto do `INVENTARIO` aplica-se na mesma: cópias novas são acrescentadas e `COPIA_PERDIDA` só
  mexe no catálogo, nunca nos dados de uma réplica.
- **Interação com a Falha 5** (aceitar o primeiro manifesto, mesmo antigo): o líder fica com uma
  versão inferior à das réplicas, por isso estas deixam de receber `DELETE` dos chunks que o
  manifesto antigo não conhece (`DELETE-ADIADO`). Os chunks continuam em falta no catálogo, que é o
  efeito visível da falha; só deixa de haver apagamento.

### Validação

- Testes novos: `RecoveryTest.semManifestoNemMaioriaDeRespostasContinuaAEsperar` (o cenário do
  incidente: 0, 2 e 3 de 4 réplicas, o manifesto chega à 3.ª recolha),
  `maioriaSemManifestoNemDadosConcluiCatalogoVazio`, e em `ReconcilerTest`
  `replicaComManifestoMaisRecenteNaoRecebeDelete`, `inventarioAntesDoPrimeiroHbAdiaODelete`,
  `replicaComManifestoIgualOuAntigoRecebeDelete`. Total: **208/208**.
- `Ensaio11a` com a variante nova `-Densaio.replicasTardias=true`: B, C e D param antes do
  arranque do líder novo e só voltam 18 s depois.
  - **Código antigo:** `catalogo vazio`, 0 chunks recuperados. Reproduz o incidente.
  - **Código novo:** `sem manifesto: responderam 0/4 replicas, maioria 3; a aguardar`, depois
    `RECUPERADO 1;95;95`, 8 chunks, registo seguinte com o LSN 96. `ArquivoCheck`: 0 em falta,
    0 duráveis perdidos, 8 chunks `=R`, 0 órfãos.
- `Ensaio11a` normal (sem a variante): continua a passar.

**Para a defesa:** este é um bom exemplo de uma falha que só aparece com rede real (latência e
backoff entre máquinas) e que os testes locais não apanhavam. A regra "na dúvida, não apagar"
passou a valer em dois sítios: na recuperação (esperar pela maioria) e no `INVENTARIO` (não apagar
o que uma réplica mais recente tem).

### Outra correção do ensaio ao vivo: `FileSystemException` ao renomear

No Windows, a mudança atómica de ficheiros (`Catalogo.moverAtomico`, usado também pelo `PubSubHub`)
falhou com uma `FileSystemException` genérica ("being used by another process"), além da
`AccessDeniedException` que já se repetia. Resultado: `ERRO;reconciliador desafiarPosse: Erro ao
gravar desafios.txt`. As duas exceções passam a ser repetidas (até 20 vezes, cerca de 1,5 s), e a
mensagem de erro inclui a classe e a mensagem da exceção.

### Ensaio ao vivo repetido com a correção (08/12/2026, 3 máquinas)

| Passo | Resultado |
|---|---|
| Falha de A (`Stop-Process -Force`, 19:32:00.118) | `SUSPEITA` +5,1 s, `MORTA` +9,1 s, 3 `REPARACAO` (a partir de `selados/`) +12,6 s |
| Líder parado, disco apagado e líder reiniciado (19:35:23) | B, C e D religaram-se em cerca de 3 s; `MANIFESTO-ESCOLHIDO v13 de B`; `RECUPERADO;1;95;95` 14 s depois do arranque; próximo LSN 96; **nenhum `DELETE`** |
| A religada sem token (19:40:28) | `EXCESSO 4/3` e `REMOVIDO` em 3 chunks, todos retirados de B (o desempate já observado); `POSSE` de A OK |
| `/recuperar 1 95` | 95 registos, nada em falta, 283 ms |
| `/registar teste` | LSN 96, selado e `DURAVEL` com 2 ACK em 125 ms |

- Não houve `REGRESSO A`. O líder novo nunca viu A morrer: o estado `MORTA` estava só na memória do
  líder antigo. As cópias de A já vinham no manifesto, por isso também não houve `INVENTARIO +A`.
- O passo 9 (`/estado` e `/registar` durante a recuperação) não se viu, porque a recuperação foi
  rápida. Na defesa: arrancar o líder com `-Dtpf.esperaManifesto=30000`.
- Observação cosmética: no chunk do LSN 96 apareceu `SUBREPLICADO 1/3` entre o 1.º e o 2.º ACK,
  enquanto a distribuição inicial ainda estava em curso.

## Auditoria contra a Issue: experiências e critérios de aceitação (08/12/2026)

O Tiago pediu para validar tudo contra a Issue antes de continuar. Decisão: **implementar tudo**.

**Critérios de aceitação**

| # | Critério | Código e testes | Ensaio | Estado |
|---|---|---|---|---|
| 1 | `SUSPEITA` não repara; `MORTA` repara até R | `copiaEmReplicaMortaNaoContaESuspeitaConta` | `MORTA` sim (11(a)); `SUSPEITA` nunca ensaiada (falta `kill -STOP` no Windows) | parcial |
| 2 | `selados/` ou `FETCH` verificado | `semBytesLocaisFazFetchEVerificaHashAntes`, `bytesLocaisCorrompidosSaoDetetadosEVaiPorFetch` | só o caminho `selados/` | parcial |
| 3 | Regresso → `INVENTARIO`, excesso nas de menos espaço, desconhecidos apagados | testes do `onInventario` e `removerExcesso` | 11(a) | feito |
| 4 | `.bin` alterado detetado e reposto | `posseCertaOkErradaRetiraCopia` | 11(f) por fazer | parcial |
| 5 | Réplica guarda só o manifesto mais alto, atómico, versão no `HB` | código feito; **sem testes na réplica** para `MANIFESTO`, `FETCH`, `DELETE`, `POSSE?` | indireto (`HB` com a versão) | parcial |
| 6 | `/recuperar` exato, só réplicas, contorna cópia corrompida | `RecoveryTest` | ao vivo: 95 registos | feito |
| 7 | Hash antes de decifrar (chunks e manifestos) | `ChunkCrypto.open` passo 1; `textoCifradoAlteradoFalhaNoHash` | — | feito |
| 8 | Recuperação total com `RECUPERADO` e LSN seguinte | `RecoveryTest` | automático e ao vivo | feito |
| 9 | Manifesto antigo ignorado; Falha 5 visível | `escolheAVersaoMaisAltaQueAutentica...` | Falha 5 nunca ensaiada | parcial |
| 10 | `/config r` converge | `excessoIgnoraChunkPendenteEConvergeParaNovoR` | 11(d) por fazer | parcial |
| 11 | `ArquivoCheck` com 6 secções, 0 perdidos, 0 em claro | `ArquivoCheckTest` | automático: sim; ao vivo: faltam as pastas das réplicas | feito |
| 12 | Experiências 1–8 e tabelas da secção 13 | — | só 11(a) | **por fazer** |

**Experiências**

| # | Experiência | Estado |
|---|---|---|
| 1 | 11(a) Figura 4 | feito (automático e ao vivo); diferença documentada: os LSN 91–95 recuperam-se porque o líder só morre depois do manifesto que os inclui |
| 2 | 11(b) colocação, α = 0, 1, 2 | por fazer |
| 3 | 11(c) falha de réplica durante rajada, 3 vezes | por fazer |
| 4 | 11(d) `/config r` 2, 4, 3 e réplica E | por fazer |
| 5 | 11(e) falha do líder durante rajada | por fazer |
| 6 | 11(e) variante, `manifesto.bin` antigo | parcial (A regressa com o antigo no automático; a troca do ficheiro não foi feita) |
| 7 | 11(f) adulteração em B, C e D | por fazer |
| 8 | Falhas 1–6 | ganchos 4 e 5 no código, nunca ensaiados; 1, 2, 3 e 6 por implementar |

**README:** continua o da E2-03, exceto a secção Concorrência. Falta: título e Issue, parâmetros e
mensagens novas, formato do manifesto, justificação de `MANIFESTO_MS`, quantificação da janela de
durabilidade, comandos `/config` e `/recuperar`, tabelas da secção 13 e as 10 perguntas de reflexão
da E2-04.

**Decisões do Tiago para fechar o que falta (08/12/2026):**
- **Falha 1:** o `ArquivoCheck` deteta a sobreposição somando, por réplica, os bytes que o catálogo
  lhe atribuiu (incluindo os chunks que ela recusou) e comparando com a quota, e conta os eventos
  `QUOTA` (STORE recusados) em `eventos-<replica>.txt`. A réplica já recusa um STORE acima da quota,
  por isso os ficheiros nunca a ultrapassam: o que se mostra é que o líder prometeu mais espaço do
  que havia.
- **`kill -STOP` no Windows:** script PowerShell que chama `NtSuspendProcess`/`NtResumeProcess`
  (congela o processo como o `kill -STOP`, sem instalar nada).
- **Experiências:** um programa automático por experiência (como o `Ensaio11a`), repetível e com
  medições; a demonstração ao vivo na defesa fica com o 11(a), já feito.
- Commit da correção da recuperação feito antes de começar (`3d5c76e`).

### O que o Épico 2 (issue #19, secções 4.4–4.5) acrescenta à Issue E2-04

Ler com `gh issue view 19 -R cunhaestgv/SD-2026-2027`. Pontos que mudam o que estava feito ou planeado:
- **11(a):** "injete mais 5 registos e **termine o líder antes de `SELAGEM_MS`**" e "confirme ... a
  **perda dos últimos 5 registos**". O nosso ensaio esperava pela selagem e pelo manifesto, por isso
  recuperava 1–95. Tem de ser refeito: matar o líder logo a seguir aos 5 registos.
- **11(b):** ocupação de cada réplica **a cada 10 s**, até ao primeiro `SUBREPLICADO`.
- **11(c):** voltar a arrancar a réplica **60 s depois** de R estar reposto; 3 vezes, réplicas diferentes.
- **11(f):** com os processos a correr: 1 byte alterado em B, conteúdo de dois `.bin` trocado em C,
  três `.bin` apagados em D; depois **`/recuperar` de todo o intervalo e esperar 3 minutos**. (A
  Issue E2-04 diz "recuperação total".)
- **Secção 12:** tabela das falhas com as colunas "Lado onde surgiu | Detetada por `ArquivoCheck`? |
  O que permitiu concluir".
- **Secção 13:** duas tabelas. Métricas (11(a)–(d)): tempo de um registo até `DURAVEL` (médio/máximo),
  volume até ao 1.º `SUBREPLICADO` por α, desvio-padrão no fim de 11(b) por α, início e duração da
  reparação, convergência de `/config r` 2/4/3, parte dos chunks novos em E, chunks com cópias ≠ R,
  texto em claro. Cenários (11(c), 11(e), 11(f)): escritas aceites durante a falha, menor número de
  cópias, registos perdidos, quem detetou e quando, reposição sem intervenção.
- **Secção 14:** 7 perguntas de reflexão (colocação, fator de replicação, zero-knowledge, catálogo e
  manifesto, integridade, líder único, limites), além das 10 da Issue E2-04. Uma delas pergunta
  "por que razão `ArquivoCheck` não detetou o nonce fixo".

**Decisões do Tiago sobre o Épico (08/12/2026):**
- **Nonce fixo (Falha 6):** a verificação de nonces repetidos fica no `ArquivoCheck`, mas **desligada
  por omissão** (opção `--cabecalhos`). As 6 secções especificadas não a fazem, o que responde à
  pergunta da secção 14 tal como está; na defesa mostra-se que, com a opção, a falha é visível.
- **11(f):** as duas coisas, por ordem: `/recuperar` de todo o intervalo e 3 minutos com tudo a
  correr (Épico) e depois uma recuperação total (Issue).
- **11(e) e o novo 11(a):** o líder corre num **processo próprio**, sem Discord, controlado por
  comandos no stdin, para ser terminado com `destroyForcibly` (equivalente a `kill -9`).

## Experiências automáticas: resultados e correções (08/12/2026)

Corridas com `tpf.Experiencias` (secção 4 do ENSAIOS). Os valores estão no README, nas tabelas 12
e 13. As pastas estão em `ensaios-saida/exp-*`, fora do Git.

**Correções às próprias experiências**, encontradas ao rever os resultados:

- `suspeita` não arrancava: o `master.key` antigo é só de leitura (o `ChunkCrypto` grava-o
  assim), e a limpeza da pasta falhava. A limpeza passou a tirar o atributo antes de apagar.
- `falha1` com as quotas do 11(b) não mostrava sobreposição. Com a margem de 64 KiB, seria
  preciso prometer mais de 8 chunks à mesma réplica entre dois `HB` (2 s).
  - Passou a usar quotas de 24 KiB e `MARGEM_BYTES` = 0, mais `falha1-base` nas mesmas condições
    sem a falha.
  - Resultado: com a falha, picos de 100–200 % da quota e 7 `STORE` recusados. Sem ela, 50–67 %
    e 0 recusas.
  - **Para a defesa:** a margem esconde a Falha 1, mas não a corrige.
- "Menor número de cópias" em 11(c) dava 0 e depois 1. O problema era contar chunks acabados de
  selar, com 0 ou 1 `ACK` durante alguns milissegundos. Agora só conta chunks com pelo menos
  W_MIN cópias: dá 2 (R − 1) nas três falhas.
- "Início da reparação" em 11(c) apanhava uma reparação anterior a `MORTA`, vinda de um
  `POSSE_FALHOU` (ver abaixo). Passou a contar como o `ArquivoCheck`, só depois de `MORTA`.
- 11(f), fase 2: a recuperação total corria depois de a fase 1 já ter reparado tudo, por isso não
  havia nada para detetar. Agora a fase 2 faz 6 alterações novas, noutros chunks, e mata o líder
  logo a seguir. As 6 deram `COPIA_PERDIDA` 14,9 s depois do arranque do líder novo.
- 11(d): E recebeu 2/7 dos chunks novos numa corrida (esperado ≈ 60 %). Com 7 chunks a variação
  é grande, por isso fizeram-se 3 corridas: 10/21 = 47,6 %.

**Observações para a defesa:**

- **11(b):** o α muda pouco (desvio 17,9 → 12,1 → 11,3 pp), porque com N = 4 e R = 3 cada chunk vai
  para 3 das 4 réplicas. A tem 40 % da capacidade, mas só pode receber 1/3 das cópias. Em todos
  os α, o primeiro `SUBREPLICADO` aparece quando B e C deixam de ter espaço para chunk + margem.
- **11(f):** o `INVENTARIO` da réplica (código da E2-03) só lista ficheiros cujo SHA-256 é o nome.
  É o terceiro detetor, ao lado do hash na leitura e do `POSSE?`.
  - Na fase 1, um chunk trocado em C não foi desafiado em 3 minutos. Há 36 pares (réplica,
    chunk) e um desafio a cada 5 s, o que dá em média 180 s até um par concreto.
  - Nessa fase os chunks adulterados sobrepunham-se (o mesmo chunk alterado em B e apagado em D),
    por isso houve chunks com só 1 cópia válida, sem perda.
- **Falha 5:** 135 registos duráveis "perdidos" e o LSN 28 reutilizado. A regra do `DELETE`
  adiado salvou os chunks em A, B e C, que anunciavam v4 > v1. D, com o manifesto v1, recebeu
  `DELETE`.
- **Falha 3:** o líder marcou `DURAVEL` com o `ACK` falso de D e o de B, quando só havia uma cópia
  real. O `ArquivoCheck` acusa `catalogo diferente da realidade = 1`.
- **Falha 6:** o salt aleatório por chunk dá DEKs diferentes, por isso o nonce repetido não repete
  o keystream. Continua a ser um erro.
- **Janela de reparação real:** o estado das réplicas só é avaliado a cada `PERIODO_HB_MS`, por
  isso `MORTA` cai entre *t*f + 8 e *t*f + 12 s e a reparação até *t*f + 17 s. Medido: 10,0–14,5 s.

### Decisão do Tiago: `POSSE?` sem resposta de uma réplica parada (opção a)

Em `suspeita` (A suspensa 8 s, sem Falha 4) houve 1 `REPARACAO`, e o mesmo em 11(c) com `kill -9`:

1. o `POSSE?` foi enviado a A quando ainda estava `VIVA`, mas já parada;
2. sem resposta em 4 s, deu `POSSE_FALHOU` e a cópia saiu do catálogo;
3. a ronda seguinte "reparou" para a própria A (excluída só por já não estar no catálogo).

A cópia estava intacta: o `POSSE?` seguinte a A deu `OK`. É a letra da Issue (5.3: "não chegar em
`ACK_TIMEOUT_MS` → `POSSE_FALHOU`"), mas choca com o espírito do critério "`SUSPEITA` não provoca
reparações".

Opções:
1. Na expiração, se a réplica já não estiver `VIVA`, registar `POSSE-ADIADA` sem retirar a cópia
   (o desafio já foi gasto e não se repete). Se for uma falha real, `MORTA` trata dela.
2. Também não escolher como destino de reparação uma réplica `SUSPEITA`.
3. Deixar como está e explicar na defesa.

**Decisão do Tiago (08/12/2026): opção (a).**

Implementação (`Reconciler.expirarPosse`):
- O desafio sem resposta só dá `POSSE_FALHOU` se a réplica continuar `VIVA` **e** tiver mandado
  pelo menos um `HB` depois de o desafio sair (`EmCurso.enviadoEm` comparado com
  `ultimoHeartbeat`). Caso contrário regista `POSSE-ADIADA` e a cópia fica no catálogo.
- **Porquê também o `HB`:** uma réplica que pára logo depois de um `HB` ainda está `VIVA` quando o
  desafio expira. Fica `SUSPEITA` só 6 s depois do último `HB`, avaliado a cada 2 s, e o desafio
  expira aos 4 s. Só com o estado, o caso de `suspeita` continuaria a dar `POSSE_FALHOU`.
- Uma réplica que continua a mandar `HB` mas não responde, ou que responde errado (mesmo
  `SUSPEITA`), continua a dar `POSSE_FALHOU`: está a funcionar e não tem os bytes.
- O desafio já foi gasto (`consumir` antes de enviar) e não se repete.
- Testes novos em `ReconcilerTest` (222/222):
  - `semRespostaDeReplicaSemHbFicaAdiada`;
  - `semRespostaDeReplicaSuspeitaFicaAdiada`;
  - `respostaErradaDeReplicaSuspeitaFalhaNaMesma`.
  - `semRespostaFalhaERespostaTardiaEIgnorada` passou a mandar um `HB` depois do desafio.

**Limitação (para a defesa):** uma réplica maliciosa podia deixar de mandar `HB` durante ~4 s
sempre que recebe um `POSSE?`, sem chegar a `SUSPEITA` (6 s), e escapar a todos os desafios.
Continuaria a ser apanhada pelo hash na leitura (`/recuperar`, `FETCH` de reparação) e não pelo
desafio. Correção possível: contar as `POSSE-ADIADA` seguidas por réplica e, à terceira, tratar
como falha.
