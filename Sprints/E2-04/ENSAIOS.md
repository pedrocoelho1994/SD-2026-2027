# E2-04 · Como executar os ensaios

Este guia tem duas formas de executar o ensaio 11(a) (Figura 4):

- **Automática** (secção 2): um só comando, sem Discord. Serve para repetir o ensaio e recolher
  medições.
- **Manual em vários terminais** (secção 3): com o Discord. É a forma a usar na defesa.

Todos os comandos são executados a partir de `Sprints/E2-04`.

## 1. Preparação

Requisitos: Java 17+ e Maven.

```bash
mvn test-compile                      # líder + ferramentas de ensaio
(cd tpf-replica && mvn package)       # réplica: tpf-replica/target/tpf-replica-1.0-SNAPSHOT.jar
```

Os dados gerados não vão para o Git: `dados-*`, `master.key`, `replicas.txt`, `catalogo.txt`,
`desafios.txt`, `manifesto.bin`, `eventos-*.txt` e `ensaios-saida/` estão no `.gitignore`.

## 2. Ensaio 11(a) automático (sem Discord)

> Este programa (`Ensaio11a`) foi o primeiro ensaio automático e continua útil para a variante
> `replicasTardias`. O 11(a) **do Épico**, em que o líder termina antes de `SELAGEM_MS` e os
> últimos 5 registos se perdem, é a experiência `a` da secção 4. Aqui os 5 registos chegam a ser
> selados antes de o disco ser apagado.

```bash
mvn test-compile exec:java -Dexec.classpathScope=test -Dexec.mainClass=tpf.Ensaio11a -Dtpf.CHUNK_MAX_BYTES=8192
```

Variante `-Densaio.replicasTardias=true`: B, C e D param antes do arranque do líder novo e só
voltam 18 s depois (o que aconteceu no ensaio ao vivo, com o backoff de religação). O líder novo
tem de esperar pela maioria e recuperar tudo, sem `DELETE` de desconhecidos. Numa pasta com
espaços no caminho, passar o jar da réplica como caminho relativo à pasta das réplicas, porque o
`exec.args` divide nos espaços:

```bash
mvn test-compile exec:java -Dexec.classpathScope=test -Dexec.mainClass=tpf.Ensaio11a -Dtpf.CHUNK_MAX_BYTES=8192 -Densaio.replicasTardias=true "-Dexec.args=ensaios-saida/11a ../../../tpf-replica/target/tpf-replica-1.0-SNAPSHOT.jar"
```

O ensaio dura cerca de 1 minuto. O líder corre no mesmo processo e as réplicas A–D são processos
separados. A falha de A é abrupta, equivalente a `kill -9`. Passos:

1. Arranca 4 réplicas e regista 90 registos (7 chunks com 3 cópias).
2. Termina A e espera que fique MORTA e que os chunks sejam reparados.
3. Regista mais 5 registos (LSN 91–95).
4. Para o líder e apaga o disco dele, exceto `master.key` e `replicas.txt`.
5. Arranca um líder novo (recuperação total) e faz A regressar com o manifesto antigo.

Os resultados ficam em `ensaios-saida/11a/`:

| Ficheiro | Conteúdo |
|---|---|
| `lider/` | Disco do líder novo |
| `replicas/` | Disco e eventos das réplicas |
| `eventos-lider-antes.txt` | Eventos do líder antigo (referência do `ArquivoCheck`) |
| `falhas.txt` | Instante da falha de A |
| `arquivocheck.txt` | Relatório do `ArquivoCheck` (secção 5) |

Resultado de referência (07/12/2026, Windows 11):

| Passo | Resultado |
|---|---|
| `kill -9` de A | MORTA aos 10 s; chunks reparados cerca de 10–14 s depois da falha |
| Recuperação total | `INVENTARIO-IGNORADO` de todas as réplicas; `MANIFESTO-IGNORADO v2 de A (antigo)`; `RECUPERADO;1;95;95` |
| Regresso de A | `EXCESSO 4/3` e `DELETE` na réplica com menos espaço livre |
| Registo seguinte | LSN 96 |
| `ArquivoCheck` | 95 aceites, 0 em falta, 0 duráveis perdidos; 8 chunks com `=R`; reparação: MORTA +10,2 s, 1.ª REPARACAO +14,6 s, último ACK +14,8 s (6 chunks); 0 ficheiros com texto em claro |

## 3. Ensaio 11(a) manual em vários terminais (defesa)

**Terminais:**

| Terminal | Pasta | Função |
|---|---|---|
| 1 | `Sprints/E2-04` | Líder (bot do Discord + `PubSubHub`) |
| 2–5 | `Sprints/E2-04/tpf-replica` | Réplicas A, B, C e D |
| 6 | `Sprints/E2-04` | Observar os eventos do líder |

### 3.1 Arrancar o líder (terminal 1)

macOS ou Linux:

```bash
read -s "DISCORD_TOKEN?Token do Discord: "; export DISCORD_TOKEN
export DISCORD_GUILD_ID="ID_DO_SERVIDOR"
mvn compile exec:java -Dexec.mainClass=tpf.LeaderBot -Dtpf.CHUNK_MAX_BYTES=8192
```

Windows (PowerShell):

```powershell
$s = Read-Host "Token do Discord" -AsSecureString
$env:DISCORD_TOKEN = [Runtime.InteropServices.Marshal]::PtrToStringAuto([Runtime.InteropServices.Marshal]::SecureStringToBSTR($s))
$env:DISCORD_GUILD_ID = "ID_DO_SERVIDOR"
mvn compile exec:java "-Dexec.mainClass=tpf.LeaderBot" "-Dtpf.CHUNK_MAX_BYTES=8192"
```

`-Dtpf.CHUNK_MAX_BYTES=8192` serve para haver vários chunks com 90 registos. Não guardar tokens
no Git.

### 3.2 Arrancar as réplicas (terminais 2–5)

1. No Discord, executar `/replica-token` **uma vez por réplica**. O token é de uso único.
2. Em cada terminal, na pasta `tpf-replica`, arrancar a réplica. Exemplo para A:

```bash
java -jar target/tpf-replica-1.0-SNAPSHOT.jar A ws://localhost:8765 10485760 <TOKEN_DE_A>
```

Repetir com B, C e D. Para religar uma réplica que já tem identidade, **omitir o token**.

### 3.3 Observar os eventos (terminal 6)

macOS ou Linux:

```bash
tail -f dados-lider/eventos-lider.txt
```

Windows (PowerShell):

```powershell
Get-Content dados-lider\eventos-lider.txt -Wait -Tail 20
```

### 3.4 Passos do ensaio

| # | Ação | O que se deve ver |
|---|---|---|
| 0 | Criar a pasta do ensaio: `mkdir -p ensaios-saida/manual` (PowerShell: `New-Item -ItemType Directory -Force ensaios-saida\manual`) | |
| 1 | `/estado` | 4 réplicas VIVA, R=3 |
| 2 | `/rajada 90 0` e esperar ~10 s; `/estado` | Chunks DURAVEL, todos com `=R` cópias, versão do manifesto a subir |
| 3 | **Falhar A**, abruptamente, e registar o instante (ver 3.5) | Ao fim de ~6 s `ESTADO A VIVA -> SUSPEITA`, sem reparações. Aos 10 s `-> MORTA`, depois `SUBREPLICADO` e `REPARACAO;<chunk>;selados;<destino>` |
| 4 | `/estado` | `<R=0`, reparações em curso 0. A continua com o manifesto antigo |
| 5 | `/rajada 5 0` e esperar ~10 s | Chunk dos LSN 91–95 DURAVEL; `MANIFESTO;<v>` |
| 6 | **Falhar o líder**: `Ctrl+C` no terminal 1 | As réplicas ficam a tentar religar (backoff) |
| 6b | **Só depois de o líder ter terminado**, copiar os eventos dele para fora da pasta (ver 3.7) | |
| 7 | **Apagar o disco do líder**, exceto `master.key` e `replicas.txt` (ver 3.6) | |
| 8 | Arrancar o líder com o mesmo comando de 3.1 | `RECUPERACAO;inicio`, `INVENTARIO-IGNORADO`, `MANIFESTO-ESCOLHIDO`, `RECUPERADO;1;95;95`. As réplicas noutras máquinas podem demorar até 30 s a religar (backoff): `RECUPERACAO;sem manifesto: responderam k/4 ... a aguardar` é normal e repete-se até chegarem |
| 9 | Durante a recuperação: `/estado` e `/registar` | `/estado` mostra `⏳ RECUPERANDO`; `/registar` é recusado |
| 10 | Religar A **sem token** | Se A ligar durante a recolha: `MANIFESTO-IGNORADO v<antiga> de A (antigo)`. Depois: `EXCESSO 4/3` e `REMOVIDO` nos chunks reparados. Não há `REGRESSO`: o líder novo nunca viu A morrer (o estado MORTA está em memória). As cópias de A já vinham no manifesto, por isso também não há `INVENTARIO +A` |
| 11 | `/recuperar 1 95` | 95 registos lidos **só das réplicas**, ordenados por LSN |
| 12 | `/registar teste` | Recebe o LSN 96 |
| 13 | Executar o `ArquivoCheck` (ver secção 5) | 0 registos duráveis perdidos, todos os chunks com `=R`, 0 ficheiros com texto em claro |

### 3.5 Falhar uma réplica de forma abrupta (`kill -9`)

O `Ctrl+C` também serve: para o líder, a réplica deixa de enviar HB. Mas a Issue pede uma falha
abrupta.

macOS ou Linux:

```bash
jps -l | grep tpf-replica       # mostra o PID de cada réplica
kill -9 <PID>
```

Windows (PowerShell):

```powershell
jps -l                           # mostra o PID de cada réplica
taskkill /F /PID <PID>
```

Se o `jps` não estiver no PATH (só o `java` está), procurar o PID da réplica A assim:

```powershell
Get-CimInstance Win32_Process -Filter "Name='java.exe'" | Where-Object CommandLine -match 'tpf-replica.* A ws' | Select-Object ProcessId, CommandLine
```

Para medir o tempo de reparação, o instante da falha fica registado em `falhas.txt` no mesmo
comando do `kill` (linha `<replica>;<instante>`, em UTC):

```bash
kill -9 <PID>; echo "A;$(date -u +%Y-%m-%dT%H:%M:%SZ)" >> ensaios-saida/manual/falhas.txt
```

```powershell
taskkill /F /PID <PID>; Add-Content ensaios-saida\manual\falhas.txt ("A;" + (Get-Date).ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ss.fffZ"))
```

Para ver que uma réplica SUSPEITA **não** provoca reparações, em macOS ou Linux:
`kill -STOP <PID>`, esperar entre 6 e 9 s, e depois `kill -CONT <PID>`. O Windows não tem
equivalente direto.

### 3.6 Apagar o disco do líder

macOS ou Linux:

```bash
find dados-lider -mindepth 1 ! -name master.key ! -name replicas.txt -delete
```

Windows (PowerShell):

```powershell
Remove-Item dados-lider\catalogo.txt, dados-lider\registos.log, dados-lider\eventos-lider.txt, dados-lider\manifesto.bin, dados-lider\desafios.txt -Force -ErrorAction SilentlyContinue
Remove-Item dados-lider\selados -Recurse -Force -ErrorAction SilentlyContinue
```

Os ficheiros a apagar estão todos nomeados, por isso este comando não consegue apagar a
`master.key` nem o `replicas.txt`. **Não usar comandos que apaguem a pasta inteira.** Num ensaio
de 08/12/2026, a pasta `dados-lider` foi apagada toda, com a `master.key`. Os dados nas réplicas
ficaram ilegíveis para sempre e o ensaio teve de recomeçar do zero.

**Antes do ensaio**, depois de as réplicas estarem registadas, fazer uma cópia de segurança da
chave e das identidades:

```powershell
Copy-Item dados-lider\master.key, dados-lider\replicas.txt ensaios-saida\backup-lider\
```

Deve ficar apenas `dados-lider/master.key` e `dados-lider/replicas.txt`. **Confirmar com
`ls dados-lider`** (`Get-ChildItem dados-lider` no PowerShell). No Windows, um ficheiro que o
antivírus tenha aberto por instantes pode não ser apagado. Se sobrar o `catalogo.txt`, o líder
arranca sem recuperação total. Se sobrar alguma coisa, repetir o comando. No arranque seguinte, o
líder deteta que existe `master.key` sem `catalogo.txt` e entra em recuperação total.

### 3.7 Guardar a referência antes de apagar o disco

O `ArquivoCheck` precisa de saber que LSN foram aceites. Depois de apagar o disco do líder,
nenhum ficheiro do sistema o sabe. Por isso, **antes de apagar**, copia-se o
`eventos-lider.txt` para fora de `dados-lider`:

```bash
cp dados-lider/eventos-lider.txt ensaios-saida/manual/eventos-lider-antes.txt
```

```powershell
Copy-Item dados-lider\eventos-lider.txt ensaios-saida\manual\eventos-lider-antes.txt
```

A cópia tem de ser feita **depois** de o líder ter terminado (passo 6). Se for feita antes, os
eventos do fim da rajada ficam de fora. Cada evento é escrito no ficheiro logo que acontece,
sem buffer. Esta cópia é um instrumento do experimentador: o sistema nunca a lê.

## 4. Experiências 11(a)–11(f) e falhas injetadas (automático)

O programa `tpf.Experiencias` (em `src/test/java`) corre cada experiência do Épico 2 (secção 4.4) de
forma repetível. O líder corre num **processo próprio** (`tpf.LiderLocal`, sem Discord, controlado
por comandos no stdin), para poder ser terminado com `destroyForcibly`, equivalente a `kill -9`. As
réplicas são o jar do `tpf-replica`. Usa o porto 18765, para não chocar com um líder normal.

```bash
(cd tpf-replica && mvn -q package -DskipTests)      # o jar tem de ter a Falha 3
mvn test-compile exec:java -Dexec.classpathScope=test -Dexec.mainClass=tpf.Experiencias -Dexec.args=c
```

Cada experiência escreve em `ensaios-saida/exp-<nome>/`: as pastas do líder e das réplicas,
`falhas.txt`, a saída dos processos, `medidas.txt` (valores para as tabelas 12 e 13 do README) e
`arquivocheck.txt`.

| Nome | O que faz |
|---|---|
| `a` | 11(a), Figura 4: 90 registos em 15 s, falha de A, reparação, mais 5 registos e o líder termina **antes de `SELAGEM_MS`** (os 5 perdem-se); líder novo só com `master.key` e `replicas.txt`; A regressa com o manifesto antigo |
| `b0`, `b1`, `b2` | 11(b) com α = 0, 1, 2: `/rajada 400 50` repetida até ao primeiro `SUBREPLICADO`, ocupação a cada 10 s em `ocupacao.csv`. Quotas 1 MiB, 256 KiB, 512 KiB e 768 KiB (proporção 8:2:4:6) |
| `c` | 11(c): durante `/rajada 300 100`, termina A, depois B, depois C; cada uma volta 60 s depois de R estar reposto |
| `d` | 11(d): `/config r 2`, `4`, `3`; réplica E de 10 MB e mais 200 registos |
| `e` | 11(e): o líder termina a meio de `/rajada 300 100`; disco apagado; recuperação total |
| `e-variante` | 11(e) com o `manifesto.bin` de D trocado pela cópia guardada no início (D religa-se primeiro) |
| `f` | 11(f): 1 byte alterado em B, dois `.bin` trocados em C, três `.bin` apagados em D. Fase 1 (Épico): `/recuperar` de tudo e 3 minutos com os processos a correr. Fase 2 (Issue): as mesmas alterações noutros chunks e, logo a seguir, recuperação total |
| `suspeita` | Critério "uma réplica `SUSPEITA` não provoca reparações": A suspensa 8 s (fica `SUSPEITA`, não chega a `MORTA`) |
| `falha1` … `falha6`, `falha1-base` | As falhas injetadas (tabela abaixo) |

### Falhas injetadas

Ativam-se com `-Dtpf.falhas=<n>` (várias: `-Dtpf.falhas=4,5`) no comando do líder; a Falha 3 no
comando da **réplica**. O programa `Experiencias` já as ativa.

| Falha | Efeito | Experiência |
|---|---|---|
| 1 | `reserveAndChoose` escolhe mas não reserva: o líder promete mais do que a quota | `falha1`: `/rajada 200 10`, quotas de 24 KiB (2 chunks) e `MARGEM_BYTES` = 0; `falha1-base` é a mesma corrida sem a falha. Com a margem de 64 KiB a falha não se vê a este volume: seria preciso prometer mais de 8 chunks à mesma réplica entre dois `HB` |
| 2 | `chunkId` = SHA-256 do texto **em claro** | `falha2` |
| 3 | A réplica envia `ACK` antes de gravar e termina logo a seguir (código 137) | `falha3`: só a réplica D tem a falha |
| 4 | O reconciliador conta só as réplicas `VIVA` | `falha4`: A suspensa 10 s |
| 5 | `recuperarTudo` aceita o primeiro manifesto que autentica | `falha5`: como `e-variante`, com o líder novo em `-Dtpf.falhas=5` |
| 6 | Nonce fixo a zero em todos os chunks (o salt continua aleatório) | `falha6`; `ArquivoCheck` normal e com `--cabecalhos` |

### `kill -STOP` / `kill -CONT` no Windows

O Windows não tem sinais. O script `suspender.ps1` congela todas as threads do processo com
`NtSuspendProcess` (da própria `ntdll.dll`) e retoma-as com `NtResumeProcess`, como o `kill -STOP`
e o `kill -CONT`: o processo não morre nem fecha a ligação, só deixa de correr.

```powershell
.\suspender.ps1 -Replica A -Segundos 8     # suspende A, espera 8 s e retoma
.\suspender.ps1 -Replica A                 # só suspende (kill -STOP)
.\suspender.ps1 -Replica A -Retomar        # só retoma (kill -CONT)
```

Se o PowerShell recusar scripts: `powershell -ExecutionPolicy Bypass -File .\suspender.ps1 ...`.

## 5. Verificar o arquivo (`ArquivoCheck`)

O `ArquivoCheck` lê apenas ficheiros. Não abre ligações e não usa a `master.key`.

```
ArquivoCheck <pastaLider> <pastaReplica>... [falhas.txt] [--referencia <eventos-lider-antes.txt>] [--cabecalhos]
```

Regras dos argumentos:

- O primeiro argumento é a pasta do líder.
- Os outros argumentos que forem **pastas** são pastas de réplicas (`dados-<id>`).
- Um argumento que seja um **ficheiro** é o `falhas.txt`.
- `--referencia` e `--cabecalhos` podem aparecer em qualquer posição.
- Se o ficheiro de referência ou outro caminho não existir, o comando termina com erro.

Depois do ensaio manual:

```bash
mvn -q compile exec:java -Dexec.mainClass=tpf.ArquivoCheck -Dexec.args="dados-lider tpf-replica/dados-A tpf-replica/dados-B tpf-replica/dados-C tpf-replica/dados-D ensaios-saida/manual/falhas.txt --referencia ensaios-saida/manual/eventos-lider-antes.txt"
```

No PowerShell, pôr `"-Dexec.mainClass=tpf.ArquivoCheck"` e `"-Dexec.args=..."` entre aspas.

| Secção | O que mede |
|---|---|
| 1. Durabilidade | LSN aceites (`REGISTO` na referência) que faltam no `registos.log` final. Os que faltam dividem-se em: nunca selados, selados sem `DURAVEL` e **duráveis perdidos**, que têm de ser 0. Sem referência, só se detetam buracos até ao último LSN presente; os LSN posteriores ficam indeterminados |
| 2. Replicação final | Catálogo comparado com os `.bin` reais (o SHA-256 tem de coincidir com o nome). Mostra cópias corrompidas, chunks órfãos e as contagens `<R`, `=R` e `>R` |
| 3. Ocupação | Bytes dos chunks em cada réplica a dividir pela quota (evento `ARRANQUE` em `eventos-<id>.txt`). Mostra a média e o desvio-padrão (populacional). **Sobreposição de quotas** (Falha 1): ao longo dos eventos do líder, bytes confirmados mais `STORE` sem `ACK` (expiram ao fim de `ACK_TIMEOUT_MS`); se o pico passar a quota, ou houver `STORE` recusados por quota (evento `QUOTA` da réplica), assinala `SOBREPOSICAO DE QUOTAS` |
| 4. Reparações | Para cada linha de `falhas.txt`: instante de MORTA, primeira `REPARACAO` e último `ACK` dessas reparações, e o número de chunks reparados |
| 5. Zero-knowledge | Procura todas as sequências de 9 caracteres dos registos (autor, canal, texto) em todos os ficheiros das réplicas. Esperado: 0 |
| 6. Integridade | Eventos `INTEGRIDADE`, `POSSE_FALHOU` e `COPIA_PERDIDA` por réplica. `.bin` cujo nome não é o SHA-256 do conteúdo, nas réplicas e em `selados/` (Falha 2). Só com `--cabecalhos`: nonces repetidos entre chunks diferentes nos `.hdr` (Falha 6). Sem a opção, a verificação não é feita, como nas 6 secções especificadas |
