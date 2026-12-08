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

## 4. Falhas injetadas

Ativam-se com uma propriedade no comando do líder, por exemplo `-Dtpf.falhas=5`, ou várias com
`-Dtpf.falhas=4,5`.

| Falha | Efeito | Ensaio |
|---|---|---|
| 4 | O reconciliador conta só as réplicas VIVA (uma SUSPEITA já provoca reparação) | `kill -STOP` de uma réplica durante 10 s |
| 5 | `recuperarTudo` aceita o primeiro manifesto que autentica | 11(e) variante, com um `manifesto.bin` antigo numa réplica |

*(As falhas 1, 2, 3 e 6 ficam documentadas quando forem implementadas.)*

## 5. Verificar o arquivo (`ArquivoCheck`)

O `ArquivoCheck` lê apenas ficheiros. Não abre ligações e não usa a `master.key`.

```
ArquivoCheck <pastaLider> <pastaReplica>... [falhas.txt] [--referencia <eventos-lider-antes.txt>]
```

Regras dos argumentos:

- O primeiro argumento é a pasta do líder.
- Os outros argumentos que forem **pastas** são pastas de réplicas (`dados-<id>`).
- Um argumento que seja um **ficheiro** é o `falhas.txt`.
- `--referencia` pode aparecer em qualquer posição.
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
| 3. Ocupação | Bytes dos chunks em cada réplica a dividir pela quota (evento `ARRANQUE` em `eventos-<id>.txt`). Mostra a média e o desvio-padrão (populacional) |
| 4. Reparações | Para cada linha de `falhas.txt`: instante de MORTA, primeira `REPARACAO` e último `ACK` dessas reparações, e o número de chunks reparados |
| 5. Zero-knowledge | Procura todas as sequências de 9 caracteres dos registos (autor, canal, texto) em todos os ficheiros das réplicas. Esperado: 0 |
| 6. Integridade | Eventos `INTEGRIDADE` e `POSSE_FALHOU` por réplica |
