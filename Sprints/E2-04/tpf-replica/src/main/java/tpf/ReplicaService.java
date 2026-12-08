package tpf;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

public final class ReplicaService implements AutoCloseable {

    // E2-04 - Falha injetada 3 (-Dtpf.falhas=3 no comando da réplica).
    private static final boolean FALHA_3 = java.util.Arrays
            .stream(System.getProperty("tpf.falhas", "").split(","))
            .map(String::trim)
            .anyMatch("3"::equals);

    private final String id;
    private final URI url;
    private final long quotaBytes;

    private final ReplicaIdentity identidade;
    private final Path diretorio;
    private final Path ficheiroEventos;

    private final HttpClient cliente;

    private final ScheduledExecutorService scheduler =
            Executors.newSingleThreadScheduledExecutor();

    private final Object lockDados = new Object();
    private final Object lockEnvio = new Object();

    private volatile String token;
    private volatile boolean autenticada;
    private volatile boolean emExecucao = true;

    private volatile WebSocket socket;

    private long usados;
    private long backoffMs = Wire.BACKOFF_MIN_MS;

    // E2-04: manifesto guardado (protegido por lockDados).
    // O ficheiro contém a mensagem MANIFESTO completa, incluindo a versão,
    // por isso versão e conteúdo mudam sempre juntos numa única escrita atómica.
    private final Path ficheiroManifesto;
    private long versaoManifesto;

    private CompletableFuture<WebSocket> ultimoEnvio =
            CompletableFuture.completedFuture(null);

    private ReplicaService(
            String id,
            URI url,
            long quotaBytes,
            String token) throws Exception {

        if (quotaBytes <= 0) {
            throw new IllegalArgumentException(
                    "A quota deve ser superior a zero.");
        }

        if (!"ws".equalsIgnoreCase(url.getScheme())
                && !"wss".equalsIgnoreCase(url.getScheme())) {

            throw new IllegalArgumentException(
                    "O URL deve utilizar ws ou wss.");
        }

        this.id = id;
        this.url = url;
        this.quotaBytes = quotaBytes;
        this.token = token;

        this.identidade =
                ReplicaIdentity.carregarOuCriar(id);

        this.diretorio = identidade.getDiretorio();

        this.ficheiroEventos =
                Path.of("eventos-" + id + ".txt");

        this.cliente = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(10))
                .build();

        this.usados = calcularEspacoUsado();

        this.ficheiroManifesto =
                diretorio.resolve("manifesto.bin");

        this.versaoManifesto = lerVersaoManifesto();
    }

    /** Lê a versão do manifesto guardado; 0 se não existir ou estiver ilegível. */
    private long lerVersaoManifesto() {

        if (!Files.isRegularFile(ficheiroManifesto)) {
            return 0L;
        }

        try {

            return Wire.Manifesto.decode(
                    Files.readString(
                            ficheiroManifesto,
                            StandardCharsets.UTF_8)).versao();

        } catch (Exception e) {

            registarEvento(
                    "ERRO", "manifesto.bin ilegivel; versao 0");

            return 0L;
        }
    }

    private long calcularEspacoUsado() throws IOException {

        long total = 0;

        try (Stream<Path> ficheiros = Files.list(diretorio)) {

            for (Path ficheiro : ficheiros.toList()) {

                // Só os chunks (<sha256>.bin); o manifesto.bin não conta para a quota.
                if (Files.isRegularFile(ficheiro)
                        && ficheiro.getFileName()
                                .toString().matches("[a-f0-9]{64}\\.bin")) {

                    total = Math.addExact(
                            total, Files.size(ficheiro));
                }
            }
        }

        return total;
    }

    private synchronized void registarEvento(
            String evento,
            String detalhe) {

        String linha = Instant.now()
                + ";" + evento
                + ";" + detalhe;

        System.out.println(linha);

        try {

            Files.writeString(
                    ficheiroEventos,
                    linha + System.lineSeparator(),
                    StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE,
                    StandardOpenOption.APPEND);

        } catch (IOException e) {

            System.err.println(
                    "ERRO ao escrever ficheiro de eventos.");
        }
    }

    private CompletableFuture<WebSocket> enviar(
            WebSocket destino,
            String mensagem) {

        synchronized (lockEnvio) {

            ultimoEnvio = ultimoEnvio.thenCompose(
                    anterior -> destino.sendText(
                            mensagem, true));

            return ultimoEnvio;
        }
    }

    private CompletableFuture<WebSocket> publicar(
            WebSocket destino,
            String mensagem) {

        return enviar(
                destino,
                "PUB;" + Wire.TOPICO_LIDER
                        + ";" + mensagem);
    }

    private void enviarHeartbeat(WebSocket destino) {

        if (!emExecucao
                || !autenticada
                || socket != destino) {

            return;
        }

        long espacoUsado;
        long versao;

        synchronized (lockDados) {
            espacoUsado = usados;
            versao = versaoManifesto;
        }

        // E2-04: HB;<id>;<usados>;<quota>;<versaoManifesto>
        publicar(
                destino,
                "HB;" + id
                        + ";" + espacoUsado
                        + ";" + quotaBytes
                        + ";" + versao)

                .exceptionally(erro -> {

                    destino.abort();

                    return null;
                });
    }

    private List<String> obterInventario()
            throws IOException {

        synchronized (lockDados) {

            List<String> chunks = new ArrayList<>();

            try (Stream<Path> ficheiros =
                         Files.list(diretorio)) {

                for (Path ficheiro : ficheiros.toList()) {

                    String nome = ficheiro.getFileName()
                            .toString();

                    if (!nome.matches(
                            "[a-f0-9]{64}\\.bin")) {

                        continue;
                    }

                    String chunkId = nome.substring(
                            0, nome.length() - 4);

                    Path hdr = diretorio.resolve(
                            chunkId + ".hdr");

                    if (Files.isRegularFile(ficheiro)
                            && Files.isRegularFile(hdr)
                            && sha256(Files.readAllBytes(
                                    ficheiro)).equals(chunkId)) {

                        chunks.add(chunkId);
                    }
                }
            }

            chunks.sort(String::compareTo);

            return chunks;
        }
    }

    /** INVENTARIO;<replica>;<pedido>;<n>;<chunkId>,... (E2-04) */
    private CompletableFuture<WebSocket> enviarInventario(
            WebSocket destino,
            String pedido) throws IOException {

        return publicar(
                destino,
                new Wire.Inventario(
                        id, pedido, obterInventario()).encode());
    }

    private static String sha256(byte[] conteudo) {

        try {

            MessageDigest digest =
                    MessageDigest.getInstance("SHA-256");

            return HexFormat.of().formatHex(
                    digest.digest(conteudo));

        } catch (Exception e) {

            throw new IllegalStateException(
                    "SHA-256 indisponivel.", e);
        }
    }

    private static void gravarAtomico(
            Path destino,
            byte[] conteudo) throws IOException {

        Path temporario = Files.createTempFile(
                destino.getParent(),
                "chunk-",
                ".tmp");

        try {

            Files.write(temporario, conteudo);

            try (FileChannel canal = FileChannel.open(
                    temporario,
                    StandardOpenOption.WRITE)) {

                canal.force(true);
            }

            Files.move(
                    temporario,
                    destino,
                    StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING);

        } finally {

            Files.deleteIfExists(temporario);
        }
    }

    private void enviarAck(
            WebSocket destino,
            String chunkId) {

        publicar(
                destino,
                "ACK;" + id
                        + ";" + chunkId
                        + ";" + chunkId)

                .exceptionally(erro -> {

                    destino.abort();

                    return null;
                });
    }

    private void tratarStore(
            WebSocket destino,
            String mensagem) {

        String[] partes = mensagem.split(";", -1);

        if (partes.length != 4) {

            registarEvento(
                    "ERRO", "Formato STORE invalido");

            return;
        }

        String chunkId = partes[1];

        if (!chunkId.matches("[a-f0-9]{64}")) {

            registarEvento(
                    "ERRO", "Identificador de chunk invalido");

            return;
        }

        try {

            byte[] hdr = Base64.getDecoder()
                    .decode(partes[2]);

            byte[] bin = Base64.getDecoder()
                    .decode(partes[3]);

            if (hdr.length == 0
                    || !sha256(bin).equals(chunkId)) {

                registarEvento(
                        "ERRO",
                        "Conteudo invalido " + chunkId);

                return;
            }

            synchronized (lockDados) {

                Path ficheiroBin = diretorio.resolve(
                        chunkId + ".bin");

                Path ficheiroHdr = diretorio.resolve(
                        chunkId + ".hdr");

                boolean existeBin =
                        Files.isRegularFile(ficheiroBin);

                boolean existeHdr =
                        Files.isRegularFile(ficheiroHdr);

                if (existeBin && existeHdr
                        && sha256(Files.readAllBytes(
                                ficheiroBin)).equals(chunkId)
                        && MessageDigest.isEqual(
                                Files.readAllBytes(ficheiroHdr),
                                hdr)) {

                    registarEvento(
                            "STORE",
                            chunkId + " DUPLICADO");

                    enviarAck(destino, chunkId);

                    return;
                }

                long tamanhoAnterior = existeBin
                        ? Files.size(ficheiroBin)
                        : 0L;

                long usadosSemAnterior =
                        usados - tamanhoAnterior;

                if (bin.length > quotaBytes
                        || usadosSemAnterior
                                > quotaBytes - bin.length) {

                    registarEvento(
                            "QUOTA", chunkId);

                    return;
                }

                if (FALHA_3) {
                    // E2-04, Falha 3: ACK antes de gravar e a réplica termina logo a seguir
                    // (como um kill -9 entre o ACK e a escrita). O líder conta uma cópia que
                    // nunca chegou ao disco.
                    registarEvento("FALHA3", chunkId + " ACK antes de gravar; replica terminada");
                    try {
                        publicar(destino, "ACK;" + id + ";" + chunkId + ";" + chunkId)
                                .get(2, java.util.concurrent.TimeUnit.SECONDS);
                    } catch (Exception ignorada) {
                        // termina de qualquer forma
                    }
                    Runtime.getRuntime().halt(137);
                }

                try {

                    gravarAtomico(ficheiroHdr, hdr);

                    gravarAtomico(ficheiroBin, bin);

                } finally {

                    usados = calcularEspacoUsado();
                }

                registarEvento(
                        "STORE",
                        chunkId + " " + bin.length);

                enviarAck(destino, chunkId);
            }

        } catch (Exception e) {

            registarEvento(
                    "ERRO",
                    "STORE " + chunkId
                            + " "
                            + e.getClass().getSimpleName());
        }
    }

    // =====================================================================
    // E2-04 - Novos pedidos do líder
    // =====================================================================

    private static boolean chunkIdValido(String chunkId) {
        return chunkId != null && chunkId.matches("[a-f0-9]{64}");
    }

    /**
     * FETCH → DATA. Devolve o .bin e o .hdr tal como estão em disco.
     * A réplica não verifica nem corrige o conteúdo: é o líder quem verifica.
     * Se o chunk não existir, não responde.
     */
    private void tratarFetch(WebSocket destino, String mensagem) {

        try {

            Wire.Fetch pedido = Wire.Fetch.decode(mensagem);

            if (!chunkIdValido(pedido.chunkId())) {
                registarEvento("ERRO", "FETCH com chunkId invalido");
                return;
            }

            byte[] bin;
            String hdr;

            synchronized (lockDados) {

                Path ficheiroBin = diretorio.resolve(pedido.chunkId() + ".bin");
                Path ficheiroHdr = diretorio.resolve(pedido.chunkId() + ".hdr");

                if (!Files.isRegularFile(ficheiroBin)
                        || !Files.isRegularFile(ficheiroHdr)) {
                    return;
                }

                bin = Files.readAllBytes(ficheiroBin);
                hdr = Files.readString(ficheiroHdr, StandardCharsets.UTF_8).trim();
            }

            // .hdr: keyVersion;saltBase64;nonceBase64
            String[] h = hdr.split(";", -1);

            if (h.length != 3) {
                registarEvento("ERRO", "FETCH " + pedido.chunkId() + " hdr invalido");
                return;
            }

            Wire.Data resposta = new Wire.Data(
                    id,
                    pedido.pedido(),
                    pedido.chunkId(),
                    Integer.parseInt(h[0]),
                    Base64.getDecoder().decode(h[1]),
                    Base64.getDecoder().decode(h[2]),
                    bin);

            registarEvento("FETCH", pedido.chunkId());

            publicar(destino, resposta.encode())
                    .exceptionally(erro -> {
                        destino.abort();
                        return null;
                    });

        } catch (Exception e) {

            registarEvento("ERRO", "FETCH " + e.getClass().getSimpleName());
        }
    }

    /** DELETE: apaga o .bin e o .hdr, atualiza o espaço usado e regista REMOVIDO. */
    private void tratarDelete(String mensagem) {

        try {

            String chunkId = Wire.Delete.decode(mensagem).chunkId();

            if (!chunkIdValido(chunkId)) {
                registarEvento("ERRO", "DELETE com chunkId invalido");
                return;
            }

            boolean existia;

            synchronized (lockDados) {

                existia = Files.deleteIfExists(diretorio.resolve(chunkId + ".bin"));
                existia |= Files.deleteIfExists(diretorio.resolve(chunkId + ".hdr"));

                usados = calcularEspacoUsado();
            }

            registarEvento("REMOVIDO", chunkId + (existia ? "" : " (inexistente)"));

        } catch (Exception e) {

            registarEvento("ERRO", "DELETE " + e.getClass().getSimpleName());
        }
    }

    /**
     * MANIFESTO vindo do líder: guarda em manifesto.bin apenas se a versão
     * for superior à guardada. Decisão do grupo: o ficheiro guarda a mensagem
     * completa (versão incluída), escrita de forma atómica.
     */
    private void tratarManifesto(String mensagem) {

        try {

            Wire.Manifesto m = Wire.Manifesto.decode(mensagem);

            synchronized (lockDados) {

                if (m.versao() <= versaoManifesto) {

                    registarEvento(
                            "MANIFESTO",
                            m.versao() + " IGNORADO (guardada " + versaoManifesto + ")");
                    return;
                }

                gravarAtomico(
                        ficheiroManifesto,
                        mensagem.getBytes(StandardCharsets.UTF_8));

                versaoManifesto = m.versao();
            }

            registarEvento("MANIFESTO", Long.toString(m.versao()));

        } catch (Exception e) {

            registarEvento("ERRO", "MANIFESTO " + e.getClass().getSimpleName());
        }
    }

    /** MANIFESTO? → responde com o manifesto guardado, se existir. */
    private void tratarPedidoManifesto(WebSocket destino) {

        try {

            String guardado;

            synchronized (lockDados) {

                if (!Files.isRegularFile(ficheiroManifesto)) {
                    return;
                }

                guardado = Files.readString(ficheiroManifesto, StandardCharsets.UTF_8);
            }

            publicar(destino, guardado)
                    .exceptionally(erro -> {
                        destino.abort();
                        return null;
                    });

        } catch (Exception e) {

            registarEvento("ERRO", "MANIFESTO? " + e.getClass().getSimpleName());
        }
    }

    /** INVENTARIO? → INVENTARIO com os chunkId presentes. */
    private void tratarPedidoInventario(WebSocket destino, String mensagem) {

        try {

            String pedido = Wire.PedidoInventario.decode(mensagem).pedido();

            enviarInventario(destino, pedido)
                    .exceptionally(erro -> {
                        destino.abort();
                        return null;
                    });

        } catch (Exception e) {

            registarEvento("ERRO", "INVENTARIO? " + e.getClass().getSimpleName());
        }
    }

    /**
     * POSSE? → POSSE com SHA-256(nonce || bytes[inicio, inicio+comprimento[).
     * Se o chunk não existir ou o intervalo sair do ficheiro, não responde
     * (o líder trata a falta de resposta como POSSE_FALHOU).
     */
    private void tratarPosse(WebSocket destino, String mensagem) {

        try {

            Wire.PedidoPosse p = Wire.PedidoPosse.decode(mensagem);

            if (!chunkIdValido(p.chunkId())) {
                registarEvento("ERRO", "POSSE? com chunkId invalido");
                return;
            }

            byte[] bin;

            synchronized (lockDados) {

                Path ficheiroBin = diretorio.resolve(p.chunkId() + ".bin");

                if (!Files.isRegularFile(ficheiroBin)) {
                    return;
                }

                bin = Files.readAllBytes(ficheiroBin);
            }

            if (p.inicio() < 0
                    || p.comprimento() < 0
                    || p.inicio() + p.comprimento() > bin.length) {

                registarEvento("ERRO", "POSSE? intervalo fora do ficheiro " + p.chunkId());
                return;
            }

            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            digest.update(p.nonce());
            digest.update(bin, (int) p.inicio(), p.comprimento());

            String resposta = HexFormat.of().formatHex(digest.digest());

            publicar(destino, new Wire.Posse(id, p.pedido(), resposta).encode())
                    .exceptionally(erro -> {
                        destino.abort();
                        return null;
                    });

        } catch (Exception e) {

            registarEvento("ERRO", "POSSE? " + e.getClass().getSimpleName());
        }
    }

    private final class ReplicaListener
            implements WebSocket.Listener {

        private final StringBuilder buffer =
                new StringBuilder();

        private final CompletableFuture<Void> desligada =
                new CompletableFuture<>();

        private volatile boolean sessaoAutenticada;

        private boolean desafioRecebido;

        @Override
        public void onOpen(WebSocket webSocket) {

            socket = webSocket;

            String ola;

            if (token != null && !token.isBlank()) {

                ola = "OLA;" + id
                        + ";" + identidade.getChavePublicaBase64()
                        + ";" + token;

            } else {

                ola = "OLA;" + id;
            }

            enviar(webSocket, ola)
                    .exceptionally(erro -> {

                        webSocket.abort();

                        desligada.completeExceptionally(erro);

                        return null;
                    });

            webSocket.request(1);
        }

        @Override
        public CompletionStage<?> onText(
                WebSocket webSocket,
                CharSequence data,
                boolean last) {

            buffer.append(data);

            if (!last) {

                webSocket.request(1);

                return CompletableFuture.completedFuture(null);
            }

            String mensagem = buffer.toString();

            buffer.setLength(0);

            try {

                tratarMensagem(webSocket, mensagem);

                webSocket.request(1);

            } catch (Exception e) {

                registarEvento(
                        "ERRO",
                        e.getClass().getSimpleName());

                webSocket.abort();

                desligada.completeExceptionally(e);
            }

            return CompletableFuture.completedFuture(null);
        }

        private void tratarMensagem(
                WebSocket webSocket,
                String mensagem) throws Exception {

            if (mensagem.startsWith("DESAFIO;")) {

                if (sessaoAutenticada || desafioRecebido) {

                    throw new IllegalStateException(
                            "Desafio fora de ordem.");
                }

                String[] partes =
                        mensagem.split(";", -1);

                if (partes.length != 2
                        || Base64.getDecoder()
                                .decode(partes[1]).length != 32) {

                    throw new IllegalArgumentException(
                            "Desafio invalido.");
                }

                desafioRecebido = true;

                String assinatura =
                        identidade.assinarDesafio(partes[1]);

                enviar(
                        webSocket,
                        "PROVA;" + id
                                + ";" + assinatura);

                return;
            }

            if ("OK".equals(mensagem)) {

                if (!desafioRecebido
                        || sessaoAutenticada) {

                    throw new IllegalStateException(
                            "Confirmacao fora de ordem.");
                }

                sessaoAutenticada = true;

                token = null;

                enviar(
                        webSocket,
                        "SUB;" + Wire.topicoReplica(id));

                enviar(
                        webSocket,
                        "SUB;" + Wire.TOPICO_CTL);

                enviarInventario(
                        webSocket, Wire.PEDIDO_ESPONTANEO);

                autenticada = true;

                registarEvento("LIGADO", id);

                enviarHeartbeat(webSocket);

                return;
            }

            if (!sessaoAutenticada) {

                throw new IllegalStateException(
                        "Mensagem antes da autenticacao.");
            }

            String[] partes = mensagem.split(";", 3);

            if (partes.length != 3
                    || !"PUB".equals(partes[0])) {

                throw new IllegalArgumentException(
                        "Mensagem PUB invalida.");
            }

            String topico = partes[1];
            String conteudo = partes[2];

            if (Wire.topicoReplica(id).equals(topico)) {

                switch (Wire.tipo(conteudo)) {
                    case "STORE" -> tratarStore(webSocket, conteudo);
                    case "FETCH" -> tratarFetch(webSocket, conteudo);
                    case "DELETE" -> tratarDelete(conteudo);
                    case "MANIFESTO" -> tratarManifesto(conteudo);
                    case "MANIFESTO?" -> tratarPedidoManifesto(webSocket);
                    case "INVENTARIO?" -> tratarPedidoInventario(webSocket, conteudo);
                    case "POSSE?" -> tratarPosse(webSocket, conteudo);
                    default -> registarEvento(
                            "ERRO",
                            "Mensagem de replica desconhecida");
                }

            } else if (Wire.TOPICO_CTL.equals(topico)) {

                // Difusões do líder (recuperação total).
                switch (Wire.tipo(conteudo)) {
                    case "MANIFESTO?" -> tratarPedidoManifesto(webSocket);
                    case "INVENTARIO?" -> tratarPedidoInventario(webSocket, conteudo);
                    default -> registarEvento(
                            "ERRO",
                            "Mensagem de controlo desconhecida");
                }

            } else {

                throw new IllegalArgumentException(
                        "Topico nao autorizado.");
            }
        }

        @Override
        public CompletionStage<?> onBinary(
                WebSocket webSocket,
                ByteBuffer data,
                boolean last) {

            registarEvento(
                    "ERRO", "Mensagem binaria inesperada");

            webSocket.abort();

            desligada.completeExceptionally(
                    new IllegalArgumentException(
                            "Mensagem binaria inesperada."));

            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<?> onClose(
                WebSocket webSocket,
                int statusCode,
                String reason) {

            desligada.complete(null);

            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void onError(
                WebSocket webSocket,
                Throwable error) {

            desligada.completeExceptionally(error);
        }
    }

    public void executar() throws InterruptedException {

        // E2-04: a quota só existe como argumento de arranque; fica registada para o
        // ArquivoCheck (secção Ocupação) a poder ler a partir dos ficheiros.
        registarEvento("ARRANQUE", id + " quota=" + quotaBytes);

        while (emExecucao) {

            ReplicaListener listener =
                    new ReplicaListener();

            ScheduledFuture<?> tarefaHeartbeat = null;

            WebSocket ligacao = null;

            autenticada = false;

            synchronized (lockEnvio) {

                ultimoEnvio =
                        CompletableFuture.completedFuture(null);
            }

            try {

                ligacao = cliente.newWebSocketBuilder()
                        .connectTimeout(Duration.ofSeconds(10))
                        .buildAsync(url, listener)
                        .get(15, TimeUnit.SECONDS);

                WebSocket destino = ligacao;

                tarefaHeartbeat =
                        scheduler.scheduleAtFixedRate(
                                () -> enviarHeartbeat(destino),
                                Wire.PERIODO_HB_MS,
                                Wire.PERIODO_HB_MS,
                                TimeUnit.MILLISECONDS);

                long limiteAutenticacao =
                        System.nanoTime()
                                + TimeUnit.SECONDS.toNanos(15);

                while (emExecucao
                        && !autenticada
                        && !listener.desligada.isDone()
                        && System.nanoTime()
                                < limiteAutenticacao) {

                    Thread.sleep(100);
                }

                if (autenticada
                        || listener.sessaoAutenticada) {

                    backoffMs = Wire.BACKOFF_MIN_MS;

                    listener.desligada.get();

                } else if (emExecucao
                        && !listener.desligada.isDone()) {

                    registarEvento(
                            "ERRO",
                            "Timeout de autenticacao");
                }

            } catch (InterruptedException e) {

                Thread.currentThread().interrupt();

                return;

            } catch (Exception e) {

                if (emExecucao) {

                    registarEvento(
                            "ERRO",
                            "Ligacao "
                                    + e.getClass().getSimpleName());
                }

            } finally {

                autenticada = false;

                if (tarefaHeartbeat != null) {

                    tarefaHeartbeat.cancel(false);
                }

                if (ligacao != null) {

                    ligacao.abort();
                }

                if (socket != null) {

                    socket.abort();

                    socket = null;
                }

                registarEvento("DESLIGADO", id);
            }

            if (!emExecucao) {
                break;
            }

            registarEvento(
                    "RELIGAR",
                    Long.toString(backoffMs));

            Thread.sleep(backoffMs);

            backoffMs = backoffMs
                    >= Wire.BACKOFF_MAX_MS / 2
                    ? Wire.BACKOFF_MAX_MS
                    : backoffMs * 2;
        }
    }

    @Override
    public void close() {

        emExecucao = false;
        autenticada = false;

        WebSocket atual = socket;

        if (atual != null) {

            atual.abort();
        }

        scheduler.shutdownNow();
    }

    public static void main(String[] args) {

        if (args.length != 3 && args.length != 4) {

            System.err.println(
                    "Utilizacao: ReplicaService "
                            + "<id> <url> <quotaBytes> [token]");

            return;
        }

        try {

            String id = args[0];

            URI url = URI.create(args[1]);

            long quotaBytes = Long.parseLong(args[2]);

            String token = args.length == 4
                    ? args[3]
                    : null;

            try (ReplicaService replica =
                         new ReplicaService(
                                 id, url, quotaBytes, token)) {

                Runtime.getRuntime().addShutdownHook(
                        new Thread(replica::close));

                replica.executar();
            }

        } catch (Exception e) {

            System.err.println(
                    "ERRO ReplicaService: "
                            + e.getClass().getSimpleName()
                            + " - " + e.getMessage());
        }
    }
}