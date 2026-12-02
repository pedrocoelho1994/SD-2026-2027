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
    }

    private long calcularEspacoUsado() throws IOException {

        long total = 0;

        try (Stream<Path> ficheiros = Files.list(diretorio)) {

            for (Path ficheiro : ficheiros.toList()) {

                if (Files.isRegularFile(ficheiro)
                        && ficheiro.getFileName()
                                .toString().endsWith(".bin")) {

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

        synchronized (lockDados) {
            espacoUsado = usados;
        }

        publicar(
                destino,
                "HB;" + id
                        + ";" + espacoUsado
                        + ";" + quotaBytes)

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

    private CompletableFuture<WebSocket> enviarInventario(
            WebSocket destino) throws IOException {

        String inventario = String.join(
                ",", obterInventario());

        return publicar(
                destino,
                "INVENTARIO;" + id
                        + ";" + inventario);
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

                enviarInventario(webSocket);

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

                if (conteudo.startsWith("STORE;")) {

                    tratarStore(webSocket, conteudo);

                } else {

                    registarEvento(
                            "ERRO",
                            "Mensagem de replica desconhecida");
                }

            } else if (Wire.TOPICO_CTL.equals(topico)) {

                // Reservado para os proximos sprints.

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