package tpf;

import org.java_websocket.WebSocket;
import org.java_websocket.handshake.ClientHandshake;
import org.java_websocket.server.WebSocketServer;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.PublicKey;
import java.util.Base64;
import java.util.HexFormat;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(40)
class ReplicaServiceTest {

    private static final String ID = "r1";
    private static final String TOKEN = "token-teste";
    private static final long QUOTA = 1024L;

    @TempDir
    Path diretorioTemporario;

    private ServidorTeste servidor;
    private Process processoReplica;

    private static final class ServidorTeste
            extends WebSocketServer {

        private final CountDownLatch iniciado =
                new CountDownLatch(1);

        private final BlockingQueue<String> mensagens =
                new LinkedBlockingQueue<>();

        private final Map<WebSocket, String> desafios =
                new ConcurrentHashMap<>();

        private volatile PublicKey chavePublica;
        private volatile WebSocket ligacao;

        ServidorTeste() {

            super(new InetSocketAddress(
                    "127.0.0.1", 0));
        }

        @Override
        public void onStart() {

            iniciado.countDown();
        }

        @Override
        public void onOpen(
                WebSocket conn,
                ClientHandshake handshake) {

            ligacao = conn;
        }

        @Override
        public void onClose(
                WebSocket conn,
                int code,
                String reason,
                boolean remote) {

            desafios.remove(conn);
        }

        @Override
        public void onError(
                WebSocket conn,
                Exception ex) {

            mensagens.offer(
                    "ERRO;" + ex.getClass().getSimpleName());
        }

        @Override
        public void onMessage(
                WebSocket conn,
                String mensagem) {

            mensagens.offer(mensagem);

            try {

                String[] partes =
                        mensagem.split(";", -1);

                if ("OLA".equals(partes[0])) {

                    if (partes.length == 4) {

                        if (!ID.equals(partes[1])
                                || !TOKEN.equals(partes[3])
                                || chavePublica != null) {

                            conn.close(1008);
                            return;
                        }

                        chavePublica =
                                ReplicaCrypto
                                        .chavePublicaDeBase64(
                                                partes[2]);

                    } else if (partes.length != 2
                            || !ID.equals(partes[1])
                            || chavePublica == null) {

                        conn.close(1008);
                        return;
                    }

                    String nonce =
                            ReplicaCrypto.gerarNonce();

                    desafios.put(conn, nonce);

                    conn.send("DESAFIO;" + nonce);

                } else if ("PROVA".equals(partes[0])) {

                    String nonce = desafios.remove(conn);

                    boolean valida =
                            partes.length == 3
                                    && ID.equals(partes[1])
                                    && nonce != null
                                    && ReplicaCrypto.verificar(
                                            chavePublica,
                                            partes[1],
                                            nonce,
                                            partes[2]);

                    if (valida) {

                        conn.send("OK");

                    } else {

                        conn.close(1008);
                    }
                }

            } catch (Exception e) {

                mensagens.offer(
                        "ERRO;"
                                + e.getClass().getSimpleName());

                conn.close(1011);
            }
        }

        void enviarStore(
                String chunkId,
                byte[] hdr,
                byte[] bin) {

            String hdrB64 =
                    Base64.getEncoder()
                            .encodeToString(hdr);

            String binB64 =
                    Base64.getEncoder()
                            .encodeToString(bin);

            ligacao.send(
                    "PUB;" + Wire.topicoReplica(ID)
                            + ";STORE;" + chunkId
                            + ";" + hdrB64
                            + ";" + binB64);
        }

        void desligarReplica() {

            ligacao.close(
                    1000, "Teste de reconexao");
        }
    }

    @BeforeEach
    void preparar() throws Exception {

        servidor = new ServidorTeste();

        servidor.start();

        assertTrue(
                servidor.iniciado.await(
                        5, TimeUnit.SECONDS),
                "O servidor WebSocket nao iniciou.");
    }

    @AfterEach
    void terminar() throws Exception {

        try {

            if (processoReplica != null
                    && processoReplica.isAlive()) {

                processoReplica.destroy();

                if (!processoReplica.waitFor(
                        5, TimeUnit.SECONDS)) {

                    processoReplica.destroyForcibly();

                    processoReplica.waitFor(
                            5, TimeUnit.SECONDS);
                }
            }

        } finally {

            if (servidor != null) {

                servidor.stop(1000);
            }
        }
    }

    private void iniciarReplica() throws Exception {

        Path java = Path.of(
                System.getProperty("java.home"),
                "bin",
                "java");

        Path classes = Path.of(
                ReplicaService.class
                        .getProtectionDomain()
                        .getCodeSource()
                        .getLocation()
                        .toURI());

        String url = "ws://127.0.0.1:"
                + servidor.getPort();

        ProcessBuilder builder = new ProcessBuilder(
                java.toString(),
                "-Dtpf.PERIODO_HB_MS=200",
                "-Dtpf.BACKOFF_MIN_MS=200",
                "-Dtpf.BACKOFF_MAX_MS=1000",
                "-cp",
                classes.toString(),
                "tpf.ReplicaService",
                ID,
                url,
                Long.toString(QUOTA),
                TOKEN);

        builder.directory(
                diretorioTemporario.toFile());

        builder.redirectErrorStream(true);

        builder.redirectOutput(
                diretorioTemporario
                        .resolve("replica.log")
                        .toFile());

        processoReplica = builder.start();
    }

    private String aguardarMensagem(
            String prefixo,
            long timeoutMs)
            throws InterruptedException {

        long limite = System.nanoTime()
                + TimeUnit.MILLISECONDS
                        .toNanos(timeoutMs);

        while (System.nanoTime() < limite) {

            long restante = limite - System.nanoTime();

            if (restante <= 0) {

                break;
            }

            String mensagem =
                    servidor.mensagens.poll(
                            restante,
                            TimeUnit.NANOSECONDS);

            if (mensagem == null) {

                break;
            }

            if (mensagem.startsWith(prefixo)) {

                return mensagem;
            }
        }

        return null;
    }

    private String exigirMensagem(
            String prefixo)
            throws InterruptedException {

        String mensagem =
                aguardarMensagem(prefixo, 8000);

        assertNotNull(
                mensagem,
                "Mensagem nao recebida: " + prefixo);

        return mensagem;
    }

    private void aguardarAutenticacao()
            throws InterruptedException {

        exigirMensagem("OLA;" + ID + ";");

        exigirMensagem("PROVA;" + ID + ";");

        assertEquals(
                "SUB;" + Wire.topicoReplica(ID),
                exigirMensagem("SUB;tpf-r-"));

        assertEquals(
                "SUB;" + Wire.TOPICO_CTL,
                exigirMensagem("SUB;tpf-ctl"));

        exigirMensagem(
                "PUB;tpf-lider;INVENTARIO;" + ID + ";");

        exigirMensagem(
                "PUB;tpf-lider;HB;" + ID + ";");
    }

    private Path diretorioDados() {

        return diretorioTemporario.resolve(
                "dados-" + ID);
    }

    private static String sha256(byte[] dados)
            throws Exception {

        return HexFormat.of().formatHex(
                MessageDigest
                        .getInstance("SHA-256")
                        .digest(dados));
    }

    private byte[] criarHdr() {

        return "cabecalho-teste"
                .getBytes(StandardCharsets.UTF_8);
    }

    private String prefixoAck(String chunkId) {

        return "PUB;tpf-lider;ACK;"
                + ID + ";" + chunkId + ";";
    }

    @Test
    void autenticarESubscreverTopicos()
            throws Exception {

        iniciarReplica();

        aguardarAutenticacao();

        assertNotNull(servidor.chavePublica);

        assertTrue(
                Files.isRegularFile(
                        diretorioDados()
                                .resolve("privada.pkcs8")));

        assertTrue(
                Files.isRegularFile(
                        diretorioDados()
                                .resolve("publica.x509")));
    }

    @Test
    void enviarHeartbeatsPeriodicos()
            throws Exception {

        iniciarReplica();

        aguardarAutenticacao();

        // E2-04: o HB leva a versão do manifesto guardado (0 = nenhum).
        String esperado =
                "PUB;tpf-lider;HB;"
                        + ID + ";0;" + QUOTA + ";0";

        assertEquals(
                esperado,
                exigirMensagem(esperado));

        assertEquals(
                esperado,
                exigirMensagem(esperado));
    }

    @Test
    void enviarInventarioInicial()
            throws Exception {

        iniciarReplica();

        exigirMensagem("OLA;");

        exigirMensagem("PROVA;");

        exigirMensagem("SUB;tpf-r-");

        exigirMensagem("SUB;tpf-ctl");

        // E2-04: INVENTARIO;<replica>;<pedido>;<n>;<ids> ("-" = enviado espontaneamente)
        assertEquals(
                "PUB;tpf-lider;INVENTARIO;" + ID + ";" + Wire.PEDIDO_ESPONTANEO + ";0;",
                exigirMensagem(
                        "PUB;tpf-lider;INVENTARIO;"));
    }

    @Test
    void armazenarChunkEEnviarAck()
            throws Exception {

        iniciarReplica();

        aguardarAutenticacao();

        byte[] hdr = criarHdr();

        byte[] bin = {10, 20, 30, 40, 50};

        String chunkId = sha256(bin);

        servidor.enviarStore(
                chunkId, hdr, bin);

        assertEquals(
                prefixoAck(chunkId) + chunkId,
                exigirMensagem(prefixoAck(chunkId)));

        assertArrayEquals(
                bin,
                Files.readAllBytes(
                        diretorioDados()
                                .resolve(chunkId + ".bin")));

        assertArrayEquals(
                hdr,
                Files.readAllBytes(
                        diretorioDados()
                                .resolve(chunkId + ".hdr")));

        exigirMensagem(
                "PUB;tpf-lider;HB;"
                        + ID + ";" + bin.length
                        + ";" + QUOTA);
    }

    @Test
    void rejeitarChunkComHashInvalido()
            throws Exception {

        iniciarReplica();

        aguardarAutenticacao();

        byte[] binOriginal = {1, 2, 3};

        byte[] binAlterado = {4, 5, 6};

        String chunkId = sha256(binOriginal);

        servidor.enviarStore(
                chunkId,
                criarHdr(),
                binAlterado);

        assertNull(
                aguardarMensagem(
                        prefixoAck(chunkId), 1000));

        assertFalse(
                Files.exists(
                        diretorioDados()
                                .resolve(chunkId + ".bin")));

        assertFalse(
                Files.exists(
                        diretorioDados()
                                .resolve(chunkId + ".hdr")));
    }

    @Test
    void rejeitarChunkQueExcedeQuota()
            throws Exception {

        iniciarReplica();

        aguardarAutenticacao();

        byte[] bin = new byte[2048];

        String chunkId = sha256(bin);

        servidor.enviarStore(
                chunkId,
                criarHdr(),
                bin);

        assertNull(
                aguardarMensagem(
                        prefixoAck(chunkId), 1000));

        assertFalse(
                Files.exists(
                        diretorioDados()
                                .resolve(chunkId + ".bin")));

        assertFalse(
                Files.exists(
                        diretorioDados()
                                .resolve(chunkId + ".hdr")));
    }

    @Test
    void respeitarQuotaAcumulada()
            throws Exception {

        iniciarReplica();

        aguardarAutenticacao();

        byte[] bin1 = new byte[700];

        byte[] bin2 = new byte[500];

        String chunk1 = sha256(bin1);

        String chunk2 = sha256(bin2);

        servidor.enviarStore(
                chunk1, criarHdr(), bin1);

        exigirMensagem(prefixoAck(chunk1));

        servidor.enviarStore(
                chunk2, criarHdr(), bin2);

        assertNull(
                aguardarMensagem(
                        prefixoAck(chunk2), 1000));

        assertTrue(
                Files.exists(
                        diretorioDados()
                                .resolve(chunk1 + ".bin")));

        assertFalse(
                Files.exists(
                        diretorioDados()
                                .resolve(chunk2 + ".bin")));
    }

    @Test
    void tratarStoreDuplicado()
            throws Exception {

        iniciarReplica();

        aguardarAutenticacao();

        byte[] hdr = criarHdr();

        byte[] bin = new byte[700];

        String chunkId = sha256(bin);

        servidor.enviarStore(
                chunkId, hdr, bin);

        exigirMensagem(prefixoAck(chunkId));

        Path ficheiro = diretorioDados()
                .resolve(chunkId + ".bin");

        var ultimaAlteracao =
                Files.getLastModifiedTime(ficheiro);

        servidor.enviarStore(
                chunkId, hdr, bin);

        exigirMensagem(prefixoAck(chunkId));

        assertEquals(
                ultimaAlteracao,
                Files.getLastModifiedTime(ficheiro));

        assertArrayEquals(
                bin,
                Files.readAllBytes(ficheiro));

        exigirMensagem(
                "PUB;tpf-lider;HB;"
                        + ID + ";700;" + QUOTA);

        try (var ficheiros =
                     Files.list(diretorioDados())) {

            assertEquals(
                    1L,
                    ficheiros.filter(
                            f -> f.toString()
                                    .endsWith(".bin"))
                            .count());
        }
    }

    @Test
    void reconectarSemReutilizarToken()
            throws Exception {

        iniciarReplica();

        aguardarAutenticacao();

        servidor.desligarReplica();

        assertEquals(
                "OLA;" + ID,
                exigirMensagem("OLA;"));

        exigirMensagem("PROVA;" + ID + ";");

        exigirMensagem("SUB;tpf-r-");

        exigirMensagem("SUB;tpf-ctl");

        exigirMensagem(
                "PUB;tpf-lider;INVENTARIO;");

        exigirMensagem(
                "PUB;tpf-lider;HB;");
    }

    @Test
    void enviarInventarioAposReconexao()
            throws Exception {

        iniciarReplica();

        aguardarAutenticacao();

        byte[] bin = {10, 20, 30};

        String chunkId = sha256(bin);

        servidor.enviarStore(
                chunkId,
                criarHdr(),
                bin);

        exigirMensagem(prefixoAck(chunkId));

        servidor.desligarReplica();

        assertEquals(
                "OLA;" + ID,
                exigirMensagem("OLA;"));

        exigirMensagem("PROVA;");

        exigirMensagem("SUB;tpf-r-");

        exigirMensagem("SUB;tpf-ctl");

        assertEquals(
                "PUB;tpf-lider;INVENTARIO;"
                        + ID + ";" + Wire.PEDIDO_ESPONTANEO + ";1;" + chunkId,
                exigirMensagem(
                        "PUB;tpf-lider;INVENTARIO;"));

        exigirMensagem(
                "PUB;tpf-lider;HB;"
                        + ID + ";3;" + QUOTA);
    }
}