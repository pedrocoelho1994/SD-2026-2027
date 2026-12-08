
package tpf;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class PubSubHubTest {

    @TempDir
    Path diretorio;

    private Path ficheiroReplicas;

    private PubSubHub hub;

    private final List<ClienteTeste> clientes =
            new ArrayList<>();

    private final BlockingQueue<String> mensagensLider =
            new LinkedBlockingQueue<>();

    // =========================================================
    // PREPARAÇÃO E ENCERRAMENTO DOS TESTES
    // =========================================================

    @BeforeEach
    void preparar() throws Exception {

        ficheiroReplicas =
                diretorio.resolve("replicas.txt");

        iniciarHub();
    }

    private void iniciarHub() throws Exception {

        CountDownLatch iniciado = new CountDownLatch(1);

        // Porto 0: o sistema operativo escolhe um porto livre
        hub = new PubSubHub(
                0,
                ficheiroReplicas,
                (id, mensagem) ->
                        mensagensLider.add(id + "|" + mensagem)) {

            @Override
            public void onStart() {

                super.onStart();

                iniciado.countDown();
            }
        };

        hub.start();

        assertTrue(
                iniciado.await(5, TimeUnit.SECONDS),
                "O PubSubHub nao iniciou");
    }

    @AfterEach
    void terminar() throws Exception {

        for (ClienteTeste cliente : clientes) {

            if (cliente.socket != null) {
                cliente.socket.abort();
            }
        }

        clientes.clear();

        if (hub != null) {
            hub.stop(1000);
        }
    }


    // =========================================================
    // CLIENTE WEBSOCKET AUXILIAR
    // =========================================================

    private static class ClienteTeste
            implements WebSocket.Listener {

        private WebSocket socket;

        private final BlockingQueue<String> mensagens =
                new LinkedBlockingQueue<>();

        private final StringBuilder buffer =
                new StringBuilder();

        private final CountDownLatch fechado =
                new CountDownLatch(1);

        private volatile int codigoFecho;

        @Override
        public void onOpen(WebSocket webSocket) {

            webSocket.request(1);
        }

        @Override
        public CompletionStage<?> onText(
                WebSocket webSocket,
                CharSequence data,
                boolean last) {

            buffer.append(data);

            if (last) {

                mensagens.add(buffer.toString());

                buffer.setLength(0);
            }

            webSocket.request(1);

            return null;
        }

        @Override
        public CompletionStage<?> onClose(
                WebSocket webSocket,
                int statusCode,
                String reason) {

            codigoFecho = statusCode;

            fechado.countDown();

            return null;
        }

        void enviar(String mensagem) throws Exception {

            socket.sendText(mensagem, true)
                    .get(5, TimeUnit.SECONDS);
        }

        String receber() throws Exception {

            String mensagem =
                    mensagens.poll(5, TimeUnit.SECONDS);

            assertNotNull(
                    mensagem,
                    "Nao foi recebida nenhuma mensagem");

            return mensagem;
        }

        void confirmarFecho(int codigo) throws Exception {

            assertTrue(
                    fechado.await(5, TimeUnit.SECONDS),
                    "A ligacao deveria ter sido encerrada");

            assertEquals(codigo, codigoFecho);
        }
    }

    private ClienteTeste ligar() throws Exception {

        ClienteTeste cliente = new ClienteTeste();

        URI uri = URI.create(
                "ws://127.0.0.1:" + hub.getPort());

        cliente.socket = HttpClient.newHttpClient()
                .newWebSocketBuilder()
                .connectTimeout(Duration.ofSeconds(5))
                .buildAsync(uri, cliente)
                .get(5, TimeUnit.SECONDS);

        clientes.add(cliente);

        return cliente;
    }


    // =========================================================
    // MÉTODOS AUXILIARES DE AUTENTICAÇÃO
    // =========================================================

    private String obterNonce(ClienteTeste cliente)
            throws Exception {

        String desafio = cliente.receber();

        assertTrue(desafio.startsWith("DESAFIO;"));

        return desafio.substring("DESAFIO;".length());
    }

    private void enviarProva(
            ClienteTeste cliente,
            String id,
            KeyPair chaves,
            String nonce)
            throws Exception {

        String assinatura = ReplicaCrypto.assinar(
                chaves.getPrivate(),
                id,
                nonce);

        cliente.enviar(
                "PROVA;" + id + ";" + assinatura);
    }

    private ClienteTeste registar(
            String id,
            KeyPair chaves,
            String token)
            throws Exception {

        ClienteTeste cliente = ligar();

        String chavePublica =
                ReplicaCrypto.chavePublicaParaBase64(
                        chaves.getPublic());

        cliente.enviar(
                "OLA;" + id + ";"
                        + chavePublica + ";" + token);

        String nonce = obterNonce(cliente);

        enviarProva(cliente, id, chaves, nonce);

        assertEquals("OK", cliente.receber());

        return cliente;
    }

    private ClienteTeste autenticar(
            String id,
            KeyPair chaves)
            throws Exception {

        ClienteTeste cliente = ligar();

        cliente.enviar("OLA;" + id);

        String nonce = obterNonce(cliente);

        enviarProva(cliente, id, chaves, nonce);

        assertEquals("OK", cliente.receber());

        return cliente;
    }


    // =========================================================
    // TESTES DE REGISTO E AUTENTICAÇÃO
    // =========================================================

    @Test
    void registoComTokenValido() throws Exception {

        KeyPair chaves = ReplicaCrypto.gerarParChaves();

        String token = hub.gerarToken();

        registar("r1", chaves, token);

        assertTrue(Files.exists(ficheiroReplicas));

        String esperado =
                "r1;" + ReplicaCrypto.chavePublicaParaBase64(
                        chaves.getPublic());

        assertEquals(
                List.of(esperado),
                Files.readAllLines(ficheiroReplicas));
    }

    @Test
    void rejeitarTokenInvalido() throws Exception {

        KeyPair chaves = ReplicaCrypto.gerarParChaves();

        ClienteTeste cliente = ligar();

        cliente.enviar(
                "OLA;r1;"
                        + ReplicaCrypto.chavePublicaParaBase64(
                                chaves.getPublic())
                        + ";token-invalido");

        cliente.confirmarFecho(1008);

        assertFalse(Files.exists(ficheiroReplicas));
    }

    @Test
    void rejeitarTokenReutilizado() throws Exception {

        String token = hub.gerarToken();

        registar(
                "r1",
                ReplicaCrypto.gerarParChaves(),
                token);

        KeyPair outrasChaves =
                ReplicaCrypto.gerarParChaves();

        ClienteTeste cliente = ligar();

        cliente.enviar(
                "OLA;r2;"
                        + ReplicaCrypto.chavePublicaParaBase64(
                                outrasChaves.getPublic())
                        + ";" + token);

        cliente.confirmarFecho(1008);

        assertEquals(
                1,
                Files.readAllLines(ficheiroReplicas).size());
    }

    @Test
    void rejeitarAssinaturaInvalida() throws Exception {

        KeyPair chaves = ReplicaCrypto.gerarParChaves();

        KeyPair outrasChaves =
                ReplicaCrypto.gerarParChaves();

        String token = hub.gerarToken();

        ClienteTeste cliente = ligar();

        cliente.enviar(
                "OLA;r1;"
                        + ReplicaCrypto.chavePublicaParaBase64(
                                chaves.getPublic())
                        + ";" + token);

        String nonce = obterNonce(cliente);

        // Assinar com uma chave privada diferente
        enviarProva(
                cliente,
                "r1",
                outrasChaves,
                nonce);

        cliente.confirmarFecho(1008);

        assertFalse(Files.exists(ficheiroReplicas));

        // O token não deve ser consumido por uma prova inválida
        registar("r1", chaves, token);
    }

    @Test
    void reconexaoSemToken() throws Exception {

        KeyPair chaves = ReplicaCrypto.gerarParChaves();

        ClienteTeste primeiraLigacao =
                registar("r1", chaves, hub.gerarToken());

        primeiraLigacao.socket.sendClose(
                1000, "Teste")
                .get(5, TimeUnit.SECONDS);

        primeiraLigacao.confirmarFecho(1000);

        autenticar("r1", chaves);

        assertEquals(
                1,
                Files.readAllLines(ficheiroReplicas).size());
    }

    @Test
    void rejeitarReplay() throws Exception {

        KeyPair chaves = ReplicaCrypto.gerarParChaves();

        ClienteTeste primeiro = ligar();

        primeiro.enviar(
                "OLA;r1;"
                        + ReplicaCrypto.chavePublicaParaBase64(
                                chaves.getPublic())
                        + ";" + hub.gerarToken());

        String nonceAntigo = obterNonce(primeiro);

        String assinaturaAntiga = ReplicaCrypto.assinar(
                chaves.getPrivate(),
                "r1",
                nonceAntigo);

        primeiro.enviar(
                "PROVA;r1;" + assinaturaAntiga);

        assertEquals("OK", primeiro.receber());

        ClienteTeste segundo = ligar();

        segundo.enviar("OLA;r1");

        String nonceNovo = obterNonce(segundo);

        assertNotEquals(nonceAntigo, nonceNovo);

        // Reutilizar a assinatura do desafio anterior
        segundo.enviar(
                "PROVA;r1;" + assinaturaAntiga);

        segundo.confirmarFecho(1008);
    }

    @Test
    void rejeitarIdentificadorComOutraChave()
            throws Exception {

        registar(
                "r1",
                ReplicaCrypto.gerarParChaves(),
                hub.gerarToken());

        ClienteTeste cliente = ligar();

        cliente.enviar("OLA;r1");

        String nonce = obterNonce(cliente);

        enviarProva(
                cliente,
                "r1",
                ReplicaCrypto.gerarParChaves(),
                nonce);

        cliente.confirmarFecho(1008);
    }


    // =========================================================
    // TESTES DE PERMISSÕES
    // =========================================================

    @Test
    void rejeitarSubAntesDaAutenticacao()
            throws Exception {

        ClienteTeste cliente = ligar();

        cliente.enviar("SUB;tpf-r-r1");

        cliente.confirmarFecho(1008);
    }

    @Test
    void rejeitarPubAntesDaAutenticacao()
            throws Exception {

        ClienteTeste cliente = ligar();

        cliente.enviar(
                "PUB;tpf-lider;HB;r1;0;1000000");

        cliente.confirmarFecho(1008);

        assertTrue(mensagensLider.isEmpty());
    }

    @Test
    void rejeitarSubscricaoDeOutraReplica()
            throws Exception {

        ClienteTeste cliente = registar(
                "r1",
                ReplicaCrypto.gerarParChaves(),
                hub.gerarToken());

        cliente.enviar("SUB;tpf-r-r2");

        cliente.confirmarFecho(1008);
    }

    @Test
    void rejeitarSubscricaoDoTopicoLider()
            throws Exception {

        ClienteTeste cliente = registar(
                "r1",
                ReplicaCrypto.gerarParChaves(),
                hub.gerarToken());

        cliente.enviar("SUB;tpf-lider");

        cliente.confirmarFecho(1008);
    }

    @Test
    void rejeitarPublicacaoNaoAutorizada()
            throws Exception {

        ClienteTeste cliente = registar(
                "r1",
                ReplicaCrypto.gerarParChaves(),
                hub.gerarToken());

        cliente.enviar(
                "PUB;tpf-ctl;MENSAGEM");

        cliente.confirmarFecho(1008);

        assertTrue(mensagensLider.isEmpty());
    }

    @Test
    void rejeitarMensagensBinarias()
            throws Exception {

        ClienteTeste cliente = ligar();

        cliente.socket.sendBinary(
                ByteBuffer.wrap(new byte[]{1, 2, 3}),
                true)
                .get(5, TimeUnit.SECONDS);

        cliente.confirmarFecho(1003);
    }

    @Test
    void rejeitarProvaSemDesafio()
            throws Exception {

        ClienteTeste cliente = ligar();

        cliente.enviar("PROVA;r1;assinatura");

        cliente.confirmarFecho(1008);
    }


    // =========================================================
    // TESTES DE COMUNICAÇÃO PUB/SUB
    // =========================================================

    @Test
    void encaminharMensagemParaLider()
            throws Exception {

        ClienteTeste cliente = registar(
                "r1",
                ReplicaCrypto.gerarParChaves(),
                hub.gerarToken());

        cliente.enviar(
                "PUB;tpf-lider;HB;r1;0;1000000");

        assertEquals(
                "r1|HB;r1;0;1000000",
                mensagensLider.poll(5, TimeUnit.SECONDS));
    }

    @Test
    void encaminharMensagemParaReplicaCorreta()
            throws Exception {

        ClienteTeste r1 = registar(
                "r1",
                ReplicaCrypto.gerarParChaves(),
                hub.gerarToken());

        ClienteTeste r2 = registar(
                "r2",
                ReplicaCrypto.gerarParChaves(),
                hub.gerarToken());

        r1.enviar("SUB;tpf-r-r1");
        r2.enviar("SUB;tpf-r-r2");

        // Confirmar que as subscrições anteriores
        // já foram processadas pelo servidor
        r1.enviar("PUB;tpf-lider;HB;r1;0;1000000");
        r2.enviar("PUB;tpf-lider;HB;r2;0;1000000");

        assertNotNull(
                mensagensLider.poll(5, TimeUnit.SECONDS));

        assertNotNull(
                mensagensLider.poll(5, TimeUnit.SECONDS));

        hub.publish(
                "tpf-r-r1",
                "STORE;chunk-teste;header;binario");

        assertEquals(
                "PUB;tpf-r-r1;STORE;chunk-teste;header;binario",
                r1.receber());

        // A réplica r2 não deve receber esta mensagem
        assertNull(
                r2.mensagens.poll(
                        500, TimeUnit.MILLISECONDS));
    }

    @Test
    void publicarNoTopicoDeControlo()
            throws Exception {

        ClienteTeste r1 = registar(
                "r1",
                ReplicaCrypto.gerarParChaves(),
                hub.gerarToken());

        ClienteTeste r2 = registar(
                "r2",
                ReplicaCrypto.gerarParChaves(),
                hub.gerarToken());

        r1.enviar("SUB;tpf-ctl");
        r2.enviar("SUB;tpf-ctl");

        r1.enviar("PUB;tpf-lider;HB;r1;0;1000000");
        r2.enviar("PUB;tpf-lider;HB;r2;0;1000000");

        assertNotNull(
                mensagensLider.poll(5, TimeUnit.SECONDS));

        assertNotNull(
                mensagensLider.poll(5, TimeUnit.SECONDS));

        hub.publish("tpf-ctl", "CONTROLO-TESTE");

        assertEquals(
                "PUB;tpf-ctl;CONTROLO-TESTE",
                r1.receber());

        assertEquals(
                "PUB;tpf-ctl;CONTROLO-TESTE",
                r2.receber());
    }


    // =========================================================
    // TESTES DE PERSISTÊNCIA E REVOGAÇÃO
    // =========================================================

    @Test
    void recuperarIdentidadeAposReinicio()
            throws Exception {

        KeyPair chaves = ReplicaCrypto.gerarParChaves();

        ClienteTeste cliente =
                registar("r1", chaves, hub.gerarToken());

        cliente.socket.sendClose(
                1000, "Reinicio")
                .get(5, TimeUnit.SECONDS);

        cliente.confirmarFecho(1000);

        hub.stop(1000);

        hub = null;

        // Criar um novo servidor com o mesmo replicas.txt
        iniciarHub();

        // A identidade deve continuar registada
        autenticar("r1", chaves);
    }

    @Test
    void revogarIdentidade() throws Exception {

        KeyPair chaves = ReplicaCrypto.gerarParChaves();

        ClienteTeste cliente =
                registar("r1", chaves, hub.gerarToken());

        assertTrue(hub.removerReplica("r1"));

        cliente.confirmarFecho(1008);

        assertTrue(
                Files.readAllLines(ficheiroReplicas).isEmpty());

        ClienteTeste reconexao = ligar();

        reconexao.enviar("OLA;r1");

        reconexao.confirmarFecho(1008);
    }

    @Test
    void removerReplicaInexistente()
            throws Exception {

        assertFalse(
                hub.removerReplica("inexistente"));
    }
}
