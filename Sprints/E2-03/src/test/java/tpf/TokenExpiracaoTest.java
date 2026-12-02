
package tpf;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.WebSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.time.Duration;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class TokenExpiracaoTest {

    @TempDir
    Path diretorio;

    @Test
    void rejeitarTokenExpirado() throws Exception {

        // Confirmar que o teste utiliza uma validade reduzida
        assertTrue(
                Wire.TOKEN_VALIDADE_MS <= 2000,
                "Executar com -Dtpf.TOKEN_VALIDADE_MS=1000");

        Path ficheiroReplicas =
                diretorio.resolve("replicas.txt");

        CountDownLatch iniciado = new CountDownLatch(1);
        CountDownLatch fechado = new CountDownLatch(1);

        // Guardar o código de encerramento da ligação
        int[] codigoFecho = new int[1];

        PubSubHub hub = new PubSubHub(
                0,
                ficheiroReplicas,
                (id, mensagem) -> {
                }) {

            @Override
            public void onStart() {

                super.onStart();

                iniciado.countDown();
            }
        };

        WebSocket cliente = null;

        try {

            // Iniciar o servidor WebSocket
            hub.start();

            assertTrue(
                    iniciado.await(5, TimeUnit.SECONDS),
                    "O PubSubHub nao iniciou");

            // Gerar um token válido
            String token = hub.gerarToken();

            // Aguardar até o token expirar
            Thread.sleep(Wire.TOKEN_VALIDADE_MS + 200);

            // Gerar as chaves Ed25519 da réplica
            KeyPair chaves = ReplicaCrypto.gerarParChaves();

            String chavePublica =
                    ReplicaCrypto.chavePublicaParaBase64(
                            chaves.getPublic());

            // Estabelecer ligação ao servidor
            cliente = HttpClient.newHttpClient()
                    .newWebSocketBuilder()
                    .connectTimeout(Duration.ofSeconds(5))
                    .buildAsync(
                            URI.create(
                                    "ws://127.0.0.1:"
                                            + hub.getPort()),
                            new WebSocket.Listener() {

                                @Override
                                public void onOpen(
                                        WebSocket webSocket) {

                                    webSocket.request(1);
                                }

                                @Override
                                public CompletionStage<?> onClose(
                                        WebSocket webSocket,
                                        int statusCode,
                                        String reason) {

                                    codigoFecho[0] = statusCode;

                                    fechado.countDown();

                                    return null;
                                }
                            })
                    .get(5, TimeUnit.SECONDS);

            // Tentar registar uma réplica com o token expirado
            cliente.sendText(
                    "OLA;r1;" + chavePublica + ";" + token,
                    true)
                    .get(5, TimeUnit.SECONDS);

            // Confirmar que o servidor encerrou a ligação
            assertTrue(
                    fechado.await(5, TimeUnit.SECONDS),
                    "O token expirado deveria ser rejeitado");

            // Confirmar a violação das regras do protocolo
            assertEquals(1008, codigoFecho[0]);

            // Confirmar que a identidade não foi persistida
            assertFalse(Files.exists(ficheiroReplicas));

        } finally {

            // Libertar os recursos utilizados pelo teste
            if (cliente != null) {
                cliente.abort();
            }

            hub.stop(1000);
        }
    }
}
