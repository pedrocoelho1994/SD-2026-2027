package tpf;

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class RendezvousPlacementTest {

    private static final long MB = 1024L * 1024L;
    private static final int TOTAL_CHUNKS = 10000;

    private Registry criarRegistry() {

        Registry registry = new Registry();

        registry.registar("r8", 8 * MB, 0);
        registry.registar("r2", 2 * MB, 0);
        registry.registar("r4", 4 * MB, 0);
        registry.registar("r6", 6 * MB, 0);

        return registry;
    }

    @Test
    void escolhaDeterministica() {

        Registry registry = criarRegistry();

        List<String> primeira = Placement.choose(
                "chunk-123",
                4096,
                3,
                registry.listar(),
                Set.of()
        );

        for (int i = 0; i < 100; i++) {

            assertEquals(
                    primeira,
                    Placement.choose(
                            "chunk-123",
                            4096,
                            3,
                            registry.listar(),
                            Set.of()
                    )
            );
        }
    }

    @Test
    void escolhaIndependenteDaOrdemDasReplicas() {

        Registry registry = criarRegistry();

        List<Registry.ReplicaInfo> original =
                registry.listar();

        List<Registry.ReplicaInfo> invertida =
                new java.util.ArrayList<>(original);

        java.util.Collections.reverse(invertida);

        assertEquals(
                Placement.choose(
                        "chunk-1", 4096, 3,
                        original, Set.of()
                ),
                Placement.choose(
                        "chunk-1", 4096, 3,
                        invertida, Set.of()
                )
        );
    }

    @Test
    void selecionarReplicasDistintas() {

        Registry registry = criarRegistry();

        List<String> escolhidas = Placement.choose(
                "chunk-1",
                4096,
                3,
                registry.listar(),
                Set.of()
        );

        assertEquals(3, escolhidas.size());
        assertEquals(3, new HashSet<>(escolhidas).size());
    }

    @Test
    void excluirReplicasMortas() {

        Registry registry = criarRegistry();

        registry.atualizarEstado(
                "r8",
                Registry.Estado.MORTA
        );

        List<String> escolhidas = Placement.choose(
                "chunk-1",
                4096,
                4,
                registry.listar(),
                Set.of()
        );

        assertFalse(escolhidas.contains("r8"));
        assertEquals(3, escolhidas.size());
    }

    @Test
    void permitirReplicasSuspeitas() {

        Registry registry = new Registry();

        registry.registar("r1", MB, 0);

        registry.atualizarEstado(
                "r1",
                Registry.Estado.SUSPEITA
        );

        assertEquals(
                List.of("r1"),
                registry.reserveAndChoose(
                        "chunk-1",
                        4096,
                        1,
                        Set.of()
                )
        );
    }

    @Test
    void excluirReplicasJaTentadas() {

        Registry registry = criarRegistry();

        List<String> escolhidas = Placement.choose(
                "chunk-1",
                4096,
                3,
                registry.listar(),
                Set.of("r8", "r6")
        );

        assertEquals(2, escolhidas.size());
        assertFalse(escolhidas.contains("r8"));
        assertFalse(escolhidas.contains("r6"));
    }

    @Test
    void respeitarMargemDeSeguranca() {

        Registry registry = new Registry();

        long tamanho = 4096;
        long margem = Wire.MARGEM_BYTES;

        registry.registar(
                "insuficiente",
                tamanho + margem - 1,
                0
        );

        registry.registar(
                "suficiente",
                tamanho + margem,
                0
        );

        List<String> escolhidas = Placement.choose(
                "chunk-1",
                tamanho,
                2,
                registry.listar(),
                Set.of()
        );

        assertEquals(
                List.of("suficiente"),
                escolhidas
        );
    }

    @Test
    void permitirSelecaoParcial() {

        Registry registry = new Registry();

        registry.registar("r1", MB, 0);
        registry.registar("r2", MB, 0);

        List<String> escolhidas =
                registry.reserveAndChoose(
                        "chunk-1",
                        4096,
                        3,
                        Set.of()
                );

        assertEquals(2, escolhidas.size());

        assertEquals(
                4096L,
                registry.obter("r1")
                        .orElseThrow().reservado()
        );

        assertEquals(
                4096L,
                registry.obter("r2")
                        .orElseThrow().reservado()
        );
    }

    @Test
    void considerarReservasExistentes() {

        Registry registry = new Registry();

        long tamanho = 4096;
        long margem = Wire.MARGEM_BYTES;

        registry.registar(
                "r1",
                tamanho + margem,
                0
        );

        assertTrue(registry.reservar("r1", 1));

        List<String> escolhidas =
                registry.reserveAndChoose(
                        "chunk-1",
                        tamanho,
                        1,
                        Set.of()
                );

        assertTrue(escolhidas.isEmpty());
    }

    @Test
    void confirmarReservaMantemEspacoLivre() {

        Registry registry = new Registry();

        registry.registar("r1", MB, 0);

        registry.reserveAndChoose(
                "chunk-1",
                4096,
                1,
                Set.of()
        );

        long livreAntes = registry.obter("r1")
                .orElseThrow().livre();

        assertTrue(
                registry.confirmarReserva("r1", 4096)
        );

        Registry.ReplicaInfo replica =
                registry.obter("r1").orElseThrow();

        assertEquals(4096L, replica.utilizado());
        assertEquals(0L, replica.reservado());
        assertEquals(livreAntes, replica.livre());
    }

    @Test
    void valorUEntreZeroEUm() {

        for (int i = 0; i < TOTAL_CHUNKS; i++) {

            double u = Placement.calcularU(
                    "chunk-" + i,
                    "replica-1"
            );

            assertTrue(u > 0.0);
            assertTrue(u < 1.0);
        }
    }

    @Test
    void distribuicaoAlfaZero() {

        Map<String, Double> resultado =
                medirDistribuicao(0.0);

        verificarPercentagem(resultado, "r8", 25.0);
        verificarPercentagem(resultado, "r2", 25.0);
        verificarPercentagem(resultado, "r4", 25.0);
        verificarPercentagem(resultado, "r6", 25.0);
    }

    @Test
    void distribuicaoAlfaUm() {

        Map<String, Double> resultado =
                medirDistribuicao(1.0);

        verificarPercentagem(resultado, "r8", 40.0);
        verificarPercentagem(resultado, "r2", 10.0);
        verificarPercentagem(resultado, "r4", 20.0);
        verificarPercentagem(resultado, "r6", 30.0);
    }

    @Test
    void distribuicaoAlfaDois() {

        Map<String, Double> resultado =
                medirDistribuicao(2.0);

        verificarPercentagem(
                resultado, "r8", 53.333
        );

        verificarPercentagem(
                resultado, "r2", 3.333
        );

        verificarPercentagem(
                resultado, "r4", 13.333
        );

        verificarPercentagem(
                resultado, "r6", 30.0
        );
    }

    @Test
    void reservasConcorrentesSaoAtomicas()
            throws Exception {

        Registry registry = new Registry();

        long tamanho = MB;

        registry.registar(
                "r1",
                tamanho + Wire.MARGEM_BYTES,
                0
        );

        ExecutorService executor =
                Executors.newFixedThreadPool(2);

        CountDownLatch inicio = new CountDownLatch(1);

        try {

            Future<List<String>> primeiro =
                    executor.submit(() -> {

                        inicio.await();

                        return registry.reserveAndChoose(
                                "chunk-1",
                                tamanho,
                                1,
                                Set.of()
                        );
                    });

            Future<List<String>> segundo =
                    executor.submit(() -> {

                        inicio.await();

                        return registry.reserveAndChoose(
                                "chunk-2",
                                tamanho,
                                1,
                                Set.of()
                        );
                    });

            inicio.countDown();

            List<String> resultado1 =
                    primeiro.get(5, TimeUnit.SECONDS);

            List<String> resultado2 =
                    segundo.get(5, TimeUnit.SECONDS);

            assertEquals(
                    1,
                    resultado1.size() + resultado2.size()
            );

            Registry.ReplicaInfo replica =
                    registry.obter("r1").orElseThrow();

            assertEquals(
                    tamanho,
                    replica.reservado()
            );

            assertEquals(
                    Wire.MARGEM_BYTES,
                    replica.livre()
            );

            assertTrue(
                    registry.confirmarReserva(
                            "r1",
                            tamanho
                    )
            );

            replica = registry.obter("r1")
                    .orElseThrow();

            assertEquals(0L, replica.reservado());
            assertEquals(tamanho, replica.utilizado());

            assertEquals(
                    Wire.MARGEM_BYTES,
                    replica.livre()
            );

        } finally {

            executor.shutdownNow();
        }
    }

    private Map<String, Double> medirDistribuicao(
            double alfa
    ) {

        Registry registry = criarRegistry();

        List<Registry.ReplicaInfo> replicas =
                registry.listar();

        Map<String, Integer> contagens =
                new HashMap<>();

        for (int i = 0; i < TOTAL_CHUNKS; i++) {

            List<String> escolhidas = Placement.choose(
                    "chunk-" + i,
                    4096,
                    1,
                    replicas,
                    Set.of(),
                    alfa,
                    Wire.MARGEM_BYTES
            );

            assertEquals(1, escolhidas.size());

            contagens.merge(
                    escolhidas.get(0),
                    1,
                    Integer::sum
            );
        }

        Map<String, Double> percentagens =
                new HashMap<>();

        contagens.forEach((id, quantidade) ->

                percentagens.put(
                        id,
                        quantidade * 100.0 / TOTAL_CHUNKS
                )
        );

        System.out.printf(
                "ALFA = %.1f | Distribuicao: %s%n",
                alfa,
                percentagens
        );

        return percentagens;
    }

    private void verificarPercentagem(
            Map<String, Double> resultado,
            String replicaId,
            double esperado
    ) {

        double obtido = resultado.getOrDefault(
                replicaId,
                0.0
        );

        assertEquals(
                esperado,
                obtido,
                2.0,
                "Distribuicao incorreta para " + replicaId
        );
    }
}