package tpf;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class PlacementTest {

    private Registry registry;
    private Placement placement;

    @BeforeEach
    void setUp() {
        registry = new Registry();
        placement = new Placement(registry);
    }

    @Test
    void selecionarReplicasComMaiorEspacoLivre() {
        registry.registar("r1", 1000, 100);
        registry.registar("r2", 1000, 400);
        registry.registar("r3", 1000, 700);

        List<String> selecionadas =
                placement.selecionarEReservar(200, 2);

        assertEquals(List.of("r1", "r2"), selecionadas);
    }

    @Test
    void excluirReplicasSuspeitas() {
        registry.registar("r1", 1000, 0);
        registry.registar("r2", 800, 0);

        registry.atualizarEstado(
                "r1", Registry.Estado.SUSPEITA);

        assertEquals(List.of("r2"),
                placement.selecionarEReservar(200, 1));
    }

    @Test
    void excluirReplicasMortas() {
        registry.registar("r1", 1000, 0);
        registry.registar("r2", 800, 0);

        registry.atualizarEstado(
                "r1", Registry.Estado.MORTA);

        assertEquals(List.of("r2"),
                placement.selecionarEReservar(200, 1));
    }

    @Test
    void excluirReplicasSemCapacidadeSuficiente() {
        registry.registar("r1", 1000, 900);
        registry.registar("r2", 1000, 200);

        assertEquals(List.of("r2"),
                placement.selecionarEReservar(300, 1));
    }

    @Test
    void selecionarReplicasDistintas() {
        registry.registar("r1", 1000, 0);
        registry.registar("r2", 1000, 0);
        registry.registar("r3", 1000, 0);

        List<String> selecionadas =
                placement.selecionarEReservar(200, 3);

        assertEquals(3, selecionadas.size());
        assertEquals(3, new HashSet<>(selecionadas).size());
    }

    @Test
    void cumprirFatorReplicacao() {
        registry.registar("r1", 1000, 0);
        registry.registar("r2", 1000, 0);
        registry.registar("r3", 1000, 0);

        List<String> selecionadas =
                placement.selecionarEReservar(200, 2);

        assertEquals(2, selecionadas.size());
    }

    @Test
    void reservarEspacoNasReplicasSelecionadas() {
        registry.registar("r1", 1000, 0);
        registry.registar("r2", 800, 0);
        registry.registar("r3", 600, 0);

        placement.selecionarEReservar(300, 2);

        assertEquals(300,
                registry.obter("r1").orElseThrow().reservado());

        assertEquals(300,
                registry.obter("r2").orElseThrow().reservado());

        assertEquals(0,
                registry.obter("r3").orElseThrow().reservado());
    }

    @Test
    void rejeitarFatorReplicacaoImpossivel() {
        registry.registar("r1", 1000, 0);
        registry.registar("r2", 1000, 0);

        List<String> selecionadas =
                placement.selecionarEReservar(200, 3);

        assertTrue(selecionadas.isEmpty());

        assertEquals(0,
                registry.obter("r1").orElseThrow().reservado());

        assertEquals(0,
                registry.obter("r2").orElseThrow().reservado());
    }

    @Test
    void rejeitarPedidoSemCapacidadeSuficiente() {
        registry.registar("r1", 1000, 900);
        registry.registar("r2", 1000, 800);

        assertTrue(
                placement.selecionarEReservar(300, 1).isEmpty());

        assertEquals(0,
                registry.obter("r1").orElseThrow().reservado());

        assertEquals(0,
                registry.obter("r2").orElseThrow().reservado());
    }

    @Test
    void preservarReservasAnterioresQuandoPedidoFalha() {
        registry.registar("r1", 1000, 0);
        registry.registar("r2", 1000, 0);

        assertTrue(registry.reservar("r1", 200));

        assertTrue(
                placement.selecionarEReservar(900, 2).isEmpty());

        assertEquals(200,
                registry.obter("r1").orElseThrow().reservado());

        assertEquals(0,
                registry.obter("r2").orElseThrow().reservado());
    }

    @Test
    void desempatarPeloIdentificador() {
        registry.registar("r3", 1000, 0);
        registry.registar("r1", 1000, 0);
        registry.registar("r2", 1000, 0);

        assertEquals(List.of("r1", "r2"),
                placement.selecionarEReservar(200, 2));
    }

    @Test
    void considerarReservasExistentesNaSelecao() {
        registry.registar("r1", 1000, 0);
        registry.registar("r2", 800, 0);

        registry.reservar("r1", 500);

        assertEquals(List.of("r2"),
                placement.selecionarEReservar(200, 1));
    }

    @Test
    void aceitarCapacidadeExata() {
        registry.registar("r1", 1000, 700);

        assertEquals(List.of("r1"),
                placement.selecionarEReservar(300, 1));

        assertEquals(0,
                registry.obter("r1").orElseThrow().livre());
    }

    @Test
    void rejeitarTamanhoInvalido() {
        assertThrows(IllegalArgumentException.class,
                () -> placement.selecionarEReservar(0, 1));

        assertThrows(IllegalArgumentException.class,
                () -> placement.selecionarEReservar(-100, 1));
    }

    @Test
    void rejeitarFatorReplicacaoInvalido() {
        assertThrows(IllegalArgumentException.class,
                () -> placement.selecionarEReservar(100, 0));

        assertThrows(IllegalArgumentException.class,
                () -> placement.selecionarEReservar(100, -1));
    }

    @Test
    void rejeitarPedidoSemReplicasRegistadas() {
        assertTrue(
                placement.selecionarEReservar(100, 1).isEmpty());
    }

    @Test
    void pedidosConcorrentesNaoExcedemCapacidade()
            throws Exception {

        registry.registar("r1", 1000, 0);
        registry.registar("r2", 1000, 0);

        ExecutorService executor =
                Executors.newFixedThreadPool(2);

        CountDownLatch inicio = new CountDownLatch(1);

        try {
            Future<List<String>> pedido1 =
                    executor.submit(() -> {
                        inicio.await();
                        return placement.selecionarEReservar(700, 2);
                    });

            Future<List<String>> pedido2 =
                    executor.submit(() -> {
                        inicio.await();
                        return placement.selecionarEReservar(700, 2);
                    });

            inicio.countDown();

            List<String> resultado1 =
                    pedido1.get(5, TimeUnit.SECONDS);

            List<String> resultado2 =
                    pedido2.get(5, TimeUnit.SECONDS);

            assertTrue(
                    (resultado1.size() == 2 && resultado2.isEmpty())
                    ||
                    (resultado2.size() == 2 && resultado1.isEmpty())
            );

            assertEquals(700,
                    registry.obter("r1").orElseThrow().reservado());

            assertEquals(700,
                    registry.obter("r2").orElseThrow().reservado());

            assertEquals(300,
                    registry.obter("r1").orElseThrow().livre());

            assertEquals(300,
                    registry.obter("r2").orElseThrow().livre());

        } finally {
            executor.shutdownNow();
        }
    }
}