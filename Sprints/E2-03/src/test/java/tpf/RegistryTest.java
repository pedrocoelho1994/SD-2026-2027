package tpf;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class RegistryTest {

    private Registry registry;

    @BeforeEach
    void setUp() {
        registry = new Registry();
    }

    @Test
    void registarReplica() {
        registry.registar("r1", 1000, 200);

        Registry.ReplicaInfo replica =
                registry.obter("r1").orElseThrow();

        assertEquals("r1", replica.replicaId());
        assertEquals(1000, replica.quota());
        assertEquals(200, replica.utilizado());
        assertEquals(0, replica.reservado());
        assertEquals(800, replica.livre());
        assertEquals(Registry.Estado.VIVA, replica.estado());
        assertEquals(1, registry.tamanho());
    }

    @Test
    void registarReplicaExistenteNaoDuplica() {
        registry.registar("r1", 1000, 200);
        registry.registar("r1", 1000, 300);

        assertEquals(1, registry.tamanho());
        assertEquals(300,
                registry.obter("r1").orElseThrow().utilizado());
    }

    @Test
    void rejeitarCapacidadeInvalida() {
        assertThrows(IllegalArgumentException.class,
                () -> registry.registar("r1", -100, 0));

        assertThrows(IllegalArgumentException.class,
                () -> registry.registar("r1", 1000, -100));

        assertThrows(IllegalArgumentException.class,
                () -> registry.registar("r1", 1000, 1500));
    }

    @Test
    void rejeitarIdentificadorInvalido() {
        assertThrows(IllegalArgumentException.class,
                () -> registry.registar("", 1000, 0));

        assertThrows(IllegalArgumentException.class,
                () -> registry.registar(null, 1000, 0));
    }

    @Test
    void heartbeatAtualizaReplica() {
        registry.registar("r1", 1000, 200);
        registry.atualizarEstado("r1", Registry.Estado.SUSPEITA);

        assertTrue(registry.heartbeat("r1", 1200, 300));

        Registry.ReplicaInfo replica =
                registry.obter("r1").orElseThrow();

        assertEquals(1200, replica.quota());
        assertEquals(300, replica.utilizado());
        assertEquals(Registry.Estado.VIVA, replica.estado());
    }

    @Test
    void heartbeatReplicaDesconhecida() {
        assertFalse(registry.heartbeat("r99", 1000, 0));
        assertEquals(0, registry.tamanho());
    }

    @Test
    void atualizarEstadoReplica() {
        registry.registar("r1", 1000, 0);

        assertTrue(registry.atualizarEstado(
                "r1", Registry.Estado.SUSPEITA));

        assertEquals(Registry.Estado.SUSPEITA,
                registry.obter("r1").orElseThrow().estado());

        assertTrue(registry.atualizarEstado(
                "r1", Registry.Estado.MORTA));

        assertEquals(Registry.Estado.MORTA,
                registry.obter("r1").orElseThrow().estado());
    }

    @Test
    void listarApenasReplicasVivas() {
        registry.registar("r1", 1000, 0);
        registry.registar("r2", 1000, 0);
        registry.registar("r3", 1000, 0);

        registry.atualizarEstado("r2", Registry.Estado.SUSPEITA);
        registry.atualizarEstado("r3", Registry.Estado.MORTA);

        assertEquals(3, registry.listar().size());
        assertEquals(1, registry.listarVivas().size());
        assertEquals("r1",
                registry.listarVivas().get(0).replicaId());
    }

    @Test
    void reservarEspaco() {
        registry.registar("r1", 1000, 200);

        assertTrue(registry.reservar("r1", 300));

        Registry.ReplicaInfo replica =
                registry.obter("r1").orElseThrow();

        assertEquals(300, replica.reservado());
        assertEquals(500, replica.livre());
        assertEquals(200, replica.utilizado());
    }

    @Test
    void rejeitarReservaSemEspacoSuficiente() {
        registry.registar("r1", 1000, 800);

        assertFalse(registry.reservar("r1", 300));
        assertEquals(0,
                registry.obter("r1").orElseThrow().reservado());
    }

    @Test
    void rejeitarReservaEmReplicaNaoViva() {
        registry.registar("r1", 1000, 0);

        registry.atualizarEstado("r1", Registry.Estado.SUSPEITA);
        assertFalse(registry.reservar("r1", 100));

        registry.atualizarEstado("r1", Registry.Estado.MORTA);
        assertFalse(registry.reservar("r1", 100));
    }

    @Test
    void rejeitarReservaInvalida() {
        registry.registar("r1", 1000, 0);

        assertFalse(registry.reservar("r1", 0));
        assertFalse(registry.reservar("r1", -100));
        assertFalse(registry.reservar("r99", 100));
    }

    @Test
    void libertarReserva() {
        registry.registar("r1", 1000, 200);
        registry.reservar("r1", 300);

        assertTrue(registry.libertarReserva("r1", 100));

        Registry.ReplicaInfo replica =
                registry.obter("r1").orElseThrow();

        assertEquals(200, replica.reservado());
        assertEquals(600, replica.livre());
    }

    @Test
    void rejeitarLibertacaoSuperiorAoReservado() {
        registry.registar("r1", 1000, 0);
        registry.reservar("r1", 100);

        assertFalse(registry.libertarReserva("r1", 200));
        assertEquals(100,
                registry.obter("r1").orElseThrow().reservado());
    }

    @Test
    void confirmarReserva() {
        registry.registar("r1", 1000, 200);
        registry.reservar("r1", 300);

        assertTrue(registry.confirmarReserva("r1", 300));

        Registry.ReplicaInfo replica =
                registry.obter("r1").orElseThrow();

        assertEquals(500, replica.utilizado());
        assertEquals(0, replica.reservado());
        assertEquals(500, replica.livre());
    }

    @Test
    void rejeitarConfirmacaoSuperiorAoReservado() {
        registry.registar("r1", 1000, 0);
        registry.reservar("r1", 100);

        assertFalse(registry.confirmarReserva("r1", 200));
        assertEquals(100,
                registry.obter("r1").orElseThrow().reservado());
        assertEquals(0,
                registry.obter("r1").orElseThrow().utilizado());
    }

    @Test
    void heartbeatPreservaReservas() {
        registry.registar("r1", 1000, 200);
        registry.reservar("r1", 300);

        registry.heartbeat("r1", 1000, 250);

        Registry.ReplicaInfo replica =
                registry.obter("r1").orElseThrow();

        assertEquals(300, replica.reservado());
        assertEquals(250, replica.utilizado());
        assertEquals(450, replica.livre());
    }

    @Test
    void reservasConcorrentesNaoExcedemCapacidade()
            throws Exception {

        registry.registar("r1", 1000, 0);

        ExecutorService executor =
                Executors.newFixedThreadPool(2);

        CountDownLatch inicio = new CountDownLatch(1);

        try {
            Future<Boolean> reserva1 = executor.submit(() -> {
                inicio.await();
                return registry.reservar("r1", 700);
            });

            Future<Boolean> reserva2 = executor.submit(() -> {
                inicio.await();
                return registry.reservar("r1", 700);
            });

            inicio.countDown();

            boolean resultado1 = reserva1.get(5, TimeUnit.SECONDS);
            boolean resultado2 = reserva2.get(5, TimeUnit.SECONDS);

            assertNotEquals(resultado1, resultado2);

            Registry.ReplicaInfo replica =
                    registry.obter("r1").orElseThrow();

            assertEquals(700, replica.reservado());
            assertEquals(300, replica.livre());

        } finally {
            executor.shutdownNow();
        }
    }
}