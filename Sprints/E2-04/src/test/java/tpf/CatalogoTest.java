package tpf;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class CatalogoTest {

    private Catalogo catalogo;

    @BeforeEach
    void preparar() {
        catalogo = new Catalogo();
    }

    // Testar o registo de um novo chunk
    @Test
    void registarChunk() {

        assertTrue(catalogo.registar(
                "chunk1", 1, 10, 4096, 3));

        Catalogo.ChunkInfo chunk =
                catalogo.obter("chunk1").orElseThrow();

        assertEquals("chunk1", chunk.chunkId());
        assertEquals(1, chunk.lsnInicial());
        assertEquals(10, chunk.lsnFinal());
        assertEquals(4096, chunk.tamanho());
        assertEquals(3, chunk.fatorReplicacao());
        assertEquals(0, chunk.numeroConfirmacoes());
        assertEquals(Catalogo.Estado.SELADO, chunk.estado());
        assertEquals(1, catalogo.tamanho());
    }

    // Impedir o registo duplicado de chunks
    @Test
    void rejeitarChunkDuplicado() {

        assertTrue(catalogo.registar(
                "chunk1", 1, 10, 4096, 3));

        assertFalse(catalogo.registar(
                "chunk1", 11, 20, 8192, 3));

        assertEquals(1, catalogo.tamanho());

        assertEquals(1, catalogo.obter("chunk1")
                .orElseThrow().lsnInicial());
    }

    // Validar identificadores
    @Test
    void rejeitarIdentificadorInvalido() {

        assertThrows(IllegalArgumentException.class,
                () -> catalogo.registar(
                        null, 1, 10, 4096, 3));

        assertThrows(IllegalArgumentException.class,
                () -> catalogo.registar(
                        "", 1, 10, 4096, 3));

        assertThrows(IllegalArgumentException.class,
                () -> catalogo.registar(
                        " ", 1, 10, 4096, 3));
    }

    // Validar intervalos de LSN
    @Test
    void rejeitarIntervaloLsnInvalido() {

        assertThrows(IllegalArgumentException.class,
                () -> catalogo.registar(
                        "chunk1", 0, 10, 4096, 3));

        assertThrows(IllegalArgumentException.class,
                () -> catalogo.registar(
                        "chunk1", 10, 5, 4096, 3));
    }

    // Validar o tamanho dos chunks
    @Test
    void rejeitarTamanhoInvalido() {

        assertThrows(IllegalArgumentException.class,
                () -> catalogo.registar(
                        "chunk1", 1, 10, 0, 3));

        assertThrows(IllegalArgumentException.class,
                () -> catalogo.registar(
                        "chunk1", 1, 10, -100, 3));
    }

    // Validar o fator de replicação
    @Test
    void rejeitarFatorReplicacaoInvalido() {

        assertThrows(IllegalArgumentException.class,
                () -> catalogo.registar(
                        "chunk1", 1, 10, 4096, 0));

        assertThrows(IllegalArgumentException.class,
                () -> catalogo.registar(
                        "chunk1", 1, 10, 4096,
                        Wire.W_MIN - 1));
    }

    // Registar uma confirmação de armazenamento
    @Test
    void confirmarChunk() {

        catalogo.registar("chunk1", 1, 10, 4096, 3);

        assertTrue(catalogo.confirmar("chunk1", "r1"));

        Catalogo.ChunkInfo chunk =
                catalogo.obter("chunk1").orElseThrow();

        assertEquals(1, chunk.numeroConfirmacoes());
        assertEquals(Set.of("r1"),
                chunk.replicasConfirmadas());
    }

    // Impedir a contabilização de ACKs duplicados
    @Test
    void rejeitarConfirmacaoDuplicada() {

        catalogo.registar("chunk1", 1, 10, 4096, 3);

        assertTrue(catalogo.confirmar("chunk1", "r1"));
        assertFalse(catalogo.confirmar("chunk1", "r1"));

        assertEquals(1, catalogo.obter("chunk1")
                .orElseThrow().numeroConfirmacoes());
    }

    // Rejeitar confirmações de chunks desconhecidos
    @Test
    void rejeitarConfirmacaoChunkDesconhecido() {

        assertFalse(catalogo.confirmar(
                "desconhecido", "r1"));
    }

    // Rejeitar identificadores de réplicas inválidos
    @Test
    void rejeitarReplicaInvalida() {

        catalogo.registar("chunk1", 1, 10, 4096, 3);

        assertFalse(catalogo.confirmar("chunk1", null));
        assertFalse(catalogo.confirmar("chunk1", ""));
        assertFalse(catalogo.confirmar("chunk1", " "));
        assertFalse(catalogo.confirmar("chunk1", "r;1"));
        assertFalse(catalogo.confirmar("chunk1", "r,1"));

        assertEquals(0, catalogo.obter("chunk1")
                .orElseThrow().numeroConfirmacoes());
    }

    // Verificar o estado SELADO
    @Test
    void manterEstadoSelado() {

        catalogo.registar("chunk1", 1, 10, 4096, 3);

        catalogo.confirmar("chunk1", "r1");

        assertEquals(Catalogo.Estado.SELADO,
                catalogo.obter("chunk1")
                        .orElseThrow().estado());
    }

    // Verificar a transição para DURAVEL
    @Test
    void atingirEstadoDuravelSubreplicado() {

        catalogo.registar("chunk1", 1, 10, 4096, 3);

        catalogo.confirmar("chunk1", "r1");
        catalogo.confirmar("chunk1", "r2");

        assertEquals(Catalogo.Estado.DURAVEL,
                catalogo.obter("chunk1")
                        .orElseThrow().estado());
        assertEquals(true, catalogo.obter("chunk1").orElseThrow().subreplicado());
    }

    // Verificar a transição para DURAVEL com R copias
    @Test
    void atingirEstadoDuravelCompleto() {

        catalogo.registar("chunk1", 1, 10, 4096, 3);

        catalogo.confirmar("chunk1", "r1");
        catalogo.confirmar("chunk1", "r2");
        catalogo.confirmar("chunk1", "r3");

        assertEquals(Catalogo.Estado.DURAVEL,
                catalogo.obter("chunk1")
                        .orElseThrow().estado());
        assertEquals(false, catalogo.obter("chunk1").orElseThrow().subreplicado());
    }

    // Verificar a alteração de estado após perder uma réplica
    @Test
    void removerConfirmacao() {

        catalogo.registar("chunk1", 1, 10, 4096, 3);

        catalogo.confirmar("chunk1", "r1");
        catalogo.confirmar("chunk1", "r2");
        catalogo.confirmar("chunk1", "r3");

        assertTrue(catalogo.removerConfirmacao(
                "chunk1", "r3"));

        assertEquals(Catalogo.Estado.DURAVEL,
                catalogo.obter("chunk1")
                        .orElseThrow().estado());

        assertTrue(catalogo.removerConfirmacao(
                "chunk1", "r2"));

        // E2-04 (decisão do Tiago): DURAVEL é definitivo. Abaixo do mínimo continua DURAVEL,
        // mas fica subreplicado (o reconciliador repara).
        assertEquals(Catalogo.Estado.DURAVEL,
                catalogo.obter("chunk1")
                        .orElseThrow().estado());
        assertTrue(catalogo.obter("chunk1").orElseThrow().subreplicado());
    }

    // E2-04: DURAVEL definitivo também quando /config r sobe o R (e o mínimo)
    @Test
    void duravelContinuaDuravelQuandoRSobe() {

        catalogo.registar("chunk1", 1, 10, 4096, 3);
        catalogo.confirmar("chunk1", "r1");
        catalogo.confirmar("chunk1", "r2");
        catalogo.registar("chunk2", 11, 20, 4096, 3);
        catalogo.confirmar("chunk2", "r1");

        catalogo.definirFatorReplicacao(5);                 // mínimo passa de 2 para 3

        assertEquals(Catalogo.Estado.DURAVEL, catalogo.obter("chunk1").orElseThrow().estado());
        assertEquals(Catalogo.Estado.SELADO, catalogo.obter("chunk2").orElseThrow().estado());
    }

    // Rejeitar a remoção de confirmações inexistentes
    @Test
    void rejeitarRemocaoConfirmacaoInexistente() {

        catalogo.registar("chunk1", 1, 10, 4096, 3);

        assertFalse(catalogo.removerConfirmacao(
                "chunk1", "r1"));

        assertFalse(catalogo.removerConfirmacao(
                "desconhecido", "r1"));
    }

    // Remover uma réplica de todos os chunks
    @Test
    void removerReplicaDoCatalogo() {

        catalogo.registar("chunk1", 1, 10, 4096, 3);
        catalogo.registar("chunk2", 11, 20, 4096, 3);
        catalogo.registar("chunk3", 21, 30, 4096, 3);

        catalogo.confirmar("chunk1", "r1");
        catalogo.confirmar("chunk1", "r2");
        catalogo.confirmar("chunk2", "r1");
        catalogo.confirmar("chunk3", "r2");

        assertEquals(2, catalogo.removerReplica("r1"));

        assertEquals(Set.of("r2"),
                catalogo.obter("chunk1")
                        .orElseThrow().replicasConfirmadas());

        assertEquals(0, catalogo.obter("chunk2")
                .orElseThrow().numeroConfirmacoes());

        assertEquals(Set.of("r2"),
                catalogo.obter("chunk3")
                        .orElseThrow().replicasConfirmadas());
    }

    // Listar chunks por estado
    @Test
    void listarChunksPorEstado() {

        catalogo.registar("chunk1", 1, 10, 4096, 3);
        catalogo.registar("chunk2", 11, 20, 4096, 3);
        catalogo.registar("chunk3", 21, 30, 4096, 3);

        catalogo.confirmar("chunk2", "r1");
        catalogo.confirmar("chunk2", "r2");

        catalogo.confirmar("chunk3", "r1");
        catalogo.confirmar("chunk3", "r2");
        catalogo.confirmar("chunk3", "r3");

        assertEquals("chunk1",
                catalogo.listarPorEstado(
                        Catalogo.Estado.SELADO)
                        .get(0).chunkId());

        assertEquals(Set.of("chunk2", "chunk3"),
                Set.copyOf(catalogo.listarPorEstado(Catalogo.Estado.DURAVEL)
                        .stream().map(Catalogo.ChunkInfo::chunkId).toList()));
    }

    // Identificar chunks com replicação incompleta
    @Test
    void listarChunksIncompletos() {

        catalogo.registar("chunk1", 1, 10, 4096, 3);
        catalogo.registar("chunk2", 11, 20, 4096, 3);
        catalogo.registar("chunk3", 21, 30, 4096, 3);

        catalogo.confirmar("chunk2", "r1");
        catalogo.confirmar("chunk2", "r2");

        catalogo.confirmar("chunk3", "r1");
        catalogo.confirmar("chunk3", "r2");
        catalogo.confirmar("chunk3", "r3");

        Set<String> incompletos = Set.copyOf(
                catalogo.listarIncompletos()
                        .stream()
                        .map(Catalogo.ChunkInfo::chunkId)
                        .toList()
        );

        assertEquals(Set.of("chunk1", "chunk2"),
                incompletos);
    }

    // Pesquisar chunks por intervalo de LSN
    @Test
    void procurarChunksPorLsn() {

        catalogo.registar("chunk3", 21, 30, 4096, 3);
        catalogo.registar("chunk1", 1, 10, 4096, 3);
        catalogo.registar("chunk2", 11, 20, 4096, 3);

        List<String> resultado =
                catalogo.procurarPorLsn(5, 25)
                        .stream()
                        .map(Catalogo.ChunkInfo::chunkId)
                        .toList();

        assertEquals(
                List.of("chunk1", "chunk2", "chunk3"),
                resultado);

        assertEquals(
                List.of("chunk2"),
                catalogo.procurarPorLsn(11, 20)
                        .stream()
                        .map(Catalogo.ChunkInfo::chunkId)
                        .toList());

        assertTrue(
                catalogo.procurarPorLsn(31, 40).isEmpty());
    }

    // Validar intervalos de pesquisa
    @Test
    void rejeitarPesquisaLsnInvalida() {

        assertThrows(IllegalArgumentException.class,
                () -> catalogo.procurarPorLsn(0, 10));

        assertThrows(IllegalArgumentException.class,
                () -> catalogo.procurarPorLsn(20, 10));
    }

    // Consultar chunks existentes e inexistentes
    @Test
    void consultarExistenciaChunk() {

        catalogo.registar("chunk1", 1, 10, 4096, 3);

        assertTrue(catalogo.existe("chunk1"));
        assertFalse(catalogo.existe("chunk2"));

        assertTrue(catalogo.obter("chunk1").isPresent());
        assertTrue(catalogo.obter("chunk2").isEmpty());
    }

    // Contabilizar chunks por estado
    @Test
    void contarChunksPorEstado() {

        catalogo.registar("chunk1", 1, 10, 4096, 3);
        catalogo.registar("chunk2", 11, 20, 4096, 3);

        catalogo.confirmar("chunk2", "r1");
        catalogo.confirmar("chunk2", "r2");

        assertEquals(2, catalogo.tamanho());
        assertEquals(2, catalogo.listar().size());

        assertEquals(1, catalogo.contarPorEstado(
                Catalogo.Estado.SELADO));

        assertEquals(1, catalogo.contarPorEstado(
                Catalogo.Estado.DURAVEL));

        assertEquals(2, catalogo.listarIncompletos().size());
    }

    // Garantir que os snapshots são imutáveis
    @Test
    void protegerSnapshotDoCatalogo() {

        catalogo.registar("chunk1", 1, 10, 4096, 3);
        catalogo.confirmar("chunk1", "r1");

        Catalogo.ChunkInfo snapshot =
                catalogo.obter("chunk1").orElseThrow();

        assertThrows(UnsupportedOperationException.class,
                () -> snapshot.replicasConfirmadas()
                        .add("r2"));

        catalogo.confirmar("chunk1", "r2");

        assertEquals(1, snapshot.numeroConfirmacoes());

        assertEquals(2, catalogo.obter("chunk1")
                .orElseThrow().numeroConfirmacoes());
    }

    // Testar confirmações concorrentes de réplicas distintas
    @Test
    void confirmarChunksConcorrentemente() throws Exception {

        catalogo.registar("chunk1", 1, 10, 4096, 3);

        ExecutorService executor =
                Executors.newFixedThreadPool(3);

        CountDownLatch inicio = new CountDownLatch(1);

        try {

            Future<Boolean> f1 = executor.submit(() -> {
                inicio.await();
                return catalogo.confirmar("chunk1", "r1");
            });

            Future<Boolean> f2 = executor.submit(() -> {
                inicio.await();
                return catalogo.confirmar("chunk1", "r2");
            });

            Future<Boolean> f3 = executor.submit(() -> {
                inicio.await();
                return catalogo.confirmar("chunk1", "r3");
            });

            inicio.countDown();

            assertTrue(f1.get(5, TimeUnit.SECONDS));
            assertTrue(f2.get(5, TimeUnit.SECONDS));
            assertTrue(f3.get(5, TimeUnit.SECONDS));

            Catalogo.ChunkInfo chunk =
                    catalogo.obter("chunk1").orElseThrow();

            assertEquals(3, chunk.numeroConfirmacoes());

            assertEquals(Catalogo.Estado.DURAVEL,
                    chunk.estado());

        } finally {
            executor.shutdownNow();
        }
    }

    // Impedir ACKs duplicados em acessos concorrentes
    @Test
    void impedirConfirmacoesDuplicadasConcorrentes()
            throws Exception {

        catalogo.registar("chunk1", 1, 10, 4096, 3);

        ExecutorService executor =
                Executors.newFixedThreadPool(2);

        CountDownLatch inicio = new CountDownLatch(1);

        try {

            Future<Boolean> f1 = executor.submit(() -> {
                inicio.await();
                return catalogo.confirmar("chunk1", "r1");
            });

            Future<Boolean> f2 = executor.submit(() -> {
                inicio.await();
                return catalogo.confirmar("chunk1", "r1");
            });

            inicio.countDown();

            boolean resultado1 =
                    f1.get(5, TimeUnit.SECONDS);

            boolean resultado2 =
                    f2.get(5, TimeUnit.SECONDS);

            assertTrue(resultado1 ^ resultado2);

            assertEquals(1, catalogo.obter("chunk1")
                    .orElseThrow().numeroConfirmacoes());

        } finally {
            executor.shutdownNow();
        }
    }
}
