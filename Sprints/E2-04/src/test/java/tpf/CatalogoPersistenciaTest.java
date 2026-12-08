package tpf;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class CatalogoPersistenciaTest {

    @TempDir
    Path tempDir;

    // E2-04: catalogo.txt passou a ter cabeçalho (versão do manifesto 0 = nunca publicado).
    private static String cabecalho(int linhas, long proximoLsn) {
        return "TPF-CATALOGO;1;0;" + Wire.R + ";" + proximoLsn + ";" + linhas;
    }

    @Test
    void criarCatalogoSemFicheiroExistente()
            throws IOException {

        Path ficheiro = tempDir.resolve("catalogo.txt");

        Catalogo catalogo = new Catalogo(ficheiro);

        assertEquals(0, catalogo.tamanho());
        assertTrue(catalogo.listar().isEmpty());
    }

    @Test
    void persistirChunkEmDisco()
            throws IOException {

        Path ficheiro = tempDir.resolve("catalogo.txt");

        Catalogo catalogo = new Catalogo(ficheiro);

        assertTrue(catalogo.registar(
                "chunk-1", 1, 10, 4096, Wire.R));

        assertTrue(Files.exists(ficheiro));
        assertEquals(cabecalho(1, 11) + "\nchunk-1;1;10;4096;;SELADO", Files.readString(ficheiro).strip());
    }

    @Test
    void recuperarChunkAposReinicio()
            throws IOException {

        Path ficheiro = tempDir.resolve("catalogo.txt");

        Catalogo original = new Catalogo(ficheiro);

        original.registar(
                "chunk-1", 1, 10, 4096, Wire.R);

        Catalogo recuperado = new Catalogo(ficheiro);

        assertEquals(1, recuperado.tamanho());

        Catalogo.ChunkInfo chunk =
                recuperado.obter("chunk-1").orElseThrow();

        assertEquals("chunk-1", chunk.chunkId());
        assertEquals(1, chunk.lsnInicial());
        assertEquals(10, chunk.lsnFinal());
        assertEquals(4096, chunk.tamanho());
        assertEquals(Wire.R, chunk.fatorReplicacao());
        assertEquals(Catalogo.Estado.SELADO, chunk.estado());
    }

    @Test
    void recuperarConfirmacoesAposReinicio()
            throws IOException {

        Path ficheiro = tempDir.resolve("catalogo.txt");

        Catalogo original = new Catalogo(ficheiro);

        original.registar(
                "chunk-1", 1, 10, 4096, Wire.R);

        original.confirmar("chunk-1", "replica-1");
        original.confirmar("chunk-1", "replica-2");

        Catalogo recuperado = new Catalogo(ficheiro);

        Catalogo.ChunkInfo chunk =
                recuperado.obter("chunk-1").orElseThrow();

        assertEquals(2, chunk.numeroConfirmacoes());
        assertTrue(chunk.subreplicado());
        assertEquals(cabecalho(1, 11) + "\nchunk-1;1;10;4096;replica-1,replica-2;DURAVEL",
                Files.readString(ficheiro).strip());

        assertEquals(
                Set.of("replica-1", "replica-2"),
                chunk.replicasConfirmadas()
        );

        assertEquals(
                Catalogo.Estado.DURAVEL,
                chunk.estado()
        );
    }

    @Test
    void recuperarChunkCompleto()
            throws IOException {

        Path ficheiro = tempDir.resolve("catalogo.txt");

        Catalogo original = new Catalogo(ficheiro);

        original.registar(
                "chunk-1", 1, 10, 4096, Wire.R);

        original.confirmar("chunk-1", "replica-1");
        original.confirmar("chunk-1", "replica-2");
        original.confirmar("chunk-1", "replica-3");

        Catalogo recuperado = new Catalogo(ficheiro);

        Catalogo.ChunkInfo chunk =
                recuperado.obter("chunk-1").orElseThrow();

        assertEquals(3, chunk.numeroConfirmacoes());
        assertFalse(chunk.subreplicado());

        assertEquals(
                Catalogo.Estado.DURAVEL,
                chunk.estado()
        );
    }

    @Test
    void recuperarVariosChunks()
            throws IOException {

        Path ficheiro = tempDir.resolve("catalogo.txt");

        Catalogo original = new Catalogo(ficheiro);

        original.registar(
                "chunk-1", 1, 10, 4096, Wire.R);

        original.registar(
                "chunk-2", 11, 20, 8192, Wire.R);

        original.registar(
                "chunk-3", 21, 30, 4096, Wire.R);

        Catalogo recuperado = new Catalogo(ficheiro);

        assertEquals(3, recuperado.tamanho());

        assertTrue(recuperado.existe("chunk-1"));
        assertTrue(recuperado.existe("chunk-2"));
        assertTrue(recuperado.existe("chunk-3"));
    }

    @Test
    void persistirRemocaoDeConfirmacao()
            throws IOException {

        Path ficheiro = tempDir.resolve("catalogo.txt");

        Catalogo original = new Catalogo(ficheiro);

        original.registar(
                "chunk-1", 1, 10, 4096, Wire.R);

        original.confirmar("chunk-1", "replica-1");
        original.confirmar("chunk-1", "replica-2");

        assertTrue(original.removerConfirmacao(
                "chunk-1", "replica-2"));

        Catalogo recuperado = new Catalogo(ficheiro);

        Catalogo.ChunkInfo chunk =
                recuperado.obter("chunk-1").orElseThrow();

        assertEquals(
                Set.of("replica-1"),
                chunk.replicasConfirmadas()
        );

        // E2-04 (decisão do Tiago): DURAVEL é definitivo e sobrevive ao recarregamento.
        assertEquals(
                Catalogo.Estado.DURAVEL,
                chunk.estado()
        );
    }

    @Test
    void persistirRemocaoDeReplica()
            throws IOException {

        Path ficheiro = tempDir.resolve("catalogo.txt");

        Catalogo original = new Catalogo(ficheiro);

        original.registar(
                "chunk-1", 1, 10, 4096, Wire.R);

        original.registar(
                "chunk-2", 11, 20, 4096, Wire.R);

        original.confirmar("chunk-1", "replica-1");
        original.confirmar("chunk-2", "replica-1");
        original.confirmar("chunk-2", "replica-2");

        assertEquals(
                2,
                original.removerReplica("replica-1")
        );

        Catalogo recuperado = new Catalogo(ficheiro);

        assertTrue(
                recuperado.obter("chunk-1")
                        .orElseThrow()
                        .replicasConfirmadas()
                        .isEmpty()
        );

        assertEquals(
                Set.of("replica-2"),
                recuperado.obter("chunk-2")
                        .orElseThrow()
                        .replicasConfirmadas()
        );
    }

    @Test
    void impedirDuplicadosAposReinicio()
            throws IOException {

        Path ficheiro = tempDir.resolve("catalogo.txt");

        Catalogo original = new Catalogo(ficheiro);

        original.registar(
                "chunk-1", 1, 10, 4096, Wire.R);

        original.confirmar("chunk-1", "replica-1");

        Catalogo recuperado = new Catalogo(ficheiro);

        assertFalse(recuperado.registar(
                "chunk-1", 1, 10, 4096, Wire.R));

        assertFalse(recuperado.confirmar(
                "chunk-1", "replica-1"));

        assertEquals(1, recuperado.tamanho());

        assertEquals(
                1,
                recuperado.obter("chunk-1")
                        .orElseThrow()
                        .numeroConfirmacoes()
        );
    }

    @Test
    void recuperarIdentificadoresComCaracteresEspeciais()
            throws IOException {

        Path ficheiro = tempDir.resolve("catalogo.txt");

        String chunkId = "chunk-especial-ç";
        String replicaId = "replica-teste-á";

        Catalogo original = new Catalogo(ficheiro);

        original.registar(
                chunkId, 1, 10, 4096, Wire.R);

        original.confirmar(chunkId, replicaId);

        Catalogo recuperado = new Catalogo(ficheiro);

        assertTrue(recuperado.existe(chunkId));

        assertEquals(
                Set.of(replicaId),
                recuperado.obter(chunkId)
                        .orElseThrow()
                        .replicasConfirmadas()
        );
    }

    @Test
    void rejeitarCatalogoCorrompido()
            throws IOException {

        Path ficheiro = tempDir.resolve("catalogo.txt");

        Files.writeString(
                ficheiro,
                "conteudo-invalido"
        );

        assertThrows(
                IOException.class,
                () -> new Catalogo(ficheiro)
        );
    }

    @Test
    void criarDiretoriosAutomaticamente()
            throws IOException {

        Path ficheiro = tempDir
                .resolve("dados")
                .resolve("lider")
                .resolve("catalogo.txt");

        Catalogo catalogo = new Catalogo(ficheiro);

        catalogo.registar(
                "chunk-1", 1, 10, 4096, Wire.R);

        assertTrue(Files.exists(ficheiro));
    }

    @Test
    void reverterRegistoQuandoPersistenciaFalha()
            throws IOException {

        Path diretorio = tempDir.resolve("dados");
        Path ficheiro = diretorio.resolve("catalogo.txt");

        Catalogo catalogo = new Catalogo(ficheiro);

        Files.delete(diretorio);

        Files.writeString(
                diretorio,
                "impedir criacao do ficheiro"
        );

        assertThrows(
                UncheckedIOException.class,
                () -> catalogo.registar(
                        "chunk-1", 1, 10, 4096, Wire.R)
        );

        assertEquals(0, catalogo.tamanho());
        assertFalse(catalogo.existe("chunk-1"));
    }

    @Test
    void reverterConfirmacaoQuandoPersistenciaFalha()
            throws IOException {

        Path diretorio = tempDir.resolve("dados");
        Path ficheiro = diretorio.resolve("catalogo.txt");

        Catalogo catalogo = new Catalogo(ficheiro);

        catalogo.registar(
                "chunk-1", 1, 10, 4096, Wire.R);

        Files.delete(ficheiro);
        Files.delete(diretorio);

        Files.writeString(
                diretorio,
                "impedir persistencia"
        );

        assertThrows(
                UncheckedIOException.class,
                () -> catalogo.confirmar(
                        "chunk-1", "replica-1")
        );

        Catalogo.ChunkInfo chunk =
                catalogo.obter("chunk-1").orElseThrow();

        assertEquals(0, chunk.numeroConfirmacoes());

        assertEquals(
                Catalogo.Estado.SELADO,
                chunk.estado()
        );
    }

    @Test
    void rejeitarSeparadoresNosIdentificadores() throws IOException {
        Path ficheiro = tempDir.resolve("catalogo.txt");
        Catalogo catalogo = new Catalogo(ficheiro);
        assertThrows(IllegalArgumentException.class,
                () -> catalogo.registar("chunk;invalido", 1, 10, 4096, Wire.R));
        assertTrue(catalogo.registar("chunk-1", 1, 10, 4096, Wire.R));
        assertFalse(catalogo.confirmar("chunk-1", "replica,invalida"));
        assertEquals(cabecalho(1, 11) + "\nchunk-1;1;10;4096;;SELADO", Files.readString(ficheiro).strip());
    }

    @Test
    void rejeitarEstadoInconsistente() throws IOException {
        // SELADO com o mínimo de confirmações (2 de R=3) é inconsistente.
        Path ficheiro = tempDir.resolve("catalogo.txt");
        Files.writeString(ficheiro, "chunk-1;1;10;4096;replica-1,replica-2;SELADO\n");
        assertThrows(IOException.class, () -> new Catalogo(ficheiro));
    }

    @Test
    void duravelComMenosCopiasDoQueOMinimoEValidoEContinuaDuravel() throws IOException {
        // E2-04: DURAVEL definitivo. Um chunk que perdeu cópias depois de durável carrega-se.
        Path ficheiro = tempDir.resolve("catalogo.txt");
        Files.writeString(ficheiro, "chunk-1;1;10;4096;replica-1;DURAVEL\n");
        Catalogo catalogo = new Catalogo(ficheiro);
        assertEquals(Catalogo.Estado.DURAVEL, catalogo.obter("chunk-1").orElseThrow().estado());
        assertTrue(catalogo.confirmar("chunk-1", "replica-2"));
        assertTrue(catalogo.removerConfirmacao("chunk-1", "replica-1"));
        assertTrue(catalogo.removerConfirmacao("chunk-1", "replica-2"));
        assertEquals(Catalogo.Estado.DURAVEL, catalogo.obter("chunk-1").orElseThrow().estado());
        assertTrue(Files.readString(ficheiro).strip().endsWith("chunk-1;1;10;4096;;DURAVEL"));
    }
}
