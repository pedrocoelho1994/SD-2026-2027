package tpf;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.GeneralSecurityException;
import java.security.KeyPair;

import static org.junit.jupiter.api.Assertions.*;

class ReplicaIdentityTest {

    @TempDir
    Path diretorioTemporario;

    @Test
    void criarNovaIdentidade() throws Exception {

        ReplicaIdentity identidade =
                ReplicaIdentity.carregarOuCriar(
                        "r1", diretorioTemporario);

        Path diretorio = diretorioTemporario.resolve("dados-r1");

        assertEquals("r1", identidade.getId());
        assertEquals(diretorio, identidade.getDiretorio());

        assertTrue(Files.isDirectory(diretorio));

        assertTrue(Files.isRegularFile(
                diretorio.resolve("privada.pkcs8")));

        assertTrue(Files.isRegularFile(
                diretorio.resolve("publica.x509")));

        assertNotNull(identidade.getChavePrivada());
        assertNotNull(identidade.getChavePublica());
    }

    @Test
    void reutilizarIdentidadeExistente() throws Exception {

        ReplicaIdentity primeira =
                ReplicaIdentity.carregarOuCriar(
                        "r1", diretorioTemporario);

        ReplicaIdentity segunda =
                ReplicaIdentity.carregarOuCriar(
                        "r1", diretorioTemporario);

        assertArrayEquals(
                primeira.getChavePrivada().getEncoded(),
                segunda.getChavePrivada().getEncoded());

        assertArrayEquals(
                primeira.getChavePublica().getEncoded(),
                segunda.getChavePublica().getEncoded());

        assertEquals(
                primeira.getChavePublicaBase64(),
                segunda.getChavePublicaBase64());
    }

    @Test
    void identidadesDiferentesPossuemChavesDiferentes()
            throws Exception {

        ReplicaIdentity replica1 =
                ReplicaIdentity.carregarOuCriar(
                        "r1", diretorioTemporario);

        ReplicaIdentity replica2 =
                ReplicaIdentity.carregarOuCriar(
                        "r2", diretorioTemporario);

        assertNotEquals(
                replica1.getChavePublicaBase64(),
                replica2.getChavePublicaBase64());
    }

    @Test
    void garantirPermissoesRestritas() throws Exception {

        // E2-04: as permissões POSIX não existem no Windows (NTFS); o teste só faz sentido
        // em Linux/macOS, como a própria ReplicaIdentity.
        org.junit.jupiter.api.Assumptions.assumeTrue(
                java.nio.file.FileSystems.getDefault().supportedFileAttributeViews().contains("posix"),
                "sistema de ficheiros sem permissoes POSIX");

        ReplicaIdentity identidade =
                ReplicaIdentity.carregarOuCriar(
                        "r1", diretorioTemporario);

        Path diretorio = identidade.getDiretorio();

        assertEquals(
                PosixFilePermissions.fromString("rwx------"),
                Files.getPosixFilePermissions(diretorio));

        assertEquals(
                PosixFilePermissions.fromString("rw-------"),
                Files.getPosixFilePermissions(
                        diretorio.resolve("privada.pkcs8")));

        assertEquals(
                PosixFilePermissions.fromString("rw-------"),
                Files.getPosixFilePermissions(
                        diretorio.resolve("publica.x509")));
    }

    @Test
    void rejeitarIdentificadoresInvalidos() {

        String[] identificadores = {
                "",
                " ",
                "../r1",
                "r/1",
                "r;1",
                "r 1",
                null
        };

        for (String id : identificadores) {

            assertThrows(
                    IllegalArgumentException.class,
                    () -> ReplicaIdentity.carregarOuCriar(
                            id, diretorioTemporario));
        }
    }

    @Test
    void rejeitarIdentidadeSemChavePrivada() throws Exception {

        ReplicaIdentity identidade =
                ReplicaIdentity.carregarOuCriar(
                        "r1", diretorioTemporario);

        Files.delete(
                identidade.getDiretorio()
                        .resolve("privada.pkcs8"));

        assertThrows(
                IOException.class,
                () -> ReplicaIdentity.carregarOuCriar(
                        "r1", diretorioTemporario));
    }

    @Test
    void rejeitarIdentidadeSemChavePublica() throws Exception {

        ReplicaIdentity identidade =
                ReplicaIdentity.carregarOuCriar(
                        "r1", diretorioTemporario);

        Files.delete(
                identidade.getDiretorio()
                        .resolve("publica.x509"));

        assertThrows(
                IOException.class,
                () -> ReplicaIdentity.carregarOuCriar(
                        "r1", diretorioTemporario));
    }

    @Test
    void rejeitarParDeChavesIncompativel() throws Exception {

        ReplicaIdentity identidade =
                ReplicaIdentity.carregarOuCriar(
                        "r1", diretorioTemporario);

        KeyPair outroPar = ReplicaCrypto.gerarParChaves();

        Files.write(
                identidade.getDiretorio()
                        .resolve("publica.x509"),
                outroPar.getPublic().getEncoded());

        assertThrows(
                GeneralSecurityException.class,
                () -> ReplicaIdentity.carregarOuCriar(
                        "r1", diretorioTemporario));
    }

    @Test
    void rejeitarChaveCorrompida() throws Exception {

        ReplicaIdentity identidade =
                ReplicaIdentity.carregarOuCriar(
                        "r1", diretorioTemporario);

        Files.write(
                identidade.getDiretorio()
                        .resolve("privada.pkcs8"),
                new byte[]{1, 2, 3, 4});

        assertThrows(
                GeneralSecurityException.class,
                () -> ReplicaIdentity.carregarOuCriar(
                        "r1", diretorioTemporario));
    }

    @Test
    void assinarDesafioComIdentidadePersistida()
            throws Exception {

        ReplicaIdentity.carregarOuCriar(
                "r1", diretorioTemporario);

        ReplicaIdentity identidade =
                ReplicaIdentity.carregarOuCriar(
                        "r1", diretorioTemporario);

        String nonce = ReplicaCrypto.gerarNonce();

        String assinatura = identidade.assinarDesafio(nonce);

        assertTrue(
                ReplicaCrypto.verificar(
                        identidade.getChavePublica(),
                        "r1",
                        nonce,
                        assinatura));

        assertFalse(
                ReplicaCrypto.verificar(
                        identidade.getChavePublica(),
                        "r2",
                        nonce,
                        assinatura));
    }
}