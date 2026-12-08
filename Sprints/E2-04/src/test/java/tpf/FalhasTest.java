package tpf;

import static org.junit.jupiter.api.Assertions.*;

import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** E2-04: efeito de cada falha injetada que está no líder (1, 2 e 6; as 4 e 5 nos testes do Reconciler e da Recovery). */
class FalhasTest {

    private static final byte[] MK = new byte[32];

    @AfterEach
    void desligar() {
        Falhas.definirParaTeste();
    }

    @Test
    void semFalha1OEspacoReservadoImpedeSegundaEscolha() {
        Registry registry = new Registry();
        registry.registar("A", 200_000, 0);
        assertEquals(List.of("A"), registry.reserveAndChoose("a".repeat(64), 100_000, 1, Set.of()));
        assertEquals(List.of(), registry.reserveAndChoose("b".repeat(64), 100_000, 1, Set.of()));
        assertEquals(100_000, registry.obter("A").orElseThrow().reservado());
    }

    @Test
    void falha1PrometeMaisDoQueAQuota() {
        Falhas.definirParaTeste(1);
        Registry registry = new Registry();
        registry.registar("A", 200_000, 0);
        assertEquals(List.of("A"), registry.reserveAndChoose("a".repeat(64), 100_000, 1, Set.of()));
        assertEquals(List.of("A"), registry.reserveAndChoose("b".repeat(64), 100_000, 1, Set.of()));
        assertEquals(List.of("A"), registry.reserveAndChoose("c".repeat(64), 100_000, 1, Set.of()));
        assertEquals(0, registry.obter("A").orElseThrow().reservado());   // 300 000 prometidos, 0 reservados
    }

    @Test
    void falha2ChunkIdEOHashDoTextoEmClaroENaoAbre() throws Exception {
        Falhas.definirParaTeste(2);
        byte[] claro = new byte[4096];
        claro[0] = 1;
        Sealed s = ChunkCrypto.seal(claro, MK);
        assertEquals(sha256(claro), s.chunkId());
        assertNotEquals(sha256(s.ciphertext()), s.chunkId());
        // Quem tiver um palpite do texto confirma-o pelo nome do ficheiro, sem a chave.
        assertEquals(sha256(claro.clone()), s.chunkId());
        // O hash deixa de bater com o texto cifrado: a réplica recusa o STORE e o líder não abre.
        assertThrows(SecurityException.class, () -> ChunkCrypto.open(s, MK));
    }

    @Test
    void falha6NonceFixoAZeroMasOSaltContinuaAleatorio() throws Exception {
        Falhas.definirParaTeste(6);
        byte[] claro = new byte[4096];
        Sealed s1 = ChunkCrypto.seal(claro, MK);
        Sealed s2 = ChunkCrypto.seal(claro, MK);
        assertArrayEquals(new byte[12], s1.nonce());
        assertArrayEquals(s1.nonce(), s2.nonce());
        assertFalse(java.util.Arrays.equals(s1.salt(), s2.salt()));
        // Como a DEK é derivada com um salt novo por chunk, o mesmo nonce não repete o par
        // (chave, nonce): os textos cifrados diferem e ambos abrem.
        assertFalse(java.util.Arrays.equals(s1.ciphertext(), s2.ciphertext()));
        assertArrayEquals(claro, ChunkCrypto.open(s1, MK));
        assertArrayEquals(claro, ChunkCrypto.open(s2, MK));
    }

    @Test
    void semFalha6NoncesAleatorios() throws Exception {
        Sealed s1 = ChunkCrypto.seal(new byte[4096], MK);
        Sealed s2 = ChunkCrypto.seal(new byte[4096], MK);
        assertFalse(java.util.Arrays.equals(s1.nonce(), s2.nonce()));
    }

    private static String sha256(byte[] b) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(b));
    }
}
