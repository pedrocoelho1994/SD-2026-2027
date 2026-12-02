
package tpf;

import org.junit.jupiter.api.Test;

import java.security.KeyPair;
import java.security.PrivateKey;
import java.security.PublicKey;
import java.util.Base64;

import static org.junit.jupiter.api.Assertions.*;

class ReplicaCryptoTest {

    @Test
    void assinaturaValida() throws Exception {

        KeyPair chaves = ReplicaCrypto.gerarParChaves();
        String nonce = ReplicaCrypto.gerarNonce();

        String assinatura = ReplicaCrypto.assinar(
                chaves.getPrivate(), "r1", nonce);

        assertTrue(ReplicaCrypto.verificar(
                chaves.getPublic(), "r1", nonce, assinatura));
    }

    @Test
    void assinaturaComOutraChave() throws Exception {

        KeyPair chaves1 = ReplicaCrypto.gerarParChaves();
        KeyPair chaves2 = ReplicaCrypto.gerarParChaves();

        String nonce = ReplicaCrypto.gerarNonce();

        String assinatura = ReplicaCrypto.assinar(
                chaves1.getPrivate(), "r1", nonce);

        assertFalse(ReplicaCrypto.verificar(
                chaves2.getPublic(), "r1", nonce, assinatura));
    }

    @Test
    void identificadorAlterado() throws Exception {

        KeyPair chaves = ReplicaCrypto.gerarParChaves();
        String nonce = ReplicaCrypto.gerarNonce();

        String assinatura = ReplicaCrypto.assinar(
                chaves.getPrivate(), "r1", nonce);

        assertFalse(ReplicaCrypto.verificar(
                chaves.getPublic(), "r2", nonce, assinatura));
    }

    @Test
    void nonceAlterado() throws Exception {

        KeyPair chaves = ReplicaCrypto.gerarParChaves();

        String nonce1 = ReplicaCrypto.gerarNonce();
        String nonce2 = ReplicaCrypto.gerarNonce();

        String assinatura = ReplicaCrypto.assinar(
                chaves.getPrivate(), "r1", nonce1);

        assertFalse(ReplicaCrypto.verificar(
                chaves.getPublic(), "r1", nonce2, assinatura));
    }

    @Test
    void assinaturaAdulterada() throws Exception {

        KeyPair chaves = ReplicaCrypto.gerarParChaves();
        String nonce = ReplicaCrypto.gerarNonce();

        String assinatura = ReplicaCrypto.assinar(
                chaves.getPrivate(), "r1", nonce);

        byte[] bytes = Base64.getDecoder().decode(assinatura);

        bytes[0] ^= 1;

        String assinaturaAdulterada =
                Base64.getEncoder().encodeToString(bytes);

        assertFalse(ReplicaCrypto.verificar(
                chaves.getPublic(),
                "r1",
                nonce,
                assinaturaAdulterada));
    }

    @Test
    void conversaoChavesBase64() throws Exception {

        KeyPair chaves = ReplicaCrypto.gerarParChaves();

        String publicaB64 = ReplicaCrypto.chavePublicaParaBase64(
                chaves.getPublic());

        String privadaB64 = ReplicaCrypto.chavePrivadaParaBase64(
                chaves.getPrivate());

        PublicKey publica =
                ReplicaCrypto.chavePublicaDeBase64(publicaB64);

        PrivateKey privada =
                ReplicaCrypto.chavePrivadaDeBase64(privadaB64);

        assertArrayEquals(
                chaves.getPublic().getEncoded(),
                publica.getEncoded());

        assertArrayEquals(
                chaves.getPrivate().getEncoded(),
                privada.getEncoded());

        String nonce = ReplicaCrypto.gerarNonce();

        String assinatura =
                ReplicaCrypto.assinar(privada, "r1", nonce);

        assertTrue(ReplicaCrypto.verificar(
                publica, "r1", nonce, assinatura));
    }

    @Test
    void geracaoNonces() {

        String nonce1 = ReplicaCrypto.gerarNonce();
        String nonce2 = ReplicaCrypto.gerarNonce();

        assertEquals(
                32, Base64.getDecoder().decode(nonce1).length);

        assertEquals(
                32, Base64.getDecoder().decode(nonce2).length);

        assertNotEquals(nonce1, nonce2);
    }
}
