
package tpf;

import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.PrivateKey;
import java.security.PublicKey;
import java.security.SecureRandom;
import java.security.Signature;
import java.security.spec.PKCS8EncodedKeySpec;
import java.security.spec.X509EncodedKeySpec;
import java.util.Base64;

public final class ReplicaCrypto {

    private static final String ALGORITMO = "Ed25519";
    private static final SecureRandom RANDOM = new SecureRandom();
    private static final int NONCE_BYTES = 32;

    private ReplicaCrypto() {
    }

    // Gerar um par de chaves Ed25519
    public static KeyPair gerarParChaves()
            throws GeneralSecurityException {

        KeyPairGenerator generator =
                KeyPairGenerator.getInstance(ALGORITMO);

        return generator.generateKeyPair();
    }

    // Gerar um desafio aleatório de 32 bytes
    public static String gerarNonce() {

        byte[] nonce = new byte[NONCE_BYTES];
        RANDOM.nextBytes(nonce);

        return Base64.getEncoder().encodeToString(nonce);
    }

    // Construir a mensagem a assinar
    private static byte[] mensagemDesafio(
            String id, String nonceB64) {

        String mensagem =
                "tpf-registo|" + id + "|" + nonceB64;

        return mensagem.getBytes(StandardCharsets.UTF_8);
    }

    // Assinar o desafio com a chave privada da réplica
    public static String assinar(
            PrivateKey chavePrivada,
            String id,
            String nonceB64)
            throws GeneralSecurityException {

        Signature signature =
                Signature.getInstance(ALGORITMO);

        signature.initSign(chavePrivada);
        signature.update(mensagemDesafio(id, nonceB64));

        byte[] assinatura = signature.sign();

        return Base64.getEncoder()
                .encodeToString(assinatura);
    }

    // Validar a assinatura com a chave pública da réplica
    public static boolean verificar(
            PublicKey chavePublica,
            String id,
            String nonceB64,
            String assinaturaB64)
            throws GeneralSecurityException {

        try {
            byte[] assinatura = Base64.getDecoder()
                    .decode(assinaturaB64);

            Signature signature =
                    Signature.getInstance(ALGORITMO);

            signature.initVerify(chavePublica);
            signature.update(mensagemDesafio(id, nonceB64));

            return signature.verify(assinatura);

        } catch (IllegalArgumentException |
                 java.security.SignatureException e) {
            return false;
        }
    }

    // Converter chave pública para Base64 (X.509)
    public static String chavePublicaParaBase64(
            PublicKey chavePublica) {

        return Base64.getEncoder()
                .encodeToString(chavePublica.getEncoded());
    }

    // Reconstruir chave pública a partir de Base64
    public static PublicKey chavePublicaDeBase64(
            String chaveB64)
            throws GeneralSecurityException {

        byte[] bytes = Base64.getDecoder().decode(chaveB64);

        X509EncodedKeySpec spec =
                new X509EncodedKeySpec(bytes);

        return KeyFactory.getInstance(ALGORITMO)
                .generatePublic(spec);
    }

    // Converter chave privada para Base64 (PKCS#8)
    public static String chavePrivadaParaBase64(
            PrivateKey chavePrivada) {

        return Base64.getEncoder()
                .encodeToString(chavePrivada.getEncoded());
    }

    // Reconstruir chave privada a partir de Base64
    public static PrivateKey chavePrivadaDeBase64(
            String chaveB64)
            throws GeneralSecurityException {

        byte[] bytes = Base64.getDecoder().decode(chaveB64);

        PKCS8EncodedKeySpec spec =
                new PKCS8EncodedKeySpec(bytes);

        return KeyFactory.getInstance(ALGORITMO)
                .generatePrivate(spec);
    }
}
