package tpf;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.GeneralSecurityException;
import java.security.KeyFactory;
import java.security.KeyPair;
import java.security.PrivateKey;
import java.security.PublicKey;
import java.security.spec.PKCS8EncodedKeySpec;
import java.security.spec.X509EncodedKeySpec;

public final class ReplicaIdentity {

    private static final String ALGORITMO = "Ed25519";

    private static final String FICHEIRO_PRIVADA = "privada.pkcs8";
    private static final String FICHEIRO_PUBLICA = "publica.x509";

    // E2-04: as permissões POSIX só existem em Linux/macOS. No Windows (NTFS) a pasta do
    // utilizador já é privada por ACL; sem esta verificação a réplica nem arrancava.
    private static final boolean POSIX = java.nio.file.FileSystems.getDefault()
            .supportedFileAttributeViews().contains("posix");

    private final String id;
    private final Path diretorio;
    private final KeyPair chaves;

    private ReplicaIdentity(
            String id,
            Path diretorio,
            KeyPair chaves) {

        this.id = id;
        this.diretorio = diretorio;
        this.chaves = chaves;
    }

    public static ReplicaIdentity carregarOuCriar(String id)
            throws IOException, GeneralSecurityException {

        return carregarOuCriar(id, Path.of("."));
    }

    public static ReplicaIdentity carregarOuCriar(
            String id,
            Path diretorioBase)
            throws IOException, GeneralSecurityException {

        if (id == null || !id.matches("[a-zA-Z0-9_-]+")) {
            throw new IllegalArgumentException(
                    "Identificador de replica invalido.");
        }

        Path diretorio = diretorioBase.resolve("dados-" + id);

        if (POSIX) {
            Files.createDirectories(
                    diretorio,
                    PosixFilePermissions.asFileAttribute(
                            PosixFilePermissions.fromString("rwx------")));

            Files.setPosixFilePermissions(
                    diretorio,
                    PosixFilePermissions.fromString("rwx------"));
        } else {
            Files.createDirectories(diretorio);
        }

        Path ficheiroPrivada = diretorio.resolve(FICHEIRO_PRIVADA);
        Path ficheiroPublica = diretorio.resolve(FICHEIRO_PUBLICA);

        boolean existePrivada = Files.exists(ficheiroPrivada);
        boolean existePublica = Files.exists(ficheiroPublica);

        KeyPair chaves;

        if (existePrivada && existePublica) {

            if (POSIX) {
                Files.setPosixFilePermissions(
                        ficheiroPrivada,
                        PosixFilePermissions.fromString("rw-------"));

                Files.setPosixFilePermissions(
                        ficheiroPublica,
                        PosixFilePermissions.fromString("rw-------"));
            }

            chaves = carregarChaves(
                    ficheiroPrivada,
                    ficheiroPublica);

            System.out.println(
                    "Identidade existente carregada: " + id);

        } else if (!existePrivada && !existePublica) {

            chaves = ReplicaCrypto.gerarParChaves();

            gravarChaveAtomica(
                    ficheiroPrivada,
                    chaves.getPrivate().getEncoded());

            gravarChaveAtomica(
                    ficheiroPublica,
                    chaves.getPublic().getEncoded());

            System.out.println(
                    "Nova identidade Ed25519 criada: " + id);

        } else {

            throw new IOException(
                    "Identidade incompleta da replica " + id
                            + ". Existe apenas um dos ficheiros de chaves.");
        }

        validarParChaves(id, chaves);

        return new ReplicaIdentity(id, diretorio, chaves);
    }

    private static KeyPair carregarChaves(
            Path ficheiroPrivada,
            Path ficheiroPublica)
            throws IOException, GeneralSecurityException {

        byte[] privadaBytes = Files.readAllBytes(ficheiroPrivada);
        byte[] publicaBytes = Files.readAllBytes(ficheiroPublica);

        KeyFactory factory = KeyFactory.getInstance(ALGORITMO);

        PrivateKey privada = factory.generatePrivate(
                new PKCS8EncodedKeySpec(privadaBytes));

        PublicKey publica = factory.generatePublic(
                new X509EncodedKeySpec(publicaBytes));

        return new KeyPair(publica, privada);
    }

    private static void gravarChaveAtomica(
            Path destino,
            byte[] conteudo)
            throws IOException {

        Path temporario = POSIX
                ? Files.createTempFile(
                        destino.getParent(),
                        "chave-",
                        ".tmp",
                        PosixFilePermissions.asFileAttribute(
                                PosixFilePermissions.fromString("rw-------")))
                : Files.createTempFile(destino.getParent(), "chave-", ".tmp");

        try {

            Files.write(temporario, conteudo);

            try (var canal = java.nio.channels.FileChannel.open(
                    temporario,
                    java.nio.file.StandardOpenOption.WRITE)) {

                canal.force(true);
            }

            Files.move(
                    temporario,
                    destino,
                    StandardCopyOption.ATOMIC_MOVE);

        } finally {

            Files.deleteIfExists(temporario);
        }
    }

    private static void validarParChaves(
            String id,
            KeyPair chaves)
            throws GeneralSecurityException {

        String nonce = ReplicaCrypto.gerarNonce();

        String assinatura = ReplicaCrypto.assinar(
                chaves.getPrivate(),
                id,
                nonce);

        boolean valido = ReplicaCrypto.verificar(
                chaves.getPublic(),
                id,
                nonce,
                assinatura);

        if (!valido) {
            throw new GeneralSecurityException(
                    "As chaves Ed25519 nao pertencem ao mesmo par.");
        }
    }

    public String getId() {
        return id;
    }

    public Path getDiretorio() {
        return diretorio;
    }

    public PrivateKey getChavePrivada() {
        return chaves.getPrivate();
    }

    public PublicKey getChavePublica() {
        return chaves.getPublic();
    }

    public String getChavePublicaBase64() {
        return ReplicaCrypto.chavePublicaParaBase64(
                chaves.getPublic());
    }

    public String assinarDesafio(String nonceB64)
            throws GeneralSecurityException {

        return ReplicaCrypto.assinar(
                chaves.getPrivate(),
                id,
                nonceB64);
    }
}