package tpf;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Set;

public final class Placement {

    private final Registry registry;

    public Placement(Registry registry) {
        this.registry = Objects.requireNonNull(registry);
    }

    private record Candidato(
            String replicaId,
            double pontuacao
    ) {}

    public static List<String> choose(
            String chunkId,
            long tamanho,
            int count,
            List<Registry.ReplicaInfo> vivas,
            Set<String> exclude
    ) {
        return choose(
                chunkId,
                tamanho,
                count,
                vivas,
                exclude,
                Wire.ALFA,
                Wire.MARGEM_BYTES
        );
    }

    public static List<String> choose(
            String chunkId,
            long tamanho,
            int count,
            List<Registry.ReplicaInfo> vivas,
            Set<String> exclude,
            double alfa,
            long margemBytes
    ) {

        if (chunkId == null || chunkId.isBlank()) {
            throw new IllegalArgumentException(
                    "Identificador do chunk invalido"
            );
        }

        if (tamanho <= 0) {
            throw new IllegalArgumentException(
                    "Tamanho do chunk invalido"
            );
        }

        if (count < 0) {
            throw new IllegalArgumentException(
                    "Numero de replicas invalido"
            );
        }

        if (!Double.isFinite(alfa) || alfa < 0) {
            throw new IllegalArgumentException(
                    "ALFA invalido"
            );
        }

        if (margemBytes < 0) {
            throw new IllegalArgumentException(
                    "Margem invalida"
            );
        }

        Objects.requireNonNull(vivas);
        Objects.requireNonNull(exclude);

        if (count == 0) {
            return List.of();
        }

        List<Candidato> candidatos = new ArrayList<>();

        for (Registry.ReplicaInfo replica : vivas) {

            if (replica.estado() == Registry.Estado.MORTA) {
                continue;
            }

            if (exclude.contains(replica.replicaId())) {
                continue;
            }

            long livre = replica.livre();

            if (livre < tamanho ||
                    livre - tamanho < margemBytes) {
                continue;
            }

            double u = calcularU(
                    chunkId,
                    replica.replicaId()
            );

            double pontuacao =
                    alfa * Math.log(livre)
                    - Math.log(-Math.log(u));

            candidatos.add(
                    new Candidato(
                            replica.replicaId(),
                            pontuacao
                    )
            );
        }

        return candidatos.stream()
                .sorted(
                        Comparator
                                .comparingDouble(
                                        Candidato::pontuacao
                                )
                                .reversed()
                                .thenComparing(
                                        Candidato::replicaId
                                )
                )
                .map(Candidato::replicaId)
                .distinct()
                .limit(count)
                .toList();
    }

    public static double calcularU(
            String chunkId,
            String replicaId
    ) {

        try {
            MessageDigest digest =
                    MessageDigest.getInstance("SHA-256");

            byte[] hash = digest.digest(
                    (chunkId + "|" + replicaId)
                            .getBytes(StandardCharsets.UTF_8)
            );

            long primeiros56Bits = 0;

            for (int i = 0; i < 7; i++) {
                primeiros56Bits =
                        (primeiros56Bits << 8)
                        | (hash[i] & 0xFFL);
            }

            long primeiros53Bits =
                    primeiros56Bits >>> 3;

            double u = (primeiros53Bits + 0.5)
                    / 0x1.0p53;

            return Math.min(u, Math.nextDown(1.0));

        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(
                    "SHA-256 indisponivel",
                    e
            );
        }
    }

    public List<String> selecionarEReservar(
            long bytes,
            int fatorReplicacao
    ) {

        if (bytes <= 0) {
            throw new IllegalArgumentException(
                    "O tamanho do chunk deve ser positivo"
            );
        }

        if (fatorReplicacao <= 0) {
            throw new IllegalArgumentException(
                    "O fator de replicacao deve ser positivo"
            );
        }

        synchronized (registry) {

            List<Registry.ReplicaInfo> candidatas =
                    registry.listarVivas()
                            .stream()
                            .filter(r -> r.livre() >= bytes)
                            .sorted(
                                    Comparator
                                            .comparingLong(
                                                    Registry.ReplicaInfo::livre
                                            )
                                            .reversed()
                                            .thenComparing(
                                                    Registry.ReplicaInfo::replicaId
                                            )
                            )
                            .toList();

            if (candidatas.size() < fatorReplicacao) {
                return List.of();
            }

            List<String> selecionadas = new ArrayList<>();

            for (Registry.ReplicaInfo replica : candidatas) {

                if (registry.reservar(
                        replica.replicaId(),
                        bytes
                )) {
                    selecionadas.add(replica.replicaId());
                }

                if (selecionadas.size() == fatorReplicacao) {
                    return List.copyOf(selecionadas);
                }
            }

            for (String replicaId : selecionadas) {
                registry.libertarReserva(
                        replicaId,
                        bytes
                );
            }

            return List.of();
        }
    }
}