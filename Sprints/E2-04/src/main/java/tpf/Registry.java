package tpf;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

public class Registry {

    public enum Estado {
        VIVA,
        SUSPEITA,
        MORTA
    }

    public record ReplicaInfo(
            String replicaId,
            long quota,
            long utilizado,
            long reservado,
            long ultimoHeartbeat,
            Estado estado
    ) {

        public long livre() {
            return Math.max(
                    0L,
                    quota - utilizado - reservado
            );
        }
    }

    private final Map<String, ReplicaInfo> replicas =
            new HashMap<>();

    public synchronized void registar(
            String replicaId,
            long quota,
            long utilizado
    ) {

        if (replicaId == null || replicaId.isBlank()) {
            throw new IllegalArgumentException(
                    "Identificador da replica invalido"
            );
        }

        validarCapacidade(quota, utilizado);

        ReplicaInfo anterior = replicas.get(replicaId);

        long reservado = anterior == null
                ? 0L
                : anterior.reservado();

        replicas.put(
                replicaId,
                new ReplicaInfo(
                        replicaId,
                        quota,
                        utilizado,
                        reservado,
                        System.currentTimeMillis(),
                        Estado.VIVA
                )
        );
    }

    public synchronized boolean heartbeat(
            String replicaId,
            long quota,
            long utilizado
    ) {

        if (!replicas.containsKey(replicaId)) {
            return false;
        }

        registar(replicaId, quota, utilizado);

        return true;
    }

    public synchronized void onHeartbeat(
            String replicaId,
            long utilizado,
            long quota
    ) {
        registar(replicaId, quota, utilizado);
    }

    public synchronized Optional<ReplicaInfo> obter(
            String replicaId
    ) {
        return Optional.ofNullable(
                replicas.get(replicaId)
        );
    }

    public synchronized List<ReplicaInfo> listar() {
        return List.copyOf(replicas.values());
    }

    public synchronized List<ReplicaInfo> listarVivas() {

        return replicas.values()
                .stream()
                .filter(r -> r.estado() == Estado.VIVA)
                .toList();
    }

    public synchronized List<ReplicaInfo> listarDisponiveis() {

        return replicas.values()
                .stream()
                .filter(r -> r.estado() != Estado.MORTA)
                .toList();
    }

    public synchronized boolean atualizarEstado(
            String replicaId,
            Estado estado
    ) {

        ReplicaInfo replica = replicas.get(replicaId);

        if (replica == null || estado == null) {
            return false;
        }

        replicas.put(
                replicaId,
                new ReplicaInfo(
                        replica.replicaId(),
                        replica.quota(),
                        replica.utilizado(),
                        replica.reservado(),
                        replica.ultimoHeartbeat(),
                        estado
                )
        );

        return true;
    }

    public synchronized boolean reservar(
            String replicaId,
            long bytes
    ) {

        ReplicaInfo replica = replicas.get(replicaId);

        if (replica == null
                || replica.estado() != Estado.VIVA) {
            return false;
        }

        return reservarInternamente(replica, bytes);
    }

    private boolean reservarInternamente(
            ReplicaInfo replica,
            long bytes
    ) {

        if (bytes <= 0
                || replica.estado() == Estado.MORTA
                || replica.livre() < bytes) {
            return false;
        }

        replicas.put(
                replica.replicaId(),
                new ReplicaInfo(
                        replica.replicaId(),
                        replica.quota(),
                        replica.utilizado(),
                        replica.reservado() + bytes,
                        replica.ultimoHeartbeat(),
                        replica.estado()
                )
        );

        return true;
    }

    public synchronized List<String> reserveAndChoose(
            String chunkId,
            long tamanho,
            int count,
            Set<String> exclude
    ) {

        List<String> escolhidas = Placement.choose(
                chunkId,
                tamanho,
                count,
                listarDisponiveis(),
                exclude
        );

        // E2-04, Falha 1: escolhe mas não reserva. Até ao HB seguinte, o espaço livre visto pela
        // colocação não desconta os chunks já enviados, e o líder promete mais do que a quota.
        if (Falhas.ativa(1)) {
            return List.copyOf(escolhidas);
        }

        List<String> reservadas = new ArrayList<>();

        for (String replicaId : escolhidas) {

            ReplicaInfo replica = replicas.get(replicaId);

            if (replica != null
                    && reservarInternamente(
                            replica,
                            tamanho
                    )) {

                reservadas.add(replicaId);
            }
        }

        return List.copyOf(reservadas);
    }

    public synchronized boolean libertarReserva(
            String replicaId,
            long bytes
    ) {

        ReplicaInfo replica = replicas.get(replicaId);

        if (replica == null
                || bytes <= 0
                || bytes > replica.reservado()) {

            return false;
        }

        replicas.put(
                replicaId,
                new ReplicaInfo(
                        replica.replicaId(),
                        replica.quota(),
                        replica.utilizado(),
                        replica.reservado() - bytes,
                        replica.ultimoHeartbeat(),
                        replica.estado()
                )
        );

        return true;
    }

    public synchronized boolean libertar(
            String replicaId,
            long bytes
    ) {
        return libertarReserva(replicaId, bytes);
    }

    public synchronized boolean confirmarReserva(
            String replicaId,
            long bytes
    ) {

        ReplicaInfo replica = replicas.get(replicaId);

        if (replica == null
                || bytes <= 0
                || bytes > replica.reservado()
                || bytes > replica.quota()
                        - replica.utilizado()) {

            return false;
        }

        replicas.put(
                replicaId,
                new ReplicaInfo(
                        replica.replicaId(),
                        replica.quota(),
                        replica.utilizado() + bytes,
                        replica.reservado() - bytes,
                        replica.ultimoHeartbeat(),
                        replica.estado()
                )
        );

        return true;
    }

    public synchronized boolean remover(
            String replicaId
    ) {
        return replicas.remove(replicaId) != null;
    }

    public synchronized int tamanho() {
        return replicas.size();
    }

    private static void validarCapacidade(
            long quota,
            long utilizado
    ) {

        if (quota < 0
                || utilizado < 0
                || utilizado > quota) {

            throw new IllegalArgumentException(
                    "Capacidade da replica invalida"
            );
        }
    }
}