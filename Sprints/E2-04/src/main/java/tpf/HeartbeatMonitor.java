package tpf;

public final class HeartbeatMonitor {

    public enum Estado {
        VIVA,
        SUSPEITA,
        MORTA
    }

    private long ultimoHeartbeat;

    private Estado estado;

    // E2-04 - "tempo de resposta dos últimos heartbeats" (Issue, recuperação parcial):
    // instantes de chegada dos últimos HB, para medir o atraso médio face a PERIODO_HB_MS.
    public static final int HB_HISTORICO = 5;
    private final java.util.ArrayDeque<Long> chegadas = new java.util.ArrayDeque<>();

    public HeartbeatMonitor(long agora) {

        this.ultimoHeartbeat = agora;
        this.estado = Estado.VIVA;
    }

    public synchronized void onHeartbeat(long agora) {

        this.ultimoHeartbeat = agora;
        this.estado = Estado.VIVA;

        // Guardar HB_HISTORICO + 1 chegadas = HB_HISTORICO intervalos.
        chegadas.addLast(agora);
        while (chegadas.size() > HB_HISTORICO + 1) {
            chegadas.removeFirst();
        }
    }

    /**
     * E2-04: atraso médio dos últimos heartbeats = média dos intervalos entre chegadas
     * consecutivas menos PERIODO_HB_MS (mínimo 0). Uma réplica sobrecarregada (CPU, rede,
     * fila de mensagens) envia/entrega os HB mais tarde e o atraso cresce.
     * Usa só instantes medidos pelo próprio líder (não precisa de relógios sincronizados).
     * Limitação: não vê o caminho dos dados (um disco lento não atrasa os HB).
     *
     * @return o atraso em ms, ou -1 se ainda não há dois HB (sem medição)
     */
    public synchronized long atrasoMedioMs() {
        if (chegadas.size() < 2) {
            return -1;
        }
        long media = (chegadas.peekLast() - chegadas.peekFirst()) / (chegadas.size() - 1);
        return Math.max(0L, media - Wire.PERIODO_HB_MS);
    }

    public synchronized Estado atualizarEstado(long agora) {

        long tempoDecorrido = Math.max(
                0L, agora - ultimoHeartbeat);

        if (tempoDecorrido >= Wire.MORTA_MS) {

            estado = Estado.MORTA;

        } else if (tempoDecorrido >= Wire.SUSPEITA_MS) {

            estado = Estado.SUSPEITA;

        } else {

            estado = Estado.VIVA;
        }

        return estado;
    }

    public synchronized Estado getEstado() {

        return estado;
    }

    public synchronized long getUltimoHeartbeat() {

        return ultimoHeartbeat;
    }

    public synchronized long tempoSemHeartbeat(long agora) {

        return Math.max(
                0L, agora - ultimoHeartbeat);
    }

    public synchronized boolean estaViva() {

        return estado == Estado.VIVA;
    }

    public synchronized boolean estaSuspeita() {

        return estado == Estado.SUSPEITA;
    }

    public synchronized boolean estaMorta() {

        return estado == Estado.MORTA;
    }
}