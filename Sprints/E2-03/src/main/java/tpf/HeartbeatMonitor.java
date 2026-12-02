package tpf;

public final class HeartbeatMonitor {

    public enum Estado {
        VIVA,
        SUSPEITA,
        MORTA
    }

    private long ultimoHeartbeat;

    private Estado estado;

    public HeartbeatMonitor(long agora) {

        this.ultimoHeartbeat = agora;
        this.estado = Estado.VIVA;
    }

    public synchronized void onHeartbeat(long agora) {

        this.ultimoHeartbeat = agora;
        this.estado = Estado.VIVA;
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