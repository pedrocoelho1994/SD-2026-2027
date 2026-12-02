
package tpf;

public final class Wire {

    // E2-02 - Configuração dos chunks
    public static final int CHUNK_MAX_BYTES =
            Integer.getInteger("tpf.CHUNK_MAX_BYTES", 65536);

    public static final int PAD_BYTES =
            Integer.getInteger("tpf.PAD_BYTES", 4096);

    public static final long SELAGEM_MS =
            Long.getLong("tpf.SELAGEM_MS", 5000L);

    // E2-03 - Comunicação WebSocket
    public static final int PORTO =
            Integer.getInteger("tpf.porto", 8765);

    // Monitorização das réplicas
    public static final long PERIODO_HB_MS =
            Long.getLong("tpf.PERIODO_HB_MS", 2000L);

    public static final long SUSPEITA_MS =
            Long.getLong("tpf.SUSPEITA_MS", 6000L);

    public static final long MORTA_MS =
            Long.getLong("tpf.MORTA_MS", 10000L);

    // Autenticação das réplicas
    public static final long TOKEN_VALIDADE_MS =
            Long.getLong("tpf.TOKEN_VALIDADE_MS", 600000L);

    // Replicação e durabilidade
    public static final int R =
            Integer.getInteger("tpf.R", 3);

    public static final int W_MIN =
            Integer.getInteger("tpf.W_MIN", 2);

    public static final long ACK_TIMEOUT_MS =
            Long.getLong("tpf.ACK_TIMEOUT_MS", 4000L);

    public static final int MAX_RONDAS =
            Integer.getInteger("tpf.MAX_RONDAS", 3);

    // Colocação dos chunks
    public static final long MARGEM_BYTES =
            Long.getLong("tpf.MARGEM_BYTES", 65536L);

    public static final double ALFA =
            Double.parseDouble(System.getProperty("tpf.ALFA", "1.0"));

    // Reconexão das réplicas
    public static final long BACKOFF_MIN_MS =
            Long.getLong("tpf.BACKOFF_MIN_MS", 1000L);

    public static final long BACKOFF_MAX_MS =
            Long.getLong("tpf.BACKOFF_MAX_MS", 30000L);

    // Tópicos de comunicação
    public static final String TOPICO_LIDER = "tpf-lider";
    public static final String TOPICO_CTL = "tpf-ctl";

    public static String topicoReplica(String id) {
        return "tpf-r-" + id;
    }

    // Número mínimo de confirmações para durabilidade
    public static int minimoConfirmacoes(int r) {
        return Math.max(W_MIN, r / 2 + 1);
    }

    static {
        if (CHUNK_MAX_BYTES <= 0 || PAD_BYTES <= 0 || SELAGEM_MS <= 0) {
            throw new IllegalArgumentException(
                    "Parâmetros de configuração dos chunks inválidos."
            );
        }

        if (PORTO <= 0 || PORTO > 65535
                || PERIODO_HB_MS <= 0
                || SUSPEITA_MS <= PERIODO_HB_MS
                || MORTA_MS <= SUSPEITA_MS
                || TOKEN_VALIDADE_MS <= 0
                || R <= 0
                || W_MIN <= 0
                || W_MIN > R
                || ACK_TIMEOUT_MS <= 0
                || MAX_RONDAS <= 0
                || MARGEM_BYTES < 0
                || !Double.isFinite(ALFA)
                || ALFA < 0
                || BACKOFF_MIN_MS <= 0
                || BACKOFF_MAX_MS < BACKOFF_MIN_MS) {

            throw new IllegalArgumentException(
                    "Parâmetros de configuração E2-03 inválidos."
            );
        }
    }

    private Wire() {
    }
}
