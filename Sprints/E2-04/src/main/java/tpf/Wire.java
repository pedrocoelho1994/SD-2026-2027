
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

    // E2-04 - Manutenção da replicação, manifesto e recuperação
    public static final long RECONCILIACAO_MS =
            Long.getLong("tpf.reconciliacao", 5000L);

    // Definido pelo grupo (justificação no README).
    public static final long MANIFESTO_MS =
            Long.getLong("tpf.manifesto", 30000L);

    public static final long ESPERA_MANIFESTO_MS =
            Long.getLong("tpf.esperaManifesto", 10000L);

    public static final int REPARACOES_POR_RONDA =
            Integer.getInteger("tpf.reparacoes", 20);

    // E2-04 (decisão do Tiago): um INVENTARIO sem uma cópia confirmada há menos do que isto
    // não a retira do catálogo (corrida com um ACK recente). Uma ronda do reconciliador.
    public static final long COPIA_RECENTE_MS =
            Long.getLong("tpf.copiaRecente", 5000L);

    public static final int DESAFIOS_POR_CHUNK = 8;

    public static final int DESAFIO_BYTES = 1024;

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

        if (RECONCILIACAO_MS <= 0
                || MANIFESTO_MS <= 0
                || ESPERA_MANIFESTO_MS <= 0
                || REPARACOES_POR_RONDA <= 0) {
            throw new IllegalArgumentException(
                    "Parâmetros de configuração E2-04 inválidos."
            );
        }
    }

    // =====================================================================
    // E2-04 - Mensagens novas (texto, campos separados por ';', bytes em Base64)
    // Cada mensagem tem encode() e decode(String). O decode lança
    // IllegalArgumentException se o formato for inválido.
    // =====================================================================

    /** Valor de <pedido> usado no INVENTARIO enviado espontaneamente após a ligação. */
    public static final String PEDIDO_ESPONTANEO = "-";

    private static final java.util.Base64.Encoder B64E = java.util.Base64.getEncoder();
    private static final java.util.Base64.Decoder B64D = java.util.Base64.getDecoder();

    private static String b64(byte[] b) {
        return B64E.encodeToString(b);
    }

    private static byte[] unb64(String s) {
        return B64D.decode(s);
    }

    /** Parte a mensagem e valida o tipo e o número de campos. */
    private static String[] campos(String msg, String tipo, int n) {
        if (msg == null) {
            throw new IllegalArgumentException("Mensagem nula");
        }
        String[] p = msg.split(";", -1);
        if (p.length != n || !p[0].equals(tipo)) {
            throw new IllegalArgumentException(
                    "Mensagem " + tipo + " inválida: " + msg);
        }
        return p;
    }

    /** Tipo da mensagem (primeiro campo), ou "" se vazia. */
    public static String tipo(String msg) {
        if (msg == null || msg.isEmpty()) {
            return "";
        }
        int i = msg.indexOf(';');
        return i < 0 ? msg : msg.substring(0, i);
    }

    /** FETCH;<pedido>;<chunkId> (líder → tpf-r-<id>) */
    public record Fetch(String pedido, String chunkId) {
        public String encode() {
            return "FETCH;" + pedido + ";" + chunkId;
        }

        public static Fetch decode(String msg) {
            String[] p = campos(msg, "FETCH", 3);
            return new Fetch(p[1], p[2]);
        }
    }

    /** DATA;<replica>;<pedido>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados> (réplica → tpf-lider) */
    public record Data(String replica, String pedido, String chunkId,
                       int versaoChave, byte[] salt, byte[] nonce, byte[] dados) {
        public String encode() {
            return "DATA;" + replica + ";" + pedido + ";" + chunkId + ";"
                    + versaoChave + ";" + b64(salt) + ";" + b64(nonce) + ";" + b64(dados);
        }

        public static Data decode(String msg) {
            String[] p = campos(msg, "DATA", 8);
            return new Data(p[1], p[2], p[3], Integer.parseInt(p[4]),
                    unb64(p[5]), unb64(p[6]), unb64(p[7]));
        }
    }

    /** DELETE;<chunkId> (líder → tpf-r-<id>) */
    public record Delete(String chunkId) {
        public String encode() {
            return "DELETE;" + chunkId;
        }

        public static Delete decode(String msg) {
            String[] p = campos(msg, "DELETE", 2);
            return new Delete(p[1]);
        }
    }

    /** MANIFESTO;<versao>;<chunkId>;<versaoChave>;<salt>;<nonce>;<dados> (nos dois sentidos) */
    public record Manifesto(long versao, String chunkId, int versaoChave,
                            byte[] salt, byte[] nonce, byte[] dados) {
        public String encode() {
            return "MANIFESTO;" + versao + ";" + chunkId + ";" + versaoChave + ";"
                    + b64(salt) + ";" + b64(nonce) + ";" + b64(dados);
        }

        public static Manifesto decode(String msg) {
            String[] p = campos(msg, "MANIFESTO", 7);
            return new Manifesto(Long.parseLong(p[1]), p[2], Integer.parseInt(p[3]),
                    unb64(p[4]), unb64(p[5]), unb64(p[6]));
        }
    }

    /** MANIFESTO?;<pedido> (líder → tpf-ctl) */
    public record PedidoManifesto(String pedido) {
        public String encode() {
            return "MANIFESTO?;" + pedido;
        }

        public static PedidoManifesto decode(String msg) {
            String[] p = campos(msg, "MANIFESTO?", 2);
            return new PedidoManifesto(p[1]);
        }
    }

    /** INVENTARIO?;<pedido> (líder → tpf-r-<id> ou tpf-ctl) */
    public record PedidoInventario(String pedido) {
        public String encode() {
            return "INVENTARIO?;" + pedido;
        }

        public static PedidoInventario decode(String msg) {
            String[] p = campos(msg, "INVENTARIO?", 2);
            return new PedidoInventario(p[1]);
        }
    }

    /** INVENTARIO;<replica>;<pedido>;<n>;<chunkId>,<chunkId>,... (réplica → tpf-lider) */
    public record Inventario(String replica, String pedido, java.util.List<String> chunkIds) {
        public Inventario {
            chunkIds = java.util.List.copyOf(chunkIds);
        }

        public String encode() {
            return "INVENTARIO;" + replica + ";" + pedido + ";" + chunkIds.size() + ";"
                    + String.join(",", chunkIds);
        }

        public static Inventario decode(String msg) {
            String[] p = campos(msg, "INVENTARIO", 5);
            int n = Integer.parseInt(p[3]);
            java.util.List<String> ids = p[4].isEmpty()
                    ? java.util.List.of()
                    : java.util.Arrays.asList(p[4].split(","));
            if (ids.size() != n) {
                throw new IllegalArgumentException(
                        "INVENTARIO com n=" + n + " mas " + ids.size() + " ids");
            }
            return new Inventario(p[1], p[2], ids);
        }
    }

    /** POSSE?;<pedido>;<chunkId>;<inicio>;<comprimento>;<nonce> (líder → tpf-r-<id>) */
    public record PedidoPosse(String pedido, String chunkId, long inicio,
                              int comprimento, byte[] nonce) {
        public String encode() {
            return "POSSE?;" + pedido + ";" + chunkId + ";" + inicio + ";"
                    + comprimento + ";" + b64(nonce);
        }

        public static PedidoPosse decode(String msg) {
            String[] p = campos(msg, "POSSE?", 6);
            return new PedidoPosse(p[1], p[2], Long.parseLong(p[3]),
                    Integer.parseInt(p[4]), unb64(p[5]));
        }
    }

    /** POSSE;<replica>;<pedido>;<sha256(nonce || bytes)> em hexadecimal (réplica → tpf-lider) */
    public record Posse(String replica, String pedido, String sha256) {
        public String encode() {
            return "POSSE;" + replica + ";" + pedido + ";" + sha256;
        }

        public static Posse decode(String msg) {
            String[] p = campos(msg, "POSSE", 4);
            return new Posse(p[1], p[2], p[3]);
        }
    }

    private Wire() {
    }
}
