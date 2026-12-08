package tpf;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.ArrayDeque;
import java.util.Base64;
import java.util.Deque;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;

/**
 * E2-04 - Desafios de posse pré-calculados (desafios.txt).
 *
 * Formato de cada linha: chunkId;inicio;comprimento;nonce;esperado
 * (nonce em Base64, esperado = SHA-256(nonce || bytes[inicio, inicio+comprimento[) em hex).
 *
 * O líder calcula-os enquanto ainda tem os bytes (selagem ou FETCH de reparação), por isso
 * consegue verificar a resposta de uma réplica sem voltar a ler o chunk. Cada desafio é usado
 * uma só vez: depois de enviado, sai do ficheiro, e uma réplica não pode guardar só as respostas.
 * Thread-safe: usado pela thread do reconciliador e pela do WebSocket (onInventario).
 */
public final class Desafios {

    public record Desafio(String chunkId, long inicio, int comprimento, byte[] nonce,
            String esperado) {
    }

    private static final int NONCE_BYTES = 16;
    private static final SecureRandom RNG = new SecureRandom();

    private final Path ficheiro;
    private final Map<String, Deque<Desafio>> porChunk = new LinkedHashMap<>();

    /** Em memória (testes). */
    public Desafios() {
        this.ficheiro = null;
    }

    public Desafios(Path ficheiro) throws IOException {
        this.ficheiro = ficheiro.toAbsolutePath();
        Files.createDirectories(this.ficheiro.getParent());
        if (Files.exists(this.ficheiro)) {
            int n = 0;
            for (String linha : Files.readAllLines(this.ficheiro, StandardCharsets.UTF_8)) {
                n++;
                if (linha.isBlank()) {
                    continue;
                }
                try {
                    String[] p = linha.split(";", -1);
                    if (p.length != 5) {
                        throw new IllegalArgumentException("campos");
                    }
                    Desafio d = new Desafio(p[0], Long.parseLong(p[1]), Integer.parseInt(p[2]),
                            Base64.getDecoder().decode(p[3]), p[4]);
                    porChunk.computeIfAbsent(d.chunkId(), k -> new ArrayDeque<>()).add(d);
                } catch (IllegalArgumentException e) {
                    throw new IOException("desafios.txt inválido na linha " + n, e);
                }
            }
        }
    }

    /** Calcula DESAFIOS_POR_CHUNK desafios novos sobre intervalos aleatórios do chunk. */
    public synchronized void gerar(String chunkId, byte[] bytes) {
        if (bytes.length == 0) {
            return;
        }
        Deque<Desafio> fila = porChunk.computeIfAbsent(chunkId, k -> new ArrayDeque<>());
        for (int i = 0; i < Wire.DESAFIOS_POR_CHUNK; i++) {
            fila.add(criar(chunkId, bytes));
        }
        persistir();
    }

    /** Retira (e apaga do ficheiro) um desafio ainda não usado. */
    public synchronized Optional<Desafio> consumir(String chunkId) {
        Deque<Desafio> fila = porChunk.get(chunkId);
        if (fila == null || fila.isEmpty()) {
            return Optional.empty();
        }
        Desafio d = fila.poll();
        if (fila.isEmpty()) {
            porChunk.remove(chunkId);
        }
        persistir();
        return Optional.of(d);
    }

    public synchronized int restantes(String chunkId) {
        Deque<Desafio> fila = porChunk.get(chunkId);
        return fila == null ? 0 : fila.size();
    }

    static Desafio criar(String chunkId, byte[] bytes) {
        int comprimento = Math.min(Wire.DESAFIO_BYTES, bytes.length);
        long inicio = bytes.length == comprimento ? 0 : RNG.nextInt(bytes.length - comprimento + 1);
        byte[] nonce = new byte[NONCE_BYTES];
        RNG.nextBytes(nonce);
        return new Desafio(chunkId, inicio, comprimento, nonce,
                resposta(nonce, bytes, inicio, comprimento));
    }

    /** SHA-256(nonce || bytes[inicio, inicio+comprimento[) em hex - o mesmo que a réplica calcula. */
    static String resposta(byte[] nonce, byte[] bytes, long inicio, int comprimento) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            md.update(nonce);
            md.update(bytes, (int) inicio, comprimento);
            return HexFormat.of().formatHex(md.digest());
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    private void persistir() {
        if (ficheiro == null) {
            return;
        }
        StringBuilder sb = new StringBuilder();
        Base64.Encoder b64 = Base64.getEncoder();
        for (Deque<Desafio> fila : porChunk.values()) {
            for (Desafio d : fila) {
                sb.append(d.chunkId()).append(';').append(d.inicio()).append(';')
                        .append(d.comprimento()).append(';').append(b64.encodeToString(d.nonce()))
                        .append(';').append(d.esperado()).append('\n');
            }
        }
        Catalogo.gravarDuravel(ficheiro, sb.toString().getBytes(StandardCharsets.UTF_8));
    }
}
