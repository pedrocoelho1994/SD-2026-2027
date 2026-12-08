package tpf;

import java.util.Arrays;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * E2-04 - Falhas injetadas (experiência 8). Ativadas por propriedade, por exemplo
 * {@code -Dtpf.falhas=5} ou {@code -Dtpf.falhas=4,5}. Desligadas por omissão.
 *
 * 1 reserva de espaço desativada · 2 chunkId sobre o texto em claro · 3 ACK antes de gravar
 * (réplica) · 4 reconciliador conta só VIVA · 5 recuperarTudo aceita o primeiro manifesto
 * · 6 nonce fixo a zero
 */
public final class Falhas {

    private static final Set<Integer> ATIVAS = ler(System.getProperty("tpf.falhas", ""));

    private Falhas() {
    }

    public static boolean ativa(int n) {
        return ATIVAS.contains(n);
    }

    static Set<Integer> ler(String valor) {
        if (valor.isBlank()) {
            return Set.of();
        }
        return Arrays.stream(valor.split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .map(Integer::parseInt)
                .collect(Collectors.toUnmodifiableSet());
    }
}
