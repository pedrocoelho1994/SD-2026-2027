package tpf;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

public final class Catalogo {

    public enum Estado {
        SELADO,
        DURAVEL
    }

    public record ChunkInfo(
            String chunkId,
            long lsnInicial,
            long lsnFinal,
            long tamanho,
            int fatorReplicacao,
            Set<String> replicasConfirmadas,
            Estado estado
    ) {

        public ChunkInfo {
            replicasConfirmadas =
                    Set.copyOf(replicasConfirmadas);
        }

        public boolean subreplicado() {
            return numeroConfirmacoes() < fatorReplicacao;
        }

        public int numeroConfirmacoes() {
            return replicasConfirmadas.size();
        }
    }

    private static final class Entrada {

        private final String chunkId;
        private final long lsnInicial;
        private final long lsnFinal;
        private final long tamanho;
        private final int fatorReplicacao;

        private final Set<String> replicasConfirmadas =
                new HashSet<>();

        private Entrada(
                String chunkId,
                long lsnInicial,
                long lsnFinal,
                long tamanho,
                int fatorReplicacao
        ) {
            this.chunkId = chunkId;
            this.lsnInicial = lsnInicial;
            this.lsnFinal = lsnFinal;
            this.tamanho = tamanho;
            this.fatorReplicacao = fatorReplicacao;
        }

        private Estado estado() {

            int confirmacoes =
                    replicasConfirmadas.size();

            if (confirmacoes >=
                    Wire.minimoConfirmacoes(fatorReplicacao)) {
                return Estado.DURAVEL;
            }

            return Estado.SELADO;
        }

        private ChunkInfo snapshot() {

            return new ChunkInfo(
                    chunkId,
                    lsnInicial,
                    lsnFinal,
                    tamanho,
                    fatorReplicacao,
                    replicasConfirmadas,
                    estado()
            );
        }
    }

    private final Map<String, Entrada> chunks =
            new HashMap<>();

    private final Path ficheiroCatalogo;

    // Construtor em memória, utilizado pelos testes existentes
    public Catalogo() {
        this.ficheiroCatalogo = null;
    }

    // Construtor com persistência
    public Catalogo(Path ficheiroCatalogo)
            throws IOException {

        if (ficheiroCatalogo == null) {
            throw new IllegalArgumentException(
                    "Caminho do catalogo invalido");
        }

        this.ficheiroCatalogo =
                ficheiroCatalogo.toAbsolutePath();

        Files.createDirectories(
                this.ficheiroCatalogo.getParent());

        carregar();
    }

    public synchronized boolean registar(
            String chunkId,
            long lsnInicial,
            long lsnFinal,
            long tamanho,
            int fatorReplicacao
    ) {

        validarEntrada(
                chunkId,
                lsnInicial,
                lsnFinal,
                tamanho,
                fatorReplicacao
        );

        if (ficheiroCatalogo != null && fatorReplicacao != Wire.R) {
            throw new IllegalArgumentException("Fator deve corresponder a Wire.R");
        }

        if (chunks.containsKey(chunkId)) {
            return false;
        }

        Entrada entrada = new Entrada(
                chunkId,
                lsnInicial,
                lsnFinal,
                tamanho,
                fatorReplicacao
        );

        chunks.put(chunkId, entrada);

        try {
            persistir();
        } catch (UncheckedIOException e) {
            chunks.remove(chunkId);
            throw e;
        }

        return true;
    }

    public synchronized boolean confirmar(
            String chunkId,
            String replicaId
    ) {

        Entrada entrada = chunks.get(chunkId);

        if (entrada == null ||
                !identificadorValido(replicaId)) {

            return false;
        }

        if (!entrada.replicasConfirmadas.add(replicaId)) {
            return false;
        }

        try {
            persistir();
        } catch (UncheckedIOException e) {
            entrada.replicasConfirmadas.remove(replicaId);
            throw e;
        }

        return true;
    }

    public synchronized boolean removerConfirmacao(
            String chunkId,
            String replicaId
    ) {

        Entrada entrada = chunks.get(chunkId);

        if (entrada == null) {
            return false;
        }

        if (!entrada.replicasConfirmadas.remove(replicaId)) {
            return false;
        }

        try {
            persistir();
        } catch (UncheckedIOException e) {
            entrada.replicasConfirmadas.add(replicaId);
            throw e;
        }

        return true;
    }

    public synchronized int removerReplica(
            String replicaId
    ) {

        List<Entrada> alteradas = new ArrayList<>();

        for (Entrada entrada : chunks.values()) {

            if (entrada.replicasConfirmadas.remove(replicaId)) {
                alteradas.add(entrada);
            }
        }

        if (alteradas.isEmpty()) {
            return 0;
        }

        try {
            persistir();
        } catch (UncheckedIOException e) {

            for (Entrada entrada : alteradas) {
                entrada.replicasConfirmadas.add(replicaId);
            }

            throw e;
        }

        return alteradas.size();
    }

    public synchronized Optional<ChunkInfo> obter(
            String chunkId
    ) {

        Entrada entrada = chunks.get(chunkId);

        if (entrada == null) {
            return Optional.empty();
        }

        return Optional.of(entrada.snapshot());
    }

    public synchronized List<ChunkInfo> listar() {

        return chunks.values()
                .stream()
                .map(Entrada::snapshot)
                .toList();
    }

    public synchronized List<ChunkInfo> listarPorEstado(
            Estado estado
    ) {

        return chunks.values()
                .stream()
                .filter(entrada ->
                        entrada.estado() == estado)
                .map(Entrada::snapshot)
                .toList();
    }

    public synchronized List<ChunkInfo> listarIncompletos() {

        return chunks.values()
                .stream()
                .filter(entrada ->
                        entrada.replicasConfirmadas.size() < entrada.fatorReplicacao)
                .map(Entrada::snapshot)
                .toList();
    }

    public synchronized List<ChunkInfo> procurarPorLsn(
            long de,
            long ate
    ) {

        if (de <= 0 || ate < de) {

            throw new IllegalArgumentException(
                    "Intervalo de LSN invalido");
        }

        return chunks.values()
                .stream()
                .filter(entrada ->
                        entrada.lsnInicial <= ate &&
                        entrada.lsnFinal >= de)
                .sorted((a, b) ->
                        Long.compare(
                                a.lsnInicial,
                                b.lsnInicial))
                .map(Entrada::snapshot)
                .toList();
    }

    public synchronized boolean existe(
            String chunkId
    ) {
        return chunks.containsKey(chunkId);
    }

    public synchronized int tamanho() {
        return chunks.size();
    }

    public synchronized long contarPorEstado(
            Estado estado
    ) {

        return chunks.values()
                .stream()
                .filter(entrada ->
                        entrada.estado() == estado)
                .count();
    }

    // Validação dos metadados
    private static void validarEntrada(
            String chunkId,
            long lsnInicial,
            long lsnFinal,
            long tamanho,
            int fatorReplicacao
    ) {

        if (!identificadorValido(chunkId)) {

            throw new IllegalArgumentException(
                    "Identificador do chunk invalido");
        }

        if (lsnInicial <= 0 ||
                lsnFinal < lsnInicial) {

            throw new IllegalArgumentException(
                    "Intervalo de LSN invalido");
        }

        if (tamanho <= 0) {

            throw new IllegalArgumentException(
                    "Tamanho do chunk invalido");
        }

        if (fatorReplicacao < Wire.W_MIN) {

            throw new IllegalArgumentException(
                    "Fator de replicacao invalido");
        }
    }

    private static boolean identificadorValido(String valor) {
        return valor != null && !valor.isBlank()
                && !valor.contains(";") && !valor.contains(",")
                && !valor.contains("\n") && !valor.contains("\r");
    }

    public synchronized boolean adicionar(String chunkId, long lsnDe,
            long lsnAte, long tamanho) {
        return registar(chunkId, lsnDe, lsnAte, tamanho, Wire.R);
    }

    public synchronized Set<String> copias(String chunkId) {
        return obter(chunkId).map(ChunkInfo::replicasConfirmadas)
                .orElse(Set.of());
    }

    public synchronized void gravarAtomico() {
        persistir();
    }

    // Carregar o catálogo existente
    private void carregar() throws IOException {

        if (!Files.exists(ficheiroCatalogo)) {
            return;
        }

        List<String> linhas = Files.readAllLines(
                ficheiroCatalogo,
                StandardCharsets.UTF_8
        );

        int numeroLinha = 0;

        for (String linha : linhas) {

            numeroLinha++;

            if (linha.isBlank()) {
                continue;
            }

            try {

                String[] partes = linha.split(";", -1);

                if (partes.length != 6) {

                    throw new IllegalArgumentException(
                            "Formato de catalogo invalido");
                }

                String chunkId = partes[0];

                long lsnInicial =
                        Long.parseLong(partes[1]);

                long lsnFinal =
                        Long.parseLong(partes[2]);

                long tamanho =
                        Long.parseLong(partes[3]);

                int fatorReplicacao =
                        Wire.R;

                validarEntrada(
                        chunkId,
                        lsnInicial,
                        lsnFinal,
                        tamanho,
                        fatorReplicacao
                );

                Entrada entrada = new Entrada(
                        chunkId,
                        lsnInicial,
                        lsnFinal,
                        tamanho,
                        fatorReplicacao
                );

                if (!partes[4].isEmpty()) {

                    String[] replicas =
                            partes[4].split(",", -1);

                    for (String replica : replicas) {

                        String replicaId =
                                replica;

                        if (!identificadorValido(replicaId)) {

                            throw new IllegalArgumentException(
                                    "Replica invalida");
                        }

                        entrada.replicasConfirmadas.add(
                                replicaId);
                    }
                }

                if (Estado.valueOf(partes[5]) != entrada.estado()) {
                    throw new IllegalArgumentException("Estado inconsistente");
                }

                if (chunks.putIfAbsent(
                        chunkId, entrada) != null) {

                    throw new IllegalArgumentException(
                            "Chunk duplicado no catalogo");
                }

            } catch (IllegalArgumentException e) {

                throw new IOException(
                        "Catalogo invalido na linha " +
                                numeroLinha,
                        e
                );
            }
        }
    }

    // Guardar automaticamente após cada alteração
    private void persistir() {

        if (ficheiroCatalogo == null) {
            return;
        }

        Path temporario = null;

        try {

            List<String> linhas = new ArrayList<>();

            List<Entrada> ordenadas = chunks.values()
                    .stream()
                    .sorted((a, b) ->
                            a.chunkId.compareTo(b.chunkId))
                    .toList();

            for (Entrada entrada : ordenadas) {

                String replicas = String.join(
                        ",",
                        entrada.replicasConfirmadas
                                .stream()
                                .sorted()
                                .toList()
                );

                String linha =
                        entrada.chunkId + ";" +
                        entrada.lsnInicial + ";" +
                        entrada.lsnFinal + ";" +
                        entrada.tamanho + ";" +
                        replicas + ";" +
                        entrada.estado();

                linhas.add(linha);
            }

            temporario = Files.createTempFile(
                    ficheiroCatalogo.getParent(),
                    "catalogo-",
                    ".tmp"
            );

            Files.write(
                    temporario,
                    linhas,
                    StandardCharsets.UTF_8
            );

            Files.move(
                    temporario,
                    ficheiroCatalogo,
                    StandardCopyOption.REPLACE_EXISTING,
                    StandardCopyOption.ATOMIC_MOVE
            );

        } catch (IOException e) {

            throw new UncheckedIOException(
                    "Erro ao persistir o catalogo",
                    e
            );

        } finally {

            if (temporario != null) {

                try {
                    Files.deleteIfExists(temporario);
                } catch (IOException ignored) {
                    // Limpeza do ficheiro temporário
                }
            }
        }
    }}
