package tpf;

import java.io.IOException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.stream.Stream;

/**
 * E2-04 - Verificação do arquivo a partir dos ficheiros (não abre ligações nem usa a master key).
 *
 * <pre>
 * ArquivoCheck &lt;pastaLider&gt; &lt;pastaReplica&gt;... [falhas.txt] [--referencia &lt;eventos-lider-antes.txt&gt;]
 * </pre>
 *
 * Regras dos argumentos: o primeiro é a pasta do líder; os restantes que forem DIRETÓRIOS são
 * pastas de réplicas (dados-&lt;id&gt;); um FICHEIRO é o falhas.txt (linhas &lt;replica&gt;;&lt;instante&gt;,
 * instante ISO-8601 ou epoch em ms). --referencia pode aparecer em qualquer posição; se o ficheiro
 * não existir, o comando termina com erro.
 *
 * A referência é uma cópia do eventos-lider.txt do líder antigo, feita DEPOIS de ele morrer e
 * ANTES de apagar o disco. É um instrumento do experimentador: o sistema nunca a lê. Tem os
 * eventos REGISTO (cada LSN aceite, escritos depois do fsync e antes da resposta ao cliente),
 * SELADO (chunk e intervalo de LSN) e DURAVEL.
 */
public final class ArquivoCheck {

    record Evento(Instant instante, String tipo, String detalhe) {
    }

    record ChunkCat(String chunkId, long lsnDe, long lsnAte, Set<String> replicas, String estado) {
    }

    record Argumentos(Path lider, List<Path> replicas, Path falhas, Path referencia, boolean cabecalhos) {
    }

    private final Argumentos a;
    private final PrintStream out;

    ArquivoCheck(Argumentos a, PrintStream out) {
        this.a = a;
        this.out = out;
    }

    public static void main(String[] args) {
        try {
            Argumentos a = lerArgumentos(args);
            new ArquivoCheck(a, System.out).executar();
        } catch (IllegalArgumentException e) {
            System.err.println("ERRO: " + e.getMessage());
            System.err.println("Utilizacao: ArquivoCheck <pastaLider> <pastaReplica>... [falhas.txt]"
                    + " [--referencia <eventos-lider-antes.txt>] [--cabecalhos]");
            System.exit(2);
        } catch (IOException e) {
            System.err.println("ERRO de leitura: " + e.getMessage());
            System.exit(1);
        }
    }

    static Argumentos lerArgumentos(String[] args) {
        Path referencia = null;
        boolean cabecalhos = false;
        List<String> posicionais = new ArrayList<>();
        for (int i = 0; i < args.length; i++) {
            if (args[i].equals("--cabecalhos")) {
                cabecalhos = true;     // decisão do Tiago: verificação de nonces só a pedido
            } else if (args[i].equals("--referencia")) {
                if (i + 1 >= args.length) {
                    throw new IllegalArgumentException("--referencia sem ficheiro");
                }
                referencia = Path.of(args[++i]);
                if (!Files.isRegularFile(referencia)) {
                    throw new IllegalArgumentException("ficheiro de referencia nao existe: " + referencia);
                }
            } else {
                posicionais.add(args[i]);
            }
        }
        if (posicionais.size() < 2) {
            throw new IllegalArgumentException("faltam a pasta do lider e pelo menos uma pasta de replica");
        }
        Path lider = Path.of(posicionais.get(0));
        if (!Files.isDirectory(lider)) {
            throw new IllegalArgumentException("pasta do lider nao existe: " + lider);
        }
        List<Path> replicas = new ArrayList<>();
        Path falhas = null;
        for (String s : posicionais.subList(1, posicionais.size())) {
            Path p = Path.of(s);
            if (Files.isDirectory(p)) {
                replicas.add(p);
            } else if (Files.isRegularFile(p)) {
                if (falhas != null) {
                    throw new IllegalArgumentException("mais do que um ficheiro de falhas: " + falhas + ", " + p);
                }
                falhas = p;
            } else {
                throw new IllegalArgumentException("nao existe: " + p);
            }
        }
        if (replicas.isEmpty()) {
            throw new IllegalArgumentException("nenhuma pasta de replica");
        }
        return new Argumentos(lider, List.copyOf(replicas), falhas, referencia, cabecalhos);
    }

    void executar() throws IOException {
        out.println("=== ArquivoCheck ===");
        out.println("Lider: " + a.lider().toAbsolutePath());
        out.println("Replicas: " + a.replicas().stream().map(ArquivoCheck::idReplica).toList());
        out.println("Referencia: " + (a.referencia() == null ? "(nenhuma)" : a.referencia()));
        out.println();
        durabilidade();
        Map<String, ChunkCat> catalogo = lerCatalogo();
        replicacao(catalogo);
        ocupacao();
        reparacoes();
        zeroKnowledge();
        integridade();
    }

    // ------------------------------------------------------------------
    // 1. Durabilidade
    // ------------------------------------------------------------------

    void durabilidade() throws IOException {
        out.println("1. DURABILIDADE");
        TreeSet<Long> presentes = new TreeSet<>();
        Map<Long, Instant> instanteRegisto = new HashMap<>();   // lsn -> instante do registo
        for (String linha : linhas(a.lider().resolve("registos.log"))) {
            if (!linha.isBlank()) {
                String[] p = linha.split(";", 3);
                long lsn = Long.parseLong(p[0].trim());
                presentes.add(lsn);
                instanteRegisto.put(lsn, Instant.parse(p[1].trim()));
            }
        }
        out.println("   registos.log final: " + presentes.size() + " registos"
                + (presentes.isEmpty() ? "" : " (LSN " + presentes.first() + "-" + presentes.last() + ")"));

        if (a.referencia() == null) {
            TreeSet<Long> buracos = new TreeSet<>();
            if (!presentes.isEmpty()) {
                for (long l = 1; l <= presentes.last(); l++) {
                    if (!presentes.contains(l)) buracos.add(l);
                }
            }
            out.println("   Sem referencia: so se detetam buracos ate ao ultimo LSN presente.");
            out.println("   Buracos (nunca selados ou selados sem DURAVEL, indeterminado): "
                    + buracos.size() + " " + intervalos(buracos));
            out.println("   LSN posteriores a " + (presentes.isEmpty() ? 0 : presentes.last())
                    + ": indeterminados (so a referencia os conhece)");
            out.println();
            return;
        }

        TreeSet<Long> aceites = new TreeSet<>();
        Map<Long, Instant> instanteAceite = new HashMap<>();     // lsn -> instante do REGISTO
        Map<String, long[]> selados = new HashMap<>();
        Set<String> duraveis = new HashSet<>();
        for (Evento e : lerEventos(a.referencia())) {
            switch (e.tipo()) {
                case "REGISTO" -> {
                    long lsn = Long.parseLong(campo(e.detalhe(), "lsn"));
                    aceites.add(lsn);
                    instanteAceite.put(lsn, e.instante());
                }
                case "SELADO" -> {
                    String[] lsn = campo(e.detalhe(), "lsn").split("-");
                    selados.put(campo(e.detalhe(), "chunkId"),
                            new long[] {Long.parseLong(lsn[0]), Long.parseLong(lsn[1])});
                }
                case "DURAVEL" -> duraveis.add(e.detalhe().trim());
                default -> { }
            }
        }
        // LSN reutilizado: a Issue manda o líder novo retomar a numeração depois do último LSN
        // recuperado, por isso um LSN aceite pelo líder antigo e perdido pode ser dado a outro
        // registo. Deteta-se pelo instante: o registo original é criado antes do seu evento
        // REGISTO (fsync -> evento), e o novo é posterior.
        TreeSet<Long> nuncaSelados = new TreeSet<>(), seladosSemDuravel = new TreeSet<>(),
                duraveisPerdidos = new TreeSet<>(), reutilizados = new TreeSet<>();
        for (long lsn : aceites) {
            if (presentes.contains(lsn)) {
                if (!instanteRegisto.get(lsn).isAfter(instanteAceite.get(lsn))) continue;
                reutilizados.add(lsn);
            }
            String chunk = null;
            for (var s : selados.entrySet()) {
                if (lsn >= s.getValue()[0] && lsn <= s.getValue()[1]) {
                    chunk = s.getKey();
                    break;
                }
            }
            if (chunk == null) nuncaSelados.add(lsn);
            else if (!duraveis.contains(chunk)) seladosSemDuravel.add(lsn);
            else duraveisPerdidos.add(lsn);
        }
        TreeSet<Long> posteriores = new TreeSet<>(reutilizados);
        for (long l : presentes) if (!aceites.contains(l)) posteriores.add(l);

        out.println("   Aceites na referencia: " + aceites.size()
                + (aceites.isEmpty() ? "" : " (LSN " + aceites.first() + "-" + aceites.last() + ")"));
        out.println("   Em falta: " + (nuncaSelados.size() + seladosSemDuravel.size() + duraveisPerdidos.size()));
        out.println("     nunca selados:        " + nuncaSelados.size() + " " + intervalos(nuncaSelados));
        out.println("     selados sem DURAVEL:  " + seladosSemDuravel.size() + " " + intervalos(seladosSemDuravel));
        out.println("   Registos DURAVEIS perdidos: " + duraveisPerdidos.size() + " " + intervalos(duraveisPerdidos)
                + (duraveisPerdidos.isEmpty() ? "" : "   <-- VIOLACAO"));
        if (!reutilizados.isEmpty()) {
            out.println("   LSN reutilizados pelo lider novo (outro registo com o mesmo LSN): "
                    + reutilizados.size() + " " + intervalos(reutilizados));
        }
        if (!posteriores.isEmpty()) {
            out.println("   Presentes mas nao na referencia (posteriores a recuperacao): "
                    + posteriores.size() + " " + intervalos(posteriores));
        }
        out.println();
    }

    // ------------------------------------------------------------------
    // 2. Replicação final
    // ------------------------------------------------------------------

    Map<String, ChunkCat> lerCatalogo() throws IOException {
        Map<String, ChunkCat> cat = new LinkedHashMap<>();
        for (String linha : linhas(a.lider().resolve("catalogo.txt"))) {
            if (linha.isBlank() || linha.startsWith(Catalogo.CABECALHO_MAGIC + ";")) continue;
            String[] p = linha.split(";", -1);
            if (p.length != 6) continue;
            Set<String> reps = p[4].isEmpty() ? Set.of() : new TreeSet<>(List.of(p[4].split(",")));
            cat.put(p[0], new ChunkCat(p[0], Long.parseLong(p[1]), Long.parseLong(p[2]), reps, p[5]));
        }
        return cat;
    }

    int fatorR() throws IOException {
        for (String linha : linhas(a.lider().resolve("catalogo.txt"))) {
            if (linha.startsWith(Catalogo.CABECALHO_MAGIC + ";")) {
                return Integer.parseInt(linha.split(";")[3]);
            }
        }
        return Wire.R;
    }

    void replicacao(Map<String, ChunkCat> catalogo) throws IOException {
        out.println("2. REPLICACAO FINAL");
        int r = fatorR();
        Map<String, Set<String>> reais = new TreeMap<>();      // chunk -> réplicas com cópia válida
        Map<String, Set<String>> corrompidas = new TreeMap<>();
        for (Path rep : a.replicas()) {
            String id = idReplica(rep);
            for (Path f : chunksDe(rep)) {
                String chunk = f.getFileName().toString().replace(".bin", "");
                boolean valido = sha256(Files.readAllBytes(f)).equals(chunk)
                        && Files.isRegularFile(rep.resolve(chunk + ".hdr"));
                (valido ? reais : corrompidas).computeIfAbsent(chunk, k -> new TreeSet<>()).add(id);
            }
        }
        int menos = 0, exato = 0, mais = 0, divergentes = 0;
        List<ChunkCat> ordenados = new ArrayList<>(catalogo.values());
        ordenados.sort((x, y) -> Long.compare(x.lsnDe(), y.lsnDe()));
        for (ChunkCat c : ordenados) {
            Set<String> real = reais.getOrDefault(c.chunkId(), Set.of());
            int n = real.size();
            if (n < r) menos++; else if (n == r) exato++; else mais++;
            boolean igual = real.equals(c.replicas());
            if (!igual) divergentes++;
            out.println("   " + c.chunkId().substring(0, 12) + " LSN " + c.lsnDe() + "-" + c.lsnAte()
                    + " catalogo=" + c.replicas() + " real=" + real
                    + (corrompidas.containsKey(c.chunkId()) ? " corrompida=" + corrompidas.get(c.chunkId()) : "")
                    + (igual ? "" : "  <-- difere"));
        }
        Set<String> orfaos = new TreeSet<>(reais.keySet());
        orfaos.removeAll(catalogo.keySet());
        for (String o : orfaos) {
            out.println("   " + o.substring(0, 12) + " (desconhecido do catalogo) em " + reais.get(o));
        }
        out.println("   R=" + r + " | chunks com <R=" + menos + " | =R=" + exato + " | >R=" + mais
                + " | catalogo diferente da realidade=" + divergentes + " | orfaos=" + orfaos.size());
        out.println();
    }

    // ------------------------------------------------------------------
    // 3. Ocupação
    // ------------------------------------------------------------------

    void ocupacao() throws IOException {
        out.println("3. OCUPACAO");
        List<Double> percentagens = new ArrayList<>();
        for (Path rep : a.replicas()) {
            String id = idReplica(rep);
            long usados = 0;
            for (Path f : chunksDe(rep)) usados += Files.size(f);
            long quota = quotaDe(rep, id);
            if (quota > 0) {
                double pct = 100.0 * usados / quota;
                percentagens.add(pct);
                out.printf(java.util.Locale.ROOT, "   %s: %d / %d B (%.2f%%)%n", id, usados, quota, pct);
            } else {
                out.printf(java.util.Locale.ROOT, "   %s: %d B (quota desconhecida: sem ARRANQUE em eventos-%s.txt)%n", id, usados, id);
            }
        }
        if (!percentagens.isEmpty()) {
            double media = percentagens.stream().mapToDouble(d -> d).average().orElse(0);
            double var = percentagens.stream().mapToDouble(d -> (d - media) * (d - media)).average().orElse(0);
            out.printf(java.util.Locale.ROOT, "   media=%.2f%% | desvio-padrao=%.2f pontos percentuais%n", media, Math.sqrt(var));
        }
        sobreposicaoDeQuotas();
        out.println();
    }

    /**
     * Decisão do Tiago (Falha 1): a réplica recusa um STORE acima da quota, por isso os ficheiros
     * nunca a ultrapassam. O que se mede é o que o LÍDER prometeu: ao longo dos eventos, por
     * réplica, bytes confirmados (ACK, menos REMOVIDO/DELETE) mais STORE ainda sem ACK (que
     * expiram ao fim de ACK_TIMEOUT_MS). Se o pico passar a quota, houve sobreposição. Conta-se
     * também os STORE recusados por quota (eventos QUOTA da réplica).
     */
    void sobreposicaoDeQuotas() throws IOException {
        Map<String, Long> tamanhos = tamanhosDosChunks();
        Map<String, Long> usados = new HashMap<>();
        Map<String, Map<String, Instant>> emEspera = new HashMap<>();   // replica -> chunk -> STORE
        Map<String, Map<String, Long>> guardados = new HashMap<>();     // replica -> chunk -> bytes
        Map<String, Long> pico = new TreeMap<>();
        for (Evento e : eventosLider()) {
            String[] p = e.detalhe().split(" ");
            switch (e.tipo()) {
                case "STORE" -> {                                    // <chunk> -> <replica>
                    if (p.length < 3) continue;
                    String rep = p[2];
                    Map<String, Instant> espera = emEspera.computeIfAbsent(rep, k -> new HashMap<>());
                    espera.values().removeIf(t -> t.plusMillis(Wire.ACK_TIMEOUT_MS).isBefore(e.instante()));
                    espera.put(p[0], e.instante());
                    long prometido = usados.getOrDefault(rep, 0L);
                    for (String c : espera.keySet()) prometido += tamanhos.getOrDefault(c, 0L);
                    pico.merge(rep, prometido, Math::max);
                }
                case "ACK" -> {                                      // <chunk> <replica>
                    if (p.length < 2) continue;
                    Map<String, Instant> espera = emEspera.get(p[1]);
                    if (espera != null && espera.remove(p[0]) != null
                            && guardados.computeIfAbsent(p[1], k -> new HashMap<>())
                                    .putIfAbsent(p[0], tamanhos.getOrDefault(p[0], 0L)) == null) {
                        usados.merge(p[1], tamanhos.getOrDefault(p[0], 0L), Long::sum);
                    }
                }
                case "REMOVIDO", "DELETE" -> {                       // <chunk> <replica>[ ...]
                    if (p.length < 2) continue;
                    Long b = guardados.getOrDefault(p[1], new HashMap<>()).remove(p[0]);
                    if (b != null) usados.merge(p[1], -b, Long::sum);
                }
                default -> { }
            }
        }
        for (Path rep : a.replicas()) {
            String id = idReplica(rep);
            long quota = quotaDe(rep, id);
            long recusados = lerEventos(rep.toAbsolutePath().normalize().getParent()
                    .resolve("eventos-" + id + ".txt")).stream().filter(e -> e.tipo().equals("QUOTA")).count();
            long p = pico.getOrDefault(id, 0L);
            boolean excede = quota > 0 && p > quota;
            out.printf(java.util.Locale.ROOT, "   %s: pico prometido pelo lider %d B%s | STORE recusados por quota: %d%s%n",
                    id, p, quota > 0 ? String.format(java.util.Locale.ROOT, " (%.1f%% da quota)", 100.0 * p / quota) : "",
                    recusados, excede || recusados > 0 ? "   <-- SOBREPOSICAO DE QUOTAS" : "");
        }
    }

    /** Tamanho do .bin de cada chunk: catalogo.txt; senão o SELADO (texto em claro + tag de 16 bytes). */
    private Map<String, Long> tamanhosDosChunks() throws IOException {
        Map<String, Long> t = new HashMap<>();
        for (Evento e : eventosLider()) {
            if (e.tipo().equals("SELADO")) {
                try {
                    t.put(campo(e.detalhe(), "chunkId"), Long.parseLong(campo(e.detalhe(), "tamanho")) + 16);
                } catch (RuntimeException ignorada) {
                    // SELADO noutro formato
                }
            }
        }
        for (String linha : linhas(a.lider().resolve("catalogo.txt"))) {
            String[] p = linha.split(";", -1);
            if (p.length == 6 && !linha.startsWith(Catalogo.CABECALHO_MAGIC + ";")) {
                t.put(p[0], Long.parseLong(p[3]));
            }
        }
        return t;
    }

    // ------------------------------------------------------------------
    // 4. Reparações
    // ------------------------------------------------------------------

    void reparacoes() throws IOException {
        out.println("4. REPARACOES");
        if (a.falhas() == null) {
            out.println("   (sem falhas.txt)");
            out.println();
            return;
        }
        List<Evento> eventos = eventosLider();
        List<String[]> falhas = new ArrayList<>();
        for (String linha : linhas(a.falhas())) {
            if (linha.isBlank() || linha.startsWith("#")) continue;
            falhas.add(linha.split(";", 2));
        }
        falhas.sort((x, y) -> instante(x[1].trim()).compareTo(instante(y[1].trim())));
        for (int i = 0; i < falhas.size(); i++) {
            String rep = falhas.get(i)[0].trim();
            Instant t0 = instante(falhas.get(i)[1].trim());
            Instant fim = i + 1 < falhas.size() ? instante(falhas.get(i + 1)[1].trim()) : Instant.MAX;
            Instant morta = null, primeira = null, ultimoAck = null;
            Set<String> pares = new HashSet<>(), chunks = new TreeSet<>();
            for (Evento e : eventos) {
                if (e.instante().isBefore(t0) || !e.instante().isBefore(fim)) continue;
                if (morta == null && e.tipo().equals("ESTADO") && e.detalhe().startsWith(rep + " ")
                        && e.detalhe().endsWith("MORTA")) {
                    morta = e.instante();
                }
                if (morta != null && e.tipo().equals("REPARACAO")) {
                    String[] p = e.detalhe().split(";");
                    if (primeira == null) primeira = e.instante();
                    chunks.add(p[0]);
                    pares.add(p[0] + " " + p[2]);
                }
                if (e.tipo().equals("ACK") && pares.contains(e.detalhe().trim())) {
                    ultimoAck = e.instante();
                }
            }
            out.println("   Falha de " + rep + " em " + t0 + ":");
            out.println("     MORTA:              " + rel(t0, morta));
            out.println("     primeira REPARACAO: " + rel(t0, primeira));
            out.println("     ultimo ACK:         " + rel(t0, ultimoAck));
            out.println("     chunks reparados:   " + chunks.size());
        }
        out.println();
    }

    // ------------------------------------------------------------------
    // 5. Zero-knowledge
    // ------------------------------------------------------------------

    void zeroKnowledge() throws IOException {
        out.println("5. ZERO-KNOWLEDGE");
        // Todas as janelas de 9 caracteres (texto com mais de 8) dos campos dos registos.
        Set<String> janelas = new HashSet<>();
        for (String linha : linhas(a.lider().resolve("registos.log"))) {
            String[] p = linha.split(";", 5);
            if (p.length < 5) continue;
            String texto = new String(Base64.getDecoder().decode(p[4].trim()), StandardCharsets.UTF_8);
            for (String campo : List.of(p[2], p[3], texto)) {
                // Comparação em bytes (UTF-8 lido como ISO-8859-1: um carácter por byte).
                String bytes = new String(campo.getBytes(StandardCharsets.UTF_8), StandardCharsets.ISO_8859_1);
                for (int i = 0; i + 9 <= bytes.length(); i++) janelas.add(bytes.substring(i, i + 9));
            }
        }
        int ficheiros = 0, ocorrencias = 0;
        for (Path rep : a.replicas()) {
            List<Path> todos;
            try (Stream<Path> s = Files.walk(rep)) {
                todos = s.filter(Files::isRegularFile).toList();
            }
            for (Path f : todos) {
                ficheiros++;
                String conteudo = new String(Files.readAllBytes(f), StandardCharsets.ISO_8859_1);
                for (int i = 0; i + 9 <= conteudo.length(); i++) {
                    if (janelas.contains(conteudo.substring(i, i + 9))) {
                        ocorrencias++;
                        if (ocorrencias <= 5) {
                            out.println("   TEXTO EM CLARO em " + f + " (byte " + i + ")");
                        }
                        break;      // um por ficheiro chega para o assinalar
                    }
                }
            }
        }
        out.println("   " + ficheiros + " ficheiros verificados; " + janelas.size()
                + " sequencias de 9 caracteres dos registos; ficheiros com texto em claro: " + ocorrencias);
        out.println();
    }

    // ------------------------------------------------------------------
    // 6. Integridade
    // ------------------------------------------------------------------

    void integridade() throws IOException {
        out.println("6. INTEGRIDADE");
        // [INTEGRIDADE, POSSE_FALHOU, COPIA_PERDIDA]. COPIA_PERDIDA explica para onde foram
        // cópias retiradas do catálogo porque o INVENTARIO da réplica já não as tinha.
        Map<String, int[]> porReplica = new TreeMap<>();
        for (Evento e : eventosLider()) {
            String rep;
            int i;
            switch (e.tipo()) {
                case "INTEGRIDADE", "POSSE_FALHOU" -> {      // <chunk>;<replica>[ motivo]
                    i = e.tipo().equals("INTEGRIDADE") ? 0 : 1;
                    String[] p = e.detalhe().split(";", 2);
                    rep = p.length > 1 ? p[1].split(" ")[0] : "?";
                }
                case "COPIA_PERDIDA" -> {                    // <chunk> <replica>
                    i = 2;
                    String[] p = e.detalhe().split(" ");
                    rep = p.length > 1 ? p[1] : "?";
                }
                default -> { continue; }
            }
            porReplica.computeIfAbsent(rep, k -> new int[3])[i]++;
        }
        if (porReplica.isEmpty()) {
            out.println("   nenhum evento INTEGRIDADE, POSSE_FALHOU ou COPIA_PERDIDA");
        }
        porReplica.forEach((rep, n) -> out.println("   " + rep + ": INTEGRIDADE=" + n[0] + " POSSE_FALHOU=" + n[1]
                + " COPIA_PERDIDA=" + n[2]));
        cabecalhosENomes();
        out.println();
    }

    /**
     * Falhas 2 e 6, a partir dos ficheiros: .bin cujo nome não é o SHA-256 do conteúdo (Falha 2:
     * chunkId sobre o texto em claro) e, só com --cabecalhos, nonces repetidos entre chunks
     * diferentes nos .hdr (Falha 6: nonce fixo). Inclui selados/ do líder, porque com a Falha 2 as réplicas recusam
     * tudo e não ficam com ficheiros.
     */
    void cabecalhosENomes() throws IOException {
        List<Path> pastas = new ArrayList<>(a.replicas());
        Path selados = a.lider().resolve("selados");
        if (Files.isDirectory(selados)) pastas.add(selados);
        Map<String, Set<String>> porNonce = new TreeMap<>();      // nonce -> chunks
        int nomesErrados = 0;
        for (Path pasta : pastas) {
            for (Path bin : chunksDe(pasta)) {
                String chunk = bin.getFileName().toString().replace(".bin", "");
                if (!sha256(Files.readAllBytes(bin)).equals(chunk)) nomesErrados++;
                Path hdr = pasta.resolve(chunk + ".hdr");
                if (!Files.isRegularFile(hdr)) continue;
                String[] h = Files.readString(hdr, StandardCharsets.UTF_8).trim().split(";", -1);
                if (h.length == 3) porNonce.computeIfAbsent(h[2], k -> new TreeSet<>()).add(chunk);
            }
        }
        long repetidos = porNonce.values().stream().filter(s -> s.size() > 1).count();
        int maior = porNonce.values().stream().mapToInt(Set::size).max().orElse(0);
        out.println("   ficheiros .bin cujo nome nao e o SHA-256 do conteudo (replicas e selados/): " + nomesErrados
                + (nomesErrados > 0 ? "   <-- chunkId nao corresponde ao texto cifrado" : ""));
        if (!a.cabecalhos()) {
            return;     // as 6 secções especificadas não olham para os .hdr (ver --cabecalhos)
        }
        out.println("   nonces partilhados por chunks diferentes: " + repetidos
                + (repetidos > 0 ? " (o mais repetido em " + maior + " chunks)   <-- NONCE REPETIDO" : ""));
    }

    // ------------------------------------------------------------------
    // Auxiliares
    // ------------------------------------------------------------------

    /** Eventos do líder: referência (líder antigo) + eventos-lider.txt atual, por ordem temporal. */
    private List<Evento> eventosLider() throws IOException {
        List<Evento> todos = new ArrayList<>();
        if (a.referencia() != null) todos.addAll(lerEventos(a.referencia()));
        todos.addAll(lerEventos(a.lider().resolve("eventos-lider.txt")));
        todos.sort((x, y) -> x.instante().compareTo(y.instante()));
        return todos;
    }

    static List<Evento> lerEventos(Path f) throws IOException {
        List<Evento> r = new ArrayList<>();
        for (String linha : linhas(f)) {
            String[] p = linha.split(";", 3);
            if (p.length < 3) continue;
            try {
                r.add(new Evento(Instant.parse(p[0]), p[1], p[2]));
            } catch (RuntimeException ignorada) {
                // linha que não é um evento
            }
        }
        return r;
    }

    private static List<String> linhas(Path f) throws IOException {
        return Files.exists(f) ? Files.readAllLines(f, StandardCharsets.UTF_8) : List.of();
    }

    /** Valor de "chave=valor" num detalhe separado por espaços. */
    private static String campo(String detalhe, String chave) {
        for (String parte : detalhe.split(" ")) {
            if (parte.startsWith(chave + "=")) return parte.substring(chave.length() + 1);
        }
        throw new IllegalArgumentException("campo " + chave + " em falta: " + detalhe);
    }

    static String idReplica(Path pasta) {
        String nome = pasta.toAbsolutePath().normalize().getFileName().toString();
        return nome.startsWith("dados-") ? nome.substring(6) : nome;
    }

    private static List<Path> chunksDe(Path pasta) throws IOException {
        try (Stream<Path> s = Files.list(pasta)) {
            return s.filter(p -> p.getFileName().toString().matches("[a-f0-9]{64}\\.bin")).sorted().toList();
        }
    }

    /** Quota do último ARRANQUE em eventos-<id>.txt (na pasta acima de dados-<id>), ou -1. */
    private static long quotaDe(Path pasta, String id) throws IOException {
        Path pai = pasta.toAbsolutePath().normalize().getParent();
        long quota = -1;
        for (Evento e : lerEventos(pai.resolve("eventos-" + id + ".txt"))) {
            if (e.tipo().equals("ARRANQUE")) quota = Long.parseLong(campo(e.detalhe(), "quota"));
        }
        return quota;
    }

    private static Instant instante(String s) {
        return s.matches("\\d+") ? Instant.ofEpochMilli(Long.parseLong(s)) : Instant.parse(s);
    }

    private static String rel(Instant t0, Instant t) {
        return t == null ? "-" : String.format(java.util.Locale.ROOT, "+%.1f s (%s)", (t.toEpochMilli() - t0.toEpochMilli()) / 1000.0, t);
    }

    static String intervalos(TreeSet<Long> lsns) {
        if (lsns.isEmpty()) return "";
        StringBuilder sb = new StringBuilder("[");
        Long ini = null, ant = null;
        for (long l : lsns) {
            if (ini == null) { ini = l; ant = l; continue; }
            if (l == ant + 1) { ant = l; continue; }
            sb.append(ini.equals(ant) ? ini : ini + "-" + ant).append(", ");
            ini = l; ant = l;
        }
        sb.append(ini.equals(ant) ? ini : ini + "-" + ant).append("]");
        return sb.toString();
    }

    private static String sha256(byte[] dados) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(dados));
        } catch (java.security.NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
