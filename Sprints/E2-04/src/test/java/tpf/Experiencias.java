package tpf;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.File;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.PrintStream;
import java.io.PrintWriter;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

/**
 * E2-04 - Experiências 11(a)–11(f) e falhas injetadas 1–6 (Épico 2, secções 4.4 e 4.5), de forma
 * automática e repetível (decisão do Tiago). O líder corre num processo próprio (LiderLocal), para
 * poder ser terminado com destroyForcibly (= kill -9); as réplicas são o jar do tpf-replica.
 *
 * Cada experiência escreve em ensaios-saida/exp-<nome>/: as pastas do líder e das réplicas, o
 * falhas.txt, a saída dos processos, medidas.txt (valores para as tabelas 12 e 13 do README) e
 * arquivocheck.txt.
 *
 *   mvn test-compile exec:java -Dexec.classpathScope=test -Dexec.mainClass=tpf.Experiencias -Dexec.args=c
 *
 * Nomes: a, b0, b1, b2, c, d, e, e-variante, f, suspeita, falha1, falha1-base, falha2, falha3, falha4, falha5, falha6.
 * Antes, compilar a réplica: (cd tpf-replica && mvn -q package -DskipTests).
 */
public final class Experiencias {

    static final int PORTO = Integer.getInteger("tpf.porto", 18765);
    static final long KB = 1024, MB = 1024 * 1024;
    static final long INICIO = System.currentTimeMillis();

    static Path base;
    static String cpLider;
    static Path jarReplica;
    static Path script;
    static PrintWriter medidas;

    private Experiencias() {
    }

    public static void main(String[] args) throws Exception {
        String nome = args.length > 0 ? args[0] : "c";
        Path raiz = Path.of("").toAbsolutePath();
        base = raiz.resolve("ensaios-saida").resolve("exp-" + nome);
        jarReplica = raiz.resolve("tpf-replica/target/tpf-replica-1.0-SNAPSHOT.jar");
        script = raiz.resolve("suspender.ps1");
        if (!Files.isRegularFile(jarReplica)) {
            throw new IllegalStateException("falta o jar da replica: (cd tpf-replica && mvn -q package -DskipTests)");
        }
        cpLider = classpathDoProjeto();
        apagarPasta(base);
        Files.createDirectories(base.resolve("replicas"));
        medidas = new PrintWriter(Files.newBufferedWriter(base.resolve("medidas.txt"), StandardCharsets.UTF_8), true);
        medida("experiencia", nome);
        medida("inicio", Instant.now());
        int codigo = 0;
        try {
            switch (nome) {
                case "a" -> expA();
                case "b0" -> expB(0);
                case "b1" -> expB(1);
                case "b2" -> expB(2);
                case "c" -> expC();
                case "d" -> expD();
                case "e" -> expE(false, false);
                case "e-variante" -> expE(true, false);
                case "f" -> expF();
                case "suspeita" -> expSuspeita(false);
                case "falha1" -> falha1(true);
                case "falha1-base" -> falha1(false);
                case "falha2" -> falha2();
                case "falha3" -> falha3();
                case "falha4" -> expSuspeita(true);
                case "falha5" -> expE(true, true);
                case "falha6" -> falha6();
                default -> throw new IllegalArgumentException("experiencia desconhecida: " + nome);
            }
        } catch (Exception e) {
            log("ERRO: " + e);
            e.printStackTrace();
            codigo = 1;
        } finally {
            Processos.terminarTodos();
            medida("fim", Instant.now());
            log("FIM " + nome + " -> " + base);
        }
        System.exit(codigo);
    }

    // ==================================================================
    // 11(a) Figura 4 (Épico): 90 registos em 15 s, falha de A, reparação, mais 5 registos e o
    // líder termina ANTES de SELAGEM_MS; líder novo só com master.key e replicas.txt, A regressa.
    // ==================================================================

    static void expA() throws Exception {
        Lider lider = Lider.arrancar();
        List<Replica> reps = replicas(lider, Map.of("A", 10 * MB, "B", 10 * MB, "C", 10 * MB, "D", 10 * MB));
        esperarVivas(lider, 4);
        lider.rajada(90, 166);                                   // 90 registos em ~15 s
        lider.esperarRajada(60_000);
        esperar("90 registos DURAVEL com R copias e manifesto", 60_000,
                () -> lider.estado().estavel() && contar(lider, "MANIFESTO") > 0);
        Replica a = reps.get(0);
        a.matar(true);
        esperar("A MORTA", 30_000, () -> "MORTA".equals(lider.estado().estados().get("A")));
        esperar("reparacao concluida", 60_000, () -> lider.estado().estavel());
        lider.rajada(5, 0);
        lider.esperarRajada(10_000);
        lider.matar();                                           // antes de SELAGEM_MS (5 s)
        log("lider terminado (kill -9) logo a seguir aos 5 registos");
        Path ref = guardarReferencia(lider.pasta);
        apagarDiscoDoLider(lider.pasta);

        Lider novo = Lider.arrancar();
        medida("fase do lider novo", novo.fase());
        a.arrancar(novo);                                        // A regressa com o manifesto antigo
        esperar("recuperacao total terminada", 180_000, () -> novo.fase().equals("NORMAL"));
        esperar("excesso removido e R copias", 90_000, () -> novo.estado().estavel());
        mostrarEventos(novo.pasta, "RECUPERACAO", "MANIFESTO-ESCOLHIDO", "MANIFESTO-IGNORADO", "RECUPERADO",
                "REGRESSO", "EXCESSO", "REMOVIDO", "DELETE", "DELETE-ADIADO", "ERRO");
        medida("LSN do registo seguinte", novo.registar("depois da recuperacao"));
        medirDuravel(ref);
        novo.sair();
        arquivoCheck(novo.pasta, reps, ref);
    }

    // ==================================================================
    // 11(b) Colocação: /rajada 400 50 até ao primeiro SUBREPLICADO, ocupação a cada 10 s.
    // Quotas na proporção 8:2:4:6 (como no ensaio de colocação da E2-03).
    // ==================================================================

    static void expB(int alfa) throws Exception {
        Lider lider = Lider.arrancar("-Dtpf.ALFA=" + alfa);
        List<Replica> reps = replicas(lider, quotasColocacao());
        esperarVivas(lider, 4);
        medida("alfa", alfa);
        PrintWriter csv = new PrintWriter(Files.newBufferedWriter(base.resolve("ocupacao.csv")), true);
        csv.println("segundos;A;B;C;D");
        long t0 = System.currentTimeMillis();
        long proximaAmostra = t0;
        int rajadas = 0;
        int marca = lider.marca();
        lider.rajada(400, 50);
        while (contar(lider, "SUBREPLICADO") == 0) {
            if (System.currentTimeMillis() >= proximaAmostra) {
                amostraOcupacao(lider, csv, t0);
                proximaAmostra += 10_000;
            }
            if (lider.procurar("RAJADA-FIM", marca) != null) {
                if (++rajadas >= 25) throw new IllegalStateException("25 rajadas sem SUBREPLICADO");
                marca = lider.marca();
                lider.rajada(400, 50);
            }
            Thread.sleep(200);
        }
        Instant sub = primeiro(lider.pasta, "SUBREPLICADO");
        log("primeiro SUBREPLICADO em " + sub);
        amostraOcupacao(lider, csv, t0);
        csv.close();
        Estado e = lider.estado();
        long volume = 0;
        for (long[] u : e.ocupacao().values()) volume += u[0];
        medida("rajadas de 400 completas antes do SUBREPLICADO", rajadas);
        medida("volume guardado ate ao 1.o SUBREPLICADO (MB, soma das replicas)", String.format(Locale.ROOT, "%.3f", volume / (double) MB));
        medida("desvio-padrao da ocupacao relativa (pp)", String.format(Locale.ROOT, "%.2f", desvioPadrao(e)));
        e.ocupacao().forEach((id, u) -> medida("ocupacao " + id, u[0] + "/" + u[1] + " B ("
                + String.format(Locale.ROOT, "%.1f%%", 100.0 * u[0] / u[1]) + ")"));
        medirDuravel(null);
        lider.sair();
        arquivoCheck(lider.pasta, reps, null);
    }

    static Map<String, Long> quotasColocacao() {
        return Map.of("A", 1024 * KB, "B", 256 * KB, "C", 512 * KB, "D", 768 * KB);
    }

    // ==================================================================
    // 11(c) Falha de réplica durante /rajada 300 100, 3 vezes (A, B, C); regresso 60 s depois de R.
    // ==================================================================

    static void expC() throws Exception {
        Lider lider = Lider.arrancar();
        List<Replica> reps = replicas(lider, Map.of("A", 10 * MB, "B", 10 * MB, "C", 10 * MB, "D", 10 * MB));
        esperarVivas(lider, 4);
        int i = 0;
        for (Replica vitima : reps.subList(0, 3)) {
            i++;
            int marca = lider.marca();
            lider.rajada(300, 100);
            Thread.sleep(10_000);                                // a meio da rajada
            Instant falha = vitima.matar(true);
            int minimo = Integer.MAX_VALUE;
            long fim = System.currentTimeMillis() + 120_000;
            boolean reposto = false;
            while (System.currentTimeMillis() < fim) {
                minimo = Math.min(minimo, minCopias(lider.pasta, Set.of(vitima.id)));
                Estado e = lider.estado();
                if ("MORTA".equals(e.estados().get(vitima.id)) && e.menos() == 0 && e.pendentes() == 0
                        && lider.procurar("RAJADA-FIM", marca) != null) {
                    reposto = true;
                    break;
                }
                Thread.sleep(500);
            }
            log("falha " + i + " (" + vitima.id + "): R reposto=" + reposto);
            Reparacao rep = medirReparacao(lider.pasta, vitima.id, falha);
            medida("c" + i + " vitima", vitima.id);
            medida("c" + i + " MORTA apos a falha (s)", seg(falha, rep.morta()));
            medida("c" + i + " inicio da reparacao apos a falha (s)", seg(falha, rep.primeira()));
            medida("c" + i + " duracao MORTA -> ultimo ACK (s)", seg(rep.morta(), rep.ultimoAck()));
            medida("c" + i + " chunks reparados", rep.chunks());
            medida("c" + i + " menor numero de copias nao MORTA de um chunk", minimo);
            medida("c" + i + " registos aceites durante a falha", registosEntre(lider.pasta, falha, rep.ultimoAck()));
            log("a esperar 60 s antes do regresso de " + vitima.id);
            Thread.sleep(60_000);
            Instant regresso = Instant.now();
            vitima.arrancar(lider);
            esperar("excesso removido apos o regresso de " + vitima.id, 90_000, () -> {
                Estado e = lider.estado();
                return "VIVA".equals(e.estados().get(vitima.id)) && e.mais() == 0 && e.menos() == 0 && e.pendentes() == 0;
            });
            medida("c" + i + " removidos por excesso no regresso", contarDesde(lider.pasta, "REMOVIDO", regresso));
        }
        medida("chunks com copias != R no fim", lider.estado().menos() + lider.estado().mais());
        medirDuravel(null);
        lider.sair();
        arquivoCheck(lider.pasta, reps, null);
    }

    // ==================================================================
    // 11(d) /config r 2, 4, 3; depois réplica E de 10 MB e mais 200 registos.
    // ==================================================================

    static void expD() throws Exception {
        Lider lider = Lider.arrancar();
        Map<String, Long> q = new LinkedHashMap<>();
        for (String id : List.of("A", "B", "C", "D")) q.put(id, 10 * MB);
        List<Replica> reps = replicas(lider, q);
        esperarVivas(lider, 4);
        lider.rajada(200, 50);
        lider.esperarRajada(60_000);
        esperar("dados guardados com R=3", 60_000, () -> lider.estado().estavel());
        for (int r : List.of(2, 4, 3)) {
            Instant t = Instant.now();
            log(lider.config(r));
            boolean ok = esperar("convergencia para R=" + r, 120_000, () -> {
                Estado e = lider.estado();
                return e.r() == r && e.menos() == 0 && e.mais() == 0 && e.pendentes() == 0;
            });
            medida("convergencia /config r " + r + " (s)", ok ? seg(t, Instant.now()) : "nao convergiu");
        }
        Replica e = new Replica("E", 10 * MB);
        e.arrancar(lider);
        reps.add(e);
        esperarVivas(lider, 5);
        Instant entrada = Instant.now();
        lider.rajada(200, 50);
        lider.esperarRajada(60_000);
        esperar("200 registos novos com R copias", 60_000, () -> lider.estado().estavel());
        Set<String> novos = chunksSeladosDesde(lider.pasta, entrada);
        Map<String, Set<String>> cat = catalogo(lider.pasta);
        long comE = novos.stream().filter(c -> cat.getOrDefault(c, Set.of()).contains("E")).count();
        medida("chunks novos depois de E", novos.size());
        medida("chunks novos com copia em E", comE);
        medida("parte dos chunks novos recebida por E (%)", novos.isEmpty() ? "-"
                : String.format(Locale.ROOT, "%.1f", 100.0 * comE / novos.size()));
        medida("chunks com copias != R no fim", lider.estado().menos() + lider.estado().mais());
        medirDuravel(null);
        lider.sair();
        arquivoCheck(lider.pasta, reps, null);
    }

    // ==================================================================
    // 11(e) Falha do líder durante /rajada 300 100, apagamento e recuperação total.
    // variante: manifesto.bin de D trocado por uma cópia antiga guardada no início.
    // falha5: igual à variante, com o líder novo em -Dtpf.falhas=5. Para o manifesto antigo de D
    // ser o PRIMEIRO a chegar (a Falha 5 aceita o primeiro), D religa-se antes das outras.
    // ==================================================================

    static void expE(boolean manifestoAntigo, boolean falha5) throws Exception {
        Lider lider = Lider.arrancar();
        List<Replica> reps = replicas(lider, Map.of("A", 10 * MB, "B", 10 * MB, "C", 10 * MB, "D", 10 * MB));
        esperarVivas(lider, 4);
        Replica d = reps.get(3);
        Path antigo = base.resolve("manifesto-antigo-D.bin");
        lider.rajada(30, 50);
        lider.esperarRajada(30_000);
        esperar("primeiro manifesto em D", 60_000, () -> Files.exists(d.dados().resolve("manifesto.bin")));
        Files.copy(d.dados().resolve("manifesto.bin"), antigo);
        medida("versao do manifesto antigo guardado", Wire.Manifesto.decode(Files.readString(antigo)).versao());
        lider.rajada(300, 100);
        Thread.sleep(15_000);                                    // a meio da rajada
        lider.matar();
        Instant queda = Instant.now();
        log("lider terminado (kill -9) a meio da rajada");
        Path ref = guardarReferencia(lider.pasta);
        apagarDiscoDoLider(lider.pasta);
        if (manifestoAntigo) {
            for (Replica r : reps) r.matar(false);               // ordem de religação controlada
            Files.copy(antigo, d.dados().resolve("manifesto.bin"), StandardCopyOption.REPLACE_EXISTING);
            medida("manifesto.bin de D substituido pela versao", Wire.Manifesto.decode(Files.readString(antigo)).versao());
        }
        Lider novo = falha5 ? Lider.arrancar("-Dtpf.falhas=5") : Lider.arrancar();
        if (manifestoAntigo) {
            d.arrancar(novo);
            Thread.sleep(2_000);
            for (Replica r : reps.subList(0, 3)) r.arrancar(novo);
        }
        esperar("recuperacao total terminada", 180_000, () -> novo.fase().equals("NORMAL"));
        esperar("R copias em todos", 120_000, () -> novo.estado().estavel());
        mostrarEventos(novo.pasta, "RECUPERACAO", "MANIFESTO-ESCOLHIDO", "MANIFESTO-IGNORADO", "MANIFESTO-REJEITADO",
                "RECUPERADO", "DELETE", "DELETE-ADIADO", "COPIA_PERDIDA", "ERRO");
        medida("recuperacao terminada apos a queda (s)", seg(queda, primeiro(novo.pasta, "RECUPERADO")));
        medida("LSN do registo seguinte", novo.registar("depois da recuperacao"));
        medirDuravel(ref);
        novo.sair();
        arquivoCheck(novo.pasta, reps, ref);
    }

    // ==================================================================
    // 11(f) Adulteração com os processos a correr: 1 byte em B, dois .bin trocados em C, três
    // .bin apagados em D. /recuperar de tudo e 3 minutos (Épico); depois recuperação total (Issue).
    // ==================================================================

    static void expF() throws Exception {
        Lider lider = Lider.arrancar();
        List<Replica> reps = replicas(lider, Map.of("A", 10 * MB, "B", 10 * MB, "C", 10 * MB, "D", 10 * MB));
        esperarVivas(lider, 4);
        lider.rajada(300, 30);  // ~12 chunks: as duas fases adulteram chunks diferentes
        lider.esperarRajada(60_000);
        esperar("dados guardados com R copias", 60_000, () -> lider.estado().estavel());
        Instant t0 = Instant.now();
        Map<String, Set<String>> alvos = adulterar(lider.pasta, reps, Set.of(), "fase 1");
        long ultimo = Files.readAllLines(lider.pasta.resolve("registos.log")).size();
        log(lider.recuperar(1, ultimo));
        log("a esperar 3 minutos com tudo a correr");
        Thread.sleep(180_000);
        medirDetecao(lider.pasta, t0, alvos, "fase 1 (/recuperar + 3 min)");
        medida("fase 1: chunks com copias != R", lider.estado().menos() + lider.estado().mais());

        // Fase 2 (Issue E2-04): alterações novas, noutros chunks, e logo a seguir recuperação total.
        // O líder já reparou tudo na fase 1; as alterações da fase 2 estão nas réplicas quando o
        // líder novo arranca.
        Set<String> usados = new HashSet<>();
        alvos.values().forEach(usados::addAll);
        Map<String, Set<String>> alvos2 = adulterar(lider.pasta, reps, usados, "fase 2");
        lider.matar();
        Path ref = guardarReferencia(lider.pasta);
        apagarDiscoDoLider(lider.pasta);
        Instant t1 = Instant.now();
        Lider novo = Lider.arrancar();
        esperar("recuperacao total terminada", 180_000, () -> novo.fase().equals("NORMAL"));
        esperar("R copias em todos", 120_000, () -> novo.estado().estavel());
        Thread.sleep(10_000);
        medirDetecao(novo.pasta, t1, alvos2, "fase 2 (recuperacao total)");
        mostrarEventos(novo.pasta, "INTEGRIDADE", "POSSE_FALHOU", "COPIA_PERDIDA", "REPARACAO", "RECUPERADO", "ERRO");
        medida("fase 2: chunks com copias != R", novo.estado().menos() + novo.estado().mais());
        novo.sair();
        arquivoCheck(novo.pasta, reps, ref);
    }

    /** 1 byte alterado em B, dois .bin trocados em C, três .bin apagados em D (chunks fora de excluir). */
    static Map<String, Set<String>> adulterar(Path lider, List<Replica> reps, Set<String> excluir, String fase)
            throws IOException {
        Map<String, Set<String>> cat = catalogo(lider);
        List<String> emB = new ArrayList<>(chunksEm(cat, "B")), emC = new ArrayList<>(chunksEm(cat, "C")),
                emD = new ArrayList<>(chunksEm(cat, "D"));
        emB.removeAll(excluir);
        emC.removeAll(excluir);
        emD.removeAll(excluir);
        Path binB = reps.get(1).dados().resolve(emB.get(0) + ".bin");
        byte[] b = Files.readAllBytes(binB);
        b[100] ^= 1;
        Files.write(binB, b);
        Path c1 = reps.get(2).dados().resolve(emC.get(0) + ".bin"), c2 = reps.get(2).dados().resolve(emC.get(1) + ".bin");
        byte[] x = Files.readAllBytes(c1), y = Files.readAllBytes(c2);
        Files.write(c1, y);
        Files.write(c2, x);
        List<String> apagadosD = emD.subList(0, 3);
        for (String c : apagadosD) Files.delete(reps.get(3).dados().resolve(c + ".bin"));
        medida(fase + ": alterado em B", emB.get(0).substring(0, 12));
        medida(fase + ": trocados em C", emC.get(0).substring(0, 12) + " <-> " + emC.get(1).substring(0, 12));
        medida(fase + ": apagados em D", apagadosD.stream().map(c -> c.substring(0, 12)).toList());
        medida(fase + ": instante das alteracoes", Instant.now());
        Map<String, Set<String>> alvos = new LinkedHashMap<>();
        alvos.put("B", Set.of(emB.get(0)));
        alvos.put("C", Set.of(emC.get(0), emC.get(1)));
        alvos.put("D", new HashSet<>(apagadosD));
        return alvos;
    }

    /** Para cada cópia adulterada: quem a detetou primeiro (evento e instante) depois de t0. */
    static void medirDetecao(Path lider, Instant t0, Map<String, Set<String>> alvos, String fase) throws IOException {
        List<ArquivoCheck.Evento> ev = eventos(lider);
        alvos.forEach((rep, chunks) -> {
            for (String c : chunks) {
                String quem = "nao detetado";
                for (ArquivoCheck.Evento e : ev) {
                    if (e.instante().isBefore(t0) || !e.detalhe().contains(c)) continue;
                    boolean desta = e.detalhe().contains(rep);
                    if (desta && Set.of("INTEGRIDADE", "POSSE_FALHOU", "COPIA_PERDIDA").contains(e.tipo())) {
                        quem = e.tipo() + " +" + seg(t0, e.instante()) + " s";
                        break;
                    }
                }
                String reposto = ev.stream().anyMatch(e -> !e.instante().isBefore(t0)
                        && e.tipo().equals("REPARACAO") && e.detalhe().startsWith(c)) ? "reparado" : "sem REPARACAO";
                medida(fase + ": " + rep + " " + c.substring(0, 12), quem + "; " + reposto);
            }
        });
    }

    // ==================================================================
    // Critério "SUSPEITA não repara" e Falha 4: réplica A suspensa 10 s (suspender.ps1).
    // ==================================================================

    static void expSuspeita(boolean falha4) throws Exception {
        Lider lider = falha4 ? Lider.arrancar("-Dtpf.falhas=4") : Lider.arrancar();
        List<Replica> reps = replicas(lider, Map.of("A", 10 * MB, "B", 10 * MB, "C", 10 * MB, "D", 10 * MB));
        esperarVivas(lider, 4);
        lider.rajada(60, 50);
        lider.esperarRajada(30_000);
        esperar("dados guardados com R copias", 60_000, () -> lider.estado().estavel());
        Instant t0 = Instant.now();
        // Falha 4: 10 s, como no Épico. Sem a falha (critério "SUSPEITA não repara"): 8 s, para A
        // ficar SUSPEITA (6 s) sem chegar a MORTA (MORTA_MS = 10 s).
        double segundos = falha4 ? 10 : 8;
        medida("suspensao de A (s)", segundos);
        reps.get(0).suspender(segundos);
        Thread.sleep(30_000);
        esperar("estavel depois do regresso de A", 60_000, () -> lider.estado().estavel());
        medida("falha 4 ativa", falha4);
        medida("ESTADO de A depois da suspensao", eventosDesde(lider.pasta, "ESTADO", t0));
        medida("REPARACAO depois da suspensao", contarDesde(lider.pasta, "REPARACAO", t0));
        medida("EXCESSO depois da suspensao", contarDesde(lider.pasta, "EXCESSO", t0));
        medida("REMOVIDO depois da suspensao", contarDesde(lider.pasta, "REMOVIDO", t0));
        lider.sair();
        arquivoCheck(lider.pasta, reps, null);
    }

    // ==================================================================
    // Falhas 1, 2, 3 e 6
    // ==================================================================

    /**
     * Falha 1: reserva desativada, /rajada 200 10. Com falha=false é a corrida de comparação
     * (falha1-base), nas mesmas condições.
     *
     * Condições: MARGEM_BYTES=0 e quotas de 24 KiB (2 chunks de 8208 B cada). Com a margem de
     * 64 KiB a falha só se veria com mais de 8 chunks prometidos à mesma réplica entre dois HB
     * (2 s), o que esta rajada não produz: a margem esconde a falha a este volume.
     */
    static void falha1(boolean falha) throws Exception {
        String props = "-Dtpf.MARGEM_BYTES=0";
        Lider lider = falha ? Lider.arrancar("-Dtpf.falhas=1", props) : Lider.arrancar(props);
        long q = 24 * KB;
        List<Replica> reps = replicas(lider, Map.of("A", q, "B", q, "C", q, "D", q));
        esperarVivas(lider, 4);
        medida("falha 1 ativa", falha);
        medida("quota de cada replica (B) / MARGEM_BYTES", q + " / 0");
        lider.rajada(200, 10);
        lider.esperarRajada(60_000);
        Thread.sleep(15_000);
        medida("STORE enviados", contar(lider, "STORE"));
        medida("ACK", contar(lider, "ACK"));
        medida("SUBREPLICADO", contar(lider, "SUBREPLICADO"));
        medida("STORE recusados por quota nas replicas", reps.stream()
                .mapToLong(r -> contarLinhas(base.resolve("replicas/eventos-" + r.id + ".txt"), "QUOTA")).sum());
        lider.sair();
        arquivoCheck(lider.pasta, reps, null);
    }

    /** Falha 2: chunkId sobre o texto em claro. */
    static void falha2() throws Exception {
        Lider lider = Lider.arrancar("-Dtpf.falhas=2");
        List<Replica> reps = replicas(lider, Map.of("A", 10 * MB, "B", 10 * MB, "C", 10 * MB, "D", 10 * MB));
        esperarVivas(lider, 4);
        lider.rajada(60, 50);
        lider.esperarRajada(30_000);
        Thread.sleep(30_000);
        Estado e = lider.estado();
        medida("chunks / DURAVEL", e.chunks() + " / " + e.duraveis());
        medida("ACK", contar(lider, "ACK"));
        medida("STORE recusados nas replicas (Conteudo invalido)", reps.stream()
                .mapToLong(r -> contarLinhas(base.resolve("replicas/eventos-" + r.id + ".txt"), "Conteudo invalido")).sum());
        medida("INTEGRIDADE no lider", contar(lider, "INTEGRIDADE"));
        lider.sair();
        arquivoCheck(lider.pasta, reps, null);
    }

    /** Falha 3: D envia ACK antes de gravar e termina logo a seguir. */
    static void falha3() throws Exception {
        Lider lider = Lider.arrancar();
        List<Replica> reps = new ArrayList<>();
        for (String id : List.of("A", "B", "C")) {
            Replica r = new Replica(id, 10 * MB);
            r.arrancar(lider);
            reps.add(r);
        }
        Replica d = new Replica("D", 10 * MB, "-Dtpf.falhas=3");
        d.arrancar(lider);
        reps.add(d);
        esperarVivas(lider, 4);
        lider.rajada(60, 50);
        lider.esperarRajada(30_000);
        Instant morteD = null;
        esperar("D terminou depois do ACK", 30_000, () -> !d.vivo());
        morteD = Instant.now();
        Files.writeString(base.resolve("falhas.txt"), "D;" + morteD + "\n", StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        String fantasma = null;
        for (String l : Files.readAllLines(base.resolve("replicas/eventos-D.txt"))) {
            if (l.contains(";FALHA3;")) fantasma = l.split(";")[2].split(" ")[0];
        }
        medida("chunk com ACK de D sem ficheiro", fantasma);
        final String f = fantasma;
        medida("DURAVEL desse chunk", eventos(lider.pasta).stream()
                .anyMatch(e -> e.tipo().equals("DURAVEL") && e.detalhe().equals(f)));
        esperar("D MORTA e reparado", 60_000, () -> lider.estado().estavel()
                && "MORTA".equals(lider.estado().estados().get("D")));
        medida("REPARACAO do chunk fantasma", eventos(lider.pasta).stream()
                .anyMatch(e -> e.tipo().equals("REPARACAO") && e.detalhe().startsWith(f)));
        lider.sair();
        arquivoCheck(lider.pasta, reps, null);
    }

    /** Falha 6: nonce fixo a zero. A recuperação continua a funcionar (o salt é aleatório). */
    static void falha6() throws Exception {
        Lider lider = Lider.arrancar("-Dtpf.falhas=6");
        List<Replica> reps = replicas(lider, Map.of("A", 10 * MB, "B", 10 * MB, "C", 10 * MB, "D", 10 * MB));
        esperarVivas(lider, 4);
        lider.rajada(60, 50);
        lider.esperarRajada(30_000);
        esperar("dados guardados com R copias", 60_000, () -> lider.estado().estavel());
        long ultimo = Files.readAllLines(lider.pasta.resolve("registos.log")).size();
        medida("/recuperar de tudo", lider.recuperar(1, ultimo));
        lider.sair();
        arquivoCheck(lider.pasta, reps, null);
        arquivoCheck(lider.pasta, reps, null, "arquivocheck-cabecalhos.txt", "--cabecalhos");
    }

    // ==================================================================
    // Líder (processo próprio, LiderLocal) e réplicas (jar)
    // ==================================================================

    record Estado(String texto, int r, int chunks, int duraveis, int menos, int exato, int mais, int pendentes,
            Map<String, String> estados, Map<String, long[]> ocupacao) {

        private static final Pattern REPLICA = Pattern.compile("^(\\S+): (VIVA|SUSPEITA|MORTA) \\| usados=(\\d+)/(\\d+) B");

        static Estado de(String t) {
            Map<String, String> estados = new TreeMap<>();
            Map<String, long[]> ocupacao = new TreeMap<>();
            for (String l : t.split("\n")) {
                Matcher m = REPLICA.matcher(l);
                if (m.find()) {
                    estados.put(m.group(1), m.group(2));
                    ocupacao.put(m.group(1), new long[] {Long.parseLong(m.group(3)), Long.parseLong(m.group(4))});
                }
            }
            return new Estado(t, num(t, "R=(\\d+) \\|"), num(t, "Chunks: (\\d+)"), num(t, "DURAVEL=(\\d+)"),
                    num(t, "<R=(\\d+)"), num(t, "\\| =R=(\\d+)"), num(t, ">R=(\\d+)"),
                    num(t, "Reparacoes em curso=(\\d+)"), estados, ocupacao);
        }

        private static int num(String t, String re) {
            Matcher m = Pattern.compile(re).matcher(t);
            return m.find() ? Integer.parseInt(m.group(1)) : -1;
        }

        boolean estavel() {
            return chunks > 0 && menos == 0 && mais == 0 && pendentes == 0 && duraveis == chunks;
        }
    }

    static final class Lider {
        final Path pasta = base.resolve("lider");
        final Process p;
        final BufferedWriter in;
        final List<String> saida = Collections.synchronizedList(new ArrayList<>());

        private Lider(String... props) throws IOException {
            List<String> cmd = new ArrayList<>(List.of(java(), "-Dtpf.porto=" + PORTO, "-Dtpf.CHUNK_MAX_BYTES=8192"));
            cmd.addAll(Arrays.asList(props));
            cmd.addAll(List.of("-cp", cpLider, "tpf.LiderLocal", pasta.toString()));
            ProcessBuilder pb = new ProcessBuilder(cmd);
            pb.directory(base.toFile());
            pb.redirectError(ProcessBuilder.Redirect.appendTo(base.resolve("lider-erros.txt").toFile()));
            p = Processos.registar(pb.start());
            in = new BufferedWriter(new OutputStreamWriter(p.getOutputStream(), StandardCharsets.UTF_8));
            Thread t = new Thread(() -> {
                try (BufferedReader r = new BufferedReader(new InputStreamReader(p.getInputStream(), StandardCharsets.UTF_8));
                        PrintWriter copia = new PrintWriter(Files.newBufferedWriter(base.resolve("lider-saida.txt"),
                                StandardCharsets.UTF_8, StandardOpenOption.CREATE, StandardOpenOption.APPEND), true)) {
                    String l;
                    while ((l = r.readLine()) != null) {
                        saida.add(l);
                        copia.println(l);
                    }
                } catch (IOException ignorada) {
                    // processo terminou
                }
            }, "saida-lider");
            t.setDaemon(true);
            t.start();
        }

        static Lider arrancar(String... props) throws Exception {
            Lider l = new Lider(props);
            String pronto = l.esperar("PRONTO", 0, 60_000);
            log("lider arrancado (" + pronto + ")" + (props.length > 0 ? " " + Arrays.toString(props) : ""));
            return l;
        }

        int marca() {
            return saida.size();
        }

        String procurar(String prefixo, int desde) {
            synchronized (saida) {
                for (int i = desde; i < saida.size(); i++) {
                    if (saida.get(i).startsWith(prefixo)) return saida.get(i);
                }
            }
            return null;
        }

        String esperar(String prefixo, int desde, long ms) throws InterruptedException {
            long fim = System.currentTimeMillis() + ms;
            while (System.currentTimeMillis() < fim) {
                String l = procurar(prefixo, desde);
                if (l != null) return l;
                if (!p.isAlive()) throw new IllegalStateException("o lider terminou (ver lider-erros.txt)");
                Thread.sleep(50);
            }
            throw new IllegalStateException("sem '" + prefixo + "' do lider em " + ms + " ms");
        }

        String pedir(String comando, String resposta, long ms) throws Exception {
            int m = marca();
            synchronized (in) {
                in.write(comando + "\n");
                in.flush();
            }
            return esperar(resposta, m, ms);
        }

        String token() throws Exception {
            return pedir("token", "TOKEN ", 10_000).substring(6);
        }

        String fase() throws Exception {
            return pedir("fase", "FASE ", 10_000).substring(5);
        }

        String config(int r) throws Exception {
            return pedir("config " + r, "CONFIG ", 10_000);
        }

        long registar(String texto) throws Exception {
            return Long.parseLong(pedir("registar " + texto, "REGISTO ", 10_000).substring(8).trim());
        }

        String recuperar(long de, long ate) throws Exception {
            return pedir("recuperar " + de + " " + ate, "RECUPERAR ", 120_000);
        }

        private int marcaRajada;

        void rajada(int n, long ms) throws Exception {
            marcaRajada = marca();
            synchronized (in) {
                in.write("rajada " + n + " " + ms + "\n");
                in.flush();
            }
            log("rajada " + n + " " + ms);
        }

        String esperarRajada(long ms) throws Exception {
            String fim = esperar("RAJADA-", marcaRajada, ms);
            log(fim);
            return fim;
        }

        Estado estado() throws Exception {
            int m = marca();
            synchronized (in) {
                in.write("estado\n");
                in.flush();
            }
            esperar("FIM-ESTADO", m, 10_000);
            StringBuilder t = new StringBuilder();
            synchronized (saida) {
                for (int i = m; i < saida.size() && !saida.get(i).equals("FIM-ESTADO"); i++) {
                    t.append(saida.get(i)).append('\n');
                }
            }
            return Estado.de(t.toString());
        }

        void matar() throws InterruptedException {
            p.destroyForcibly();
            p.waitFor();
        }

        void sair() throws Exception {
            synchronized (in) {
                in.write("sair\n");
                in.flush();
            }
            if (!p.waitFor(20, java.util.concurrent.TimeUnit.SECONDS)) matar();
        }
    }

    static final class Replica {
        final String id;
        final long quota;
        final String[] props;
        Process p;
        boolean registada;

        Replica(String id, long quota, String... props) {
            this.id = id;
            this.quota = quota;
            this.props = props;
        }

        void arrancar(Lider lider) throws Exception {
            List<String> cmd = new ArrayList<>(List.of(java()));
            cmd.addAll(Arrays.asList(props));
            cmd.addAll(List.of("-jar", jarReplica.toString(), id, "ws://localhost:" + PORTO, String.valueOf(quota)));
            if (!registada) cmd.add(lider.token());              // token de uso único: só no 1.º arranque
            ProcessBuilder pb = new ProcessBuilder(cmd);
            pb.directory(base.resolve("replicas").toFile());
            pb.redirectErrorStream(true);
            pb.redirectOutput(ProcessBuilder.Redirect.appendTo(base.resolve("replicas/saida-" + id + ".txt").toFile()));
            p = Processos.registar(pb.start());
            registada = true;
            log("replica " + id + " arrancada (quota " + quota + " B)" + (props.length > 0 ? " " + Arrays.toString(props) : ""));
        }

        boolean vivo() {
            return p != null && p.isAlive();
        }

        /** destroyForcibly = kill -9. Com registar, acrescenta "<id>;<instante>" ao falhas.txt. */
        Instant matar(boolean registar) throws Exception {
            Instant t = Instant.now();
            p.destroyForcibly();
            p.waitFor();
            if (registar) {
                Files.writeString(base.resolve("falhas.txt"), id + ";" + t + "\n",
                        StandardOpenOption.CREATE, StandardOpenOption.APPEND);
                log("replica " + id + " terminada (kill -9) em " + t);
            }
            return t;
        }

        /** kill -STOP durante s segundos e kill -CONT (suspender.ps1, NtSuspendProcess). */
        void suspender(double s) throws Exception {
            Process ps = new ProcessBuilder("powershell", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File",
                    script.toString(), "-ProcessId", String.valueOf(p.pid()), "-Segundos", String.valueOf(s))
                    .redirectErrorStream(true).start();
            String texto = new String(ps.getInputStream().readAllBytes(), StandardCharsets.UTF_8).trim();
            ps.waitFor();
            log("suspender.ps1: " + texto.replace("\r\n", " | "));
        }

        Path dados() {
            return base.resolve("replicas/dados-" + id);
        }
    }

    /** Todos os processos lançados, para não ficar nenhum a correr se o ensaio falhar. */
    static final class Processos {
        private static final List<Process> TODOS = Collections.synchronizedList(new ArrayList<>());

        static Process registar(Process p) {
            TODOS.add(p);
            return p;
        }

        static void terminarTodos() {
            synchronized (TODOS) {
                for (Process p : TODOS) p.destroyForcibly();
                for (Process p : TODOS) {
                    try {
                        p.waitFor();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }
            }
        }
    }

    static List<Replica> replicas(Lider lider, Map<String, Long> quotas) throws Exception {
        List<Replica> reps = new ArrayList<>();
        for (String id : new TreeSet<>(quotas.keySet())) {
            Replica r = new Replica(id, quotas.get(id));
            r.arrancar(lider);
            reps.add(r);
        }
        return reps;
    }

    static void esperarVivas(Lider lider, int n) throws Exception {
        esperar(n + " replicas VIVA", 60_000, () -> lider.estado().estados().values().stream()
                .filter("VIVA"::equals).count() >= n);
    }

    // ==================================================================
    // Medições a partir dos ficheiros
    // ==================================================================

    static List<ArquivoCheck.Evento> eventos(Path lider) throws IOException {
        return ArquivoCheck.lerEventos(lider.resolve("eventos-lider.txt"));
    }

    static long contar(Lider lider, String tipo) throws IOException {
        return eventos(lider.pasta).stream().filter(e -> e.tipo().equals(tipo)).count();
    }

    static long contarDesde(Path lider, String tipo, Instant t) throws IOException {
        return eventos(lider).stream().filter(e -> e.tipo().equals(tipo) && !e.instante().isBefore(t)).count();
    }

    static List<String> eventosDesde(Path lider, String tipo, Instant t) throws IOException {
        return eventos(lider).stream().filter(e -> e.tipo().equals(tipo) && !e.instante().isBefore(t))
                .map(e -> "+" + seg(t, e.instante()) + "s " + e.detalhe()).toList();
    }

    static Instant primeiro(Path lider, String tipo) throws IOException {
        return eventos(lider).stream().filter(e -> e.tipo().equals(tipo)).map(ArquivoCheck.Evento::instante)
                .findFirst().orElse(null);
    }

    static long registosEntre(Path lider, Instant de, Instant ate) throws IOException {
        if (ate == null) return -1;
        return eventos(lider).stream().filter(e -> e.tipo().equals("REGISTO")
                && !e.instante().isBefore(de) && !e.instante().isAfter(ate)).count();
    }

    record Reparacao(Instant morta, Instant primeira, Instant ultimoAck, int chunks) {
    }

    /** Como a secção 4 do ArquivoCheck: MORTA, 1.ª REPARACAO, último ACK correspondente, chunks. */
    static Reparacao medirReparacao(Path lider, String vitima, Instant falha) throws IOException {
        Instant morta = null, primeira = null, ultimoAck = null;
        Map<String, String> destinos = new HashMap<>();             // chunk;destino
        for (ArquivoCheck.Evento e : eventos(lider)) {
            if (e.instante().isBefore(falha)) continue;
            if (morta == null && e.tipo().equals("ESTADO") && e.detalhe().startsWith(vitima + " ")
                    && e.detalhe().endsWith("MORTA")) morta = e.instante();
            // Como o ArquivoCheck: só as reparações depois de MORTA. Uma REPARACAO anterior vem de um
            // POSSE_FALHOU (desafio sem resposta da réplica já parada), não da falha declarada.
            if (e.tipo().equals("REPARACAO") && morta != null) {
                String[] p = e.detalhe().split(";");
                if (primeira == null) primeira = e.instante();
                destinos.put(p[0] + " " + p[2], p[0]);
            }
            if (e.tipo().equals("ACK") && destinos.containsKey(e.detalhe())) ultimoAck = e.instante();
        }
        return new Reparacao(morta, primeira, ultimoAck, new HashSet<>(destinos.values()).size());
    }

    /** chunkId -> réplicas confirmadas, a partir do catalogo.txt. */
    static Map<String, Set<String>> catalogo(Path lider) throws IOException {
        Map<String, Set<String>> cat = new LinkedHashMap<>();
        Path f = lider.resolve("catalogo.txt");
        if (!Files.exists(f)) return cat;
        for (String l : Files.readAllLines(f)) {
            String[] p = l.split(";", -1);
            if (p.length == 6 && p[0].matches("[a-f0-9]{64}")) {
                cat.put(p[0], p[4].isEmpty() ? Set.of() : new TreeSet<>(List.of(p[4].split(","))));
            }
        }
        return cat;
    }

    static int minCopias(Path lider, Set<String> mortas) {
        try {
            // Só os chunks que já chegaram a DURAVEL (W_MIN cópias confirmadas). Um chunk acabado de
            // selar tem 0 ou 1 ACK durante alguns milissegundos: não é uma cópia perdida.
            return catalogo(lider).values().stream().filter(s -> s.size() >= Wire.W_MIN)
                    .mapToInt(s -> (int) s.stream().filter(r -> !mortas.contains(r)).count()).min().orElse(0);
        } catch (IOException e) {
            return Integer.MAX_VALUE;                            // catálogo a meio de ser substituído
        }
    }

    static List<String> chunksEm(Map<String, Set<String>> cat, String replica) {
        return cat.entrySet().stream().filter(e -> e.getValue().contains(replica)).map(Map.Entry::getKey).toList();
    }

    static Set<String> chunksSeladosDesde(Path lider, Instant t) throws IOException {
        Set<String> r = new TreeSet<>();
        for (ArquivoCheck.Evento e : eventos(lider)) {
            if (e.tipo().equals("SELADO") && !e.instante().isBefore(t)) {
                r.add(e.detalhe().split(" ")[0].replace("chunkId=", ""));
            }
        }
        return r;
    }

    /** Tempo de um registo até DURAVEL: instante do REGISTO -> DURAVEL do chunk que o contém. */
    static void medirDuravel(Path referencia) throws IOException {
        List<ArquivoCheck.Evento> ev = new ArrayList<>();
        if (referencia != null) ev.addAll(ArquivoCheck.lerEventos(referencia));
        else ev.addAll(eventos(base.resolve("lider")));
        Map<Long, Instant> registo = new HashMap<>();
        Map<String, long[]> intervalo = new HashMap<>();
        List<Double> tempos = new ArrayList<>();
        for (ArquivoCheck.Evento e : ev) {
            switch (e.tipo()) {
                case "REGISTO" -> registo.put(Long.parseLong(e.detalhe().split(" ")[0].substring(4)), e.instante());
                case "SELADO" -> {
                    String[] p = e.detalhe().split(" ");
                    String[] l = p[1].substring(4).split("-");
                    intervalo.put(p[0].substring(8), new long[] {Long.parseLong(l[0]), Long.parseLong(l[1])});
                }
                case "DURAVEL" -> {
                    long[] l = intervalo.get(e.detalhe().trim());
                    if (l == null) continue;
                    for (long lsn = l[0]; lsn <= l[1]; lsn++) {
                        Instant r = registo.get(lsn);
                        if (r != null) tempos.add(Duration.between(r, e.instante()).toMillis() / 1000.0);
                    }
                }
                default -> { }
            }
        }
        if (tempos.isEmpty()) {
            medida("tempo registo -> DURAVEL", "sem dados");
            return;
        }
        double media = tempos.stream().mapToDouble(d -> d).average().orElse(0);
        double max = tempos.stream().mapToDouble(d -> d).max().orElse(0);
        medida("tempo registo -> DURAVEL medio / maximo (s)", String.format(Locale.ROOT, "%.2f / %.2f (n=%d)", media, max, tempos.size()));
    }

    static void amostraOcupacao(Lider lider, PrintWriter csv, long t0) throws Exception {
        Estado e = lider.estado();
        StringBuilder l = new StringBuilder(String.valueOf((System.currentTimeMillis() - t0) / 1000));
        for (String id : List.of("A", "B", "C", "D")) {
            long[] u = e.ocupacao().getOrDefault(id, new long[] {0, 1});
            l.append(';').append(String.format(Locale.ROOT, "%.1f", 100.0 * u[0] / u[1]));
        }
        csv.println(l);
    }

    static double desvioPadrao(Estado e) {
        List<Double> pct = e.ocupacao().values().stream().map(u -> 100.0 * u[0] / u[1]).toList();
        double media = pct.stream().mapToDouble(d -> d).average().orElse(0);
        return Math.sqrt(pct.stream().mapToDouble(d -> (d - media) * (d - media)).average().orElse(0));
    }

    static long contarLinhas(Path f, String texto) {
        try {
            return Files.exists(f) ? Files.readAllLines(f).stream().filter(l -> l.contains(texto)).count() : 0;
        } catch (IOException e) {
            return -1;
        }
    }

    static void mostrarEventos(Path lider, String... tipos) throws IOException {
        Set<String> t = Set.of(tipos);
        for (ArquivoCheck.Evento e : eventos(lider)) {
            if (t.contains(e.tipo())) log("    " + e.tipo() + ";" + e.detalhe());
        }
    }

    // ==================================================================
    // Disco do líder, referência e ArquivoCheck
    // ==================================================================

    static Path guardarReferencia(Path lider) throws IOException {
        Path ref = base.resolve("eventos-lider-antes.txt");
        Files.copy(lider.resolve("eventos-lider.txt"), ref, StandardCopyOption.REPLACE_EXISTING);
        return ref;
    }

    /** Apaga tudo exceto master.key e replicas.txt, com repetição (Windows) e verificação. */
    static void apagarDiscoDoLider(Path lider) throws Exception {
        List<Path> aApagar;
        try (Stream<Path> l = Files.walk(lider)) {
            aApagar = l.sorted((x, y) -> y.getNameCount() - x.getNameCount())
                    .filter(p -> !p.equals(lider))
                    .filter(p -> !Set.of("master.key", "replicas.txt").contains(p.getFileName().toString()))
                    .toList();
        }
        for (Path p : aApagar) {
            for (int i = 1; ; i++) {
                try {
                    Files.deleteIfExists(p);
                    break;
                } catch (IOException e) {
                    if (i >= 30) throw new IllegalStateException("nao foi possivel apagar " + p, e);
                    Thread.sleep(100);
                }
            }
        }
        try (Stream<Path> l = Files.list(lider)) {
            List<String> restam = l.map(p -> p.getFileName().toString()).sorted().toList();
            if (!restam.equals(List.of("master.key", "replicas.txt"))) {
                throw new IllegalStateException("disco do lider nao ficou limpo: " + restam);
            }
        }
        log("disco do lider apagado (ficaram master.key e replicas.txt)");
    }

    static void arquivoCheck(Path lider, List<Replica> reps, Path ref) throws IOException {
        arquivoCheck(lider, reps, ref, "arquivocheck.txt");
    }

    static void arquivoCheck(Path lider, List<Replica> reps, Path ref, String ficheiro, String... extra) throws IOException {
        List<String> a = new ArrayList<>(List.of(lider.toString()));
        for (Replica r : reps) a.add(r.dados().toString());
        if (Files.exists(base.resolve("falhas.txt"))) a.add(base.resolve("falhas.txt").toString());
        if (ref != null) {
            a.add("--referencia");
            a.add(ref.toString());
        }
        a.addAll(Arrays.asList(extra));
        java.io.ByteArrayOutputStream buf = new java.io.ByteArrayOutputStream();
        try (PrintStream ps = new PrintStream(buf, true, StandardCharsets.UTF_8)) {
            new ArquivoCheck(ArquivoCheck.lerArgumentos(a.toArray(String[]::new)), ps).executar();
        }
        Files.write(base.resolve(ficheiro), buf.toByteArray());
        System.out.print(buf.toString(StandardCharsets.UTF_8));
    }

    // ==================================================================
    // Auxiliares
    // ==================================================================

    interface Condicao {
        boolean verificar() throws Exception;
    }

    static boolean esperar(String oQue, long ms, Condicao c) throws Exception {
        long fim = System.currentTimeMillis() + ms;
        while (System.currentTimeMillis() < fim) {
            if (c.verificar()) {
                log("OK: " + oQue);
                return true;
            }
            Thread.sleep(500);
        }
        log("TIMEOUT: " + oQue);
        return false;
    }

    static void log(String s) {
        System.out.printf(Locale.ROOT, "[%6.1fs] %s%n", (System.currentTimeMillis() - INICIO) / 1000.0, s);
    }

    static void medida(String chave, Object valor) {
        medidas.println(chave + " = " + valor);
        log("MEDIDA " + chave + " = " + valor);
    }

    static String seg(Instant de, Instant ate) {
        if (de == null || ate == null) return "-";
        return String.format(Locale.ROOT, "%.1f", Duration.between(de, ate).toMillis() / 1000.0);
    }

    static String java() {
        return Path.of(System.getProperty("java.home"), "bin", "java").toString();
    }

    /** Classpath do projeto (classes, classes de teste e dependências), visto pelo class loader do exec:java. */
    static String classpathDoProjeto() throws Exception {
        List<String> partes = new ArrayList<>();
        for (ClassLoader cl = Experiencias.class.getClassLoader(); cl != null; cl = cl.getParent()) {
            if (cl instanceof URLClassLoader u) {
                for (URL url : u.getURLs()) partes.add(Path.of(url.toURI()).toString());
            }
        }
        return partes.isEmpty() ? System.getProperty("java.class.path") : String.join(File.pathSeparator, partes);
    }

    static void apagarPasta(Path p) throws IOException {
        if (!Files.exists(p)) return;
        if (!p.toString().contains("ensaios-saida")) throw new IllegalArgumentException("pasta fora de ensaios-saida: " + p);
        try (Stream<Path> l = Files.walk(p)) {
            for (Path f : l.sorted((x, y) -> y.getNameCount() - x.getNameCount()).toList()) {
                f.toFile().setWritable(true); // master.key fica só de leitura (ChunkCrypto)
                Files.deleteIfExists(f);
            }
        }
    }
}
