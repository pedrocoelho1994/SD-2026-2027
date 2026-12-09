package tpf;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BooleanSupplier;
import java.util.stream.Stream;

/**
 * E2-04 - Ensaio de ponta a ponta 11(a) (Figura 4), sem Discord.
 *
 * O líder corre neste processo; as 4 réplicas (A-D) são processos separados, para a falha
 * ser abrupta (destroyForcibly = kill -9). Ver ENSAIOS.md para a execução e para a versão
 * manual em vários terminais.
 *
 * Execução (a partir de Sprints/E2-04, depois de "cd tpf-replica && mvn package"):
 *   mvn test-compile exec:java -Dexec.classpathScope=test -Dexec.mainClass=tpf.Ensaio11a -Dtpf.CHUNK_MAX_BYTES=8192
 *
 * Argumentos opcionais: [pastaDeSaida] [classpathDaReplica]
 *   por omissão: ensaios-saida/11a  tpf-replica/target/tpf-replica-1.0-SNAPSHOT.jar
 */
public class Ensaio11a {

    static Path base, lider, replicas;
    static String cpReplica;
    static final Map<String, Process> procs = new HashMap<>();
    static final Map<String, String> tokens = new HashMap<>();
    static long t0 = System.currentTimeMillis();

    static void log(String s) {
        System.out.printf("[%6.1fs] %s%n", (System.currentTimeMillis() - t0) / 1000.0, s);
    }

    static Object campo(Object o, String nome) throws Exception {
        Field f = LeaderBot.class.getDeclaredField(nome);
        f.setAccessible(true);
        return f.get(o);
    }

    static String estado(LeaderBot bot) throws Exception {
        Method m = LeaderBot.class.getDeclaredMethod("textoEstado");
        m.setAccessible(true);
        return (String) m.invoke(bot);
    }

    static boolean esperar(String oQue, long maxMs, BooleanSupplier cond) throws InterruptedException {
        long fim = System.currentTimeMillis() + maxMs;
        while (System.currentTimeMillis() < fim) {
            if (cond.getAsBoolean()) {
                log("OK: " + oQue);
                return true;
            }
            Thread.sleep(500);
        }
        log("TIMEOUT: " + oQue);
        return false;
    }

    static void arrancarReplica(LeaderBot bot, String id) throws Exception {
        List<String> cmd = new java.util.ArrayList<>(List.of("java", "-cp", cpReplica, "tpf.ReplicaService",
                id, "ws://localhost:" + Wire.PORTO, String.valueOf(10L * 1024 * 1024)));
        if (!tokens.containsKey(id)) {          // token de uso único: só no primeiro arranque
            String token = ((PubSubHub) campo(bot, "pubSubHub")).gerarToken();
            tokens.put(id, token);
            cmd.add(token);
        }
        ProcessBuilder pb = new ProcessBuilder(cmd);
        pb.directory(replicas.toFile());
        pb.redirectErrorStream(true);
        pb.redirectOutput(ProcessBuilder.Redirect.appendTo(replicas.resolve("saida-" + id + ".txt").toFile()));
        procs.put(id, pb.start());
        log("replica " + id + " arrancada");
    }

    static long contarEventos(String tipo) throws Exception {
        Path f = lider.resolve("eventos-lider.txt");
        if (!Files.exists(f)) return 0;
        try (Stream<String> l = Files.lines(f)) {
            return l.filter(x -> x.contains(";" + tipo + ";")).count();
        }
    }

    static void mostrarEventos(String... tipos) throws Exception {
        for (String linha : Files.readAllLines(lider.resolve("eventos-lider.txt"))) {
            for (String t : tipos) {
                if (linha.contains(";" + t + ";")) {
                    System.out.println("    " + linha.substring(linha.indexOf(';') + 1));
                    break;
                }
            }
        }
    }

    static int subReplicados(LeaderBot bot) {
        try {
            Catalogo cat = (Catalogo) campo(bot, "catalogo");
            Registry reg = (Registry) campo(bot, "registry");
            int r = cat.fatorReplicacao(), n = 0;
            for (var c : cat.listar()) if (cat.copiasNaoMortas(c.chunkId(), reg).size() < r) n++;
            return n;
        } catch (Exception e) { throw new RuntimeException(e); }
    }

    static int pendentes(LeaderBot bot) {
        try {
            synchronized (bot) { return ((Map<?, ?>) campo(bot, "pendentes")).size(); }
        } catch (Exception e) { throw new RuntimeException(e); }
    }

    public static void main(String[] args) throws Exception {
        base = Path.of(args.length > 0 ? args[0] : "ensaios-saida/11a").toAbsolutePath();
        cpReplica = args.length > 1 ? args[1] : "tpf-replica/target/tpf-replica-1.0-SNAPSHOT.jar";
        if (!base.toString().contains("ensaios-saida")) {
            throw new IllegalArgumentException("Por seguranca, a pasta de saida tem de estar dentro de ensaios-saida/");
        }
        // Começar de uma pasta limpa (só a pasta do próprio ensaio).
        if (Files.exists(base)) {
            try (Stream<Path> l = Files.walk(base)) {
                l.sorted((a, b) -> b.getNameCount() - a.getNameCount()).forEach(p -> p.toFile().delete());
            }
        }
        lider = base.resolve("lider");
        replicas = base.resolve("replicas");
        Files.createDirectories(lider);
        Files.createDirectories(replicas);

        // ---------------- Fase 1: arranque e 90 registos ----------------
        LeaderBot bot = LeaderBot.arrancarLocal(lider);
        bot.iniciarServicos();
        for (String id : List.of("A", "B", "C", "D")) arrancarReplica(bot, id);
        Registry reg = (Registry) campo(bot, "registry");
        esperar("4 replicas VIVA", 30_000, () -> reg.listarVivas().size() == 4);

        String carga = "x".repeat(600);
        for (int i = 1; i <= 90; i++) bot.registar("ensaio", "arquivo", "registo " + i + " " + carga);
        Catalogo cat = (Catalogo) campo(bot, "catalogo");
        esperar("90 registos selados e com 3 copias", 60_000, () ->
                cat.listar().stream().mapToLong(c -> c.lsnFinal()).max().orElse(0) == 90
                        && cat.listar().stream().allMatch(c -> c.numeroConfirmacoes() == 3));
        esperar("manifesto publicado depois das confirmacoes", 15_000, () -> !cat.alteradoDesdeManifesto());
        System.out.println(estado(bot));

        // ---------------- Fase 2: falha de A e reparação ----------------
        procs.get("A").destroyForcibly().waitFor();
        log("A terminada (destroyForcibly = kill -9)");
        long tFalha = System.currentTimeMillis();
        // Instante da falha injetada, para a secção Reparações do ArquivoCheck.
        Files.writeString(base.resolve("falhas.txt"), "A;" + java.time.Instant.ofEpochMilli(tFalha) + "\n");
        esperar("A MORTA", 20_000, () -> reg.obter("A").map(i -> i.estado() == Registry.Estado.MORTA).orElse(false));
        esperar("todos os chunks de novo com R copias nao MORTA", 90_000,
                () -> subReplicados(bot) == 0 && pendentes(bot) == 0);
        log("reparacao concluida " + (System.currentTimeMillis() - tFalha) / 1000.0 + " s depois da falha; REPARACAO="
                + contarEventos("REPARACAO"));
        for (int i = 91; i <= 95; i++) bot.registar("ensaio", "arquivo", "registo " + i + " " + carga);
        esperar("LSN 91-95 selados e DURAVEL", 30_000, () ->
                cat.listar().stream().anyMatch(c -> c.lsnFinal() == 95 && c.estado() == Catalogo.Estado.DURAVEL));
        esperar("manifesto com os LSN 91-95", 15_000, () -> !cat.alteradoDesdeManifesto());
        System.out.println(estado(bot));
        long versaoAntes = cat.versaoManifesto();

        // ---------------- Fase 3: falha do líder com perda do disco ----------------
        bot.parar();
        // Guardar os eventos do líder antigo fora da pasta (para o ArquivoCheck / relatório).
        Files.copy(lider.resolve("eventos-lider.txt"), base.resolve("eventos-lider-antes.txt"));
        log("lider parado; a apagar o disco exceto master.key e replicas.txt");
        List<Path> aApagar;
        try (Stream<Path> l = Files.walk(lider)) {
            aApagar = l.sorted((a, b) -> b.getNameCount() - a.getNameCount())
                    .filter(p -> !p.equals(lider))
                    .filter(p -> !p.getFileName().toString().equals("master.key")
                            && !p.getFileName().toString().equals("replicas.txt"))
                    .toList();
        }
        // No Windows, um ficheiro aberto por instantes por outro processo (antivírus, indexador)
        // não se apaga: repetir e, se não der, abortar. File.delete() falhava em silêncio e o
        // líder novo arrancava com o catálogo antigo (sem recuperação total).
        for (Path p : aApagar) {
            for (int tentativa = 1; ; tentativa++) {
                try {
                    Files.deleteIfExists(p);
                    break;
                } catch (java.io.IOException e) {
                    if (tentativa >= 30) throw new IllegalStateException("nao foi possivel apagar " + p, e);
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
        // Variante -Densaio.replicasTardias=true (incidente do ensaio manual): nenhuma réplica está
        // ligada quando o líder novo arranca e só chegam depois de ESPERA_MANIFESTO_MS. O líder
        // não pode concluir "catálogo vazio" nem apagar os chunks quando elas chegarem.
        boolean tardias = Boolean.getBoolean("ensaio.replicasTardias");
        if (tardias) {
            for (String id : List.of("B", "C", "D")) {
                procs.get(id).destroyForcibly().waitFor();
            }
            log("variante replicas tardias: B, C e D paradas antes do arranque do lider novo");
        }
        Thread.sleep(1000);
        LeaderBot novo = LeaderBot.arrancarLocal(lider);
        log("novo lider: fase=" + campo(novo, "fase"));
        novo.iniciarServicos();
        if (tardias) {
            Thread.sleep(Wire.ESPERA_MANIFESTO_MS + 8_000);
            log("replicas a chegar " + (Wire.ESPERA_MANIFESTO_MS + 8_000) + " ms depois do arranque");
            for (String id : List.of("B", "C", "D")) arrancarReplica(novo, id);
        }
        arrancarReplica(novo, "A");               // A regressa (com o manifesto antigo)
        esperar("recuperacao total terminada", 120_000, () -> {
            try { return campo(novo, "fase").toString().equals("NORMAL"); } catch (Exception e) { return false; }
        });
        Registry reg2 = (Registry) campo(novo, "registry");
        Catalogo cat2 = (Catalogo) campo(novo, "catalogo");
        esperar("excesso removido e R copias em todos", 60_000, () -> {
            int r = cat2.fatorReplicacao();
            return cat2.listar().stream().allMatch(c -> cat2.copiasNaoMortas(c.chunkId(), reg2).size() == r)
                    && pendentes(novo) == 0;
        });
        System.out.println(estado(novo));
        log("versao do manifesto antes da falha do lider: " + versaoAntes + "; agora: " + cat2.versaoManifesto());
        List<String> regs = Files.readAllLines(lider.resolve("registos.log"));
        log("registos.log reconstruido: " + regs.size() + " linhas, primeiro LSN "
                + (regs.isEmpty() ? "-" : regs.get(0).split(";")[0]) + ", ultimo "
                + (regs.isEmpty() ? "-" : regs.get(regs.size() - 1).split(";")[0]));
        System.out.println("Eventos relevantes do novo lider:");
        mostrarEventos("RECUPERACAO", "INVENTARIO-IGNORADO", "MANIFESTO-ESCOLHIDO", "MANIFESTO-IGNORADO",
                "MANIFESTO-REJEITADO", "RECUPERADO", "DELETE", "EXCESSO", "REMOVIDO", "REGRESSO",
                "COPIA_PERDIDA", "ERRO", "AVISO");
        log("chunks recuperados: " + cat2.tamanho() + "; DELETE de desconhecidos: "
                + Files.readAllLines(lider.resolve("eventos-lider.txt")).stream()
                        .filter(l -> l.contains(";DELETE;") && l.contains("desconhecido")).count());
        Registo r96 = novo.registar("ensaio", "arquivo", "depois da recuperacao");
        log("novo registo depois da recuperacao recebeu LSN " + r96.lsn());

        novo.parar();
        procs.values().forEach(Process::destroyForcibly);
        for (Process p : procs.values()) p.waitFor();

        // ---------------- Verificação a partir dos ficheiros ----------------
        List<String> argsCheck = new java.util.ArrayList<>(List.of(lider.toString()));
        for (String id : List.of("A", "B", "C", "D")) argsCheck.add(replicas.resolve("dados-" + id).toString());
        argsCheck.add(base.resolve("falhas.txt").toString());
        argsCheck.add("--referencia");
        argsCheck.add(base.resolve("eventos-lider-antes.txt").toString());
        java.io.ByteArrayOutputStream relatorio = new java.io.ByteArrayOutputStream();
        try (java.io.PrintStream ps = new java.io.PrintStream(relatorio, true, java.nio.charset.StandardCharsets.UTF_8)) {
            new ArquivoCheck(ArquivoCheck.lerArgumentos(argsCheck.toArray(String[]::new)), ps).executar();
        }
        Files.write(base.resolve("arquivocheck.txt"), relatorio.toByteArray());
        System.out.print(relatorio.toString(java.nio.charset.StandardCharsets.UTF_8));
        log("FIM");
        System.exit(0);
    }
}
