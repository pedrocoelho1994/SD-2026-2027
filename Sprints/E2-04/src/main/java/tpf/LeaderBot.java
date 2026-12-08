package tpf;

import net.dv8tion.jda.api.JDA;
import net.dv8tion.jda.api.JDABuilder;
import net.dv8tion.jda.api.entities.Guild;
import net.dv8tion.jda.api.entities.Member;
import net.dv8tion.jda.api.entities.emoji.Emoji;
import net.dv8tion.jda.api.events.interaction.command.SlashCommandInteractionEvent;
import net.dv8tion.jda.api.events.message.MessageReceivedEvent;
import net.dv8tion.jda.api.hooks.ListenerAdapter;
import net.dv8tion.jda.api.interactions.commands.OptionMapping;
import net.dv8tion.jda.api.interactions.commands.OptionType;
import net.dv8tion.jda.api.interactions.commands.build.Commands;
import net.dv8tion.jda.api.requests.GatewayIntent;

import java.io.BufferedReader;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Base64;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

public class LeaderBot extends ListenerAdapter {

    // Comandos que exigem o papel admin-arquivo
    private static final Set<String> ADMIN_COMMANDS = Set.of(
            "config", "replica-token", "replica-remover", "rajada"
    );

    private static final String ADMIN_ROLE = "admin-arquivo";
    private static final String ARQUIVO_CHANNEL = "arquivo";

    private final Path dataDir;
    private final Path seladosDir;
    private final byte[] masterKey;
    private final Path eventosPath;
    private FileChannel registosChannel;   // E2-04: reaberto depois da recuperação total
    private final ScheduledExecutorService scheduler;
    // Gestão das réplicas e da capacidade de armazenamento
    private final Registry registry = new Registry();

    // Seleção de réplicas para armazenamento de chunks
    private final Set<String> revogadas = new java.util.HashSet<>();
    private final Map<String, Set<String>> tentadas = new java.util.HashMap<>();
    private final Catalogo catalogo;
    private final Map<String, Map<String, Long>> pendentes = new java.util.HashMap<>();
    private final Map<String, Integer> rondas = new java.util.HashMap<>();

    // Monitorização individual dos heartbeats das réplicas
    private final Map<String, HeartbeatMonitor> heartbeatMonitors =
            new ConcurrentHashMap<>();

    // Servidor de comunicação com as réplicas
    private final PubSubHub pubSubHub;
    private long ultimoLsn;
    private Chunk chunkAtual;
    private ScheduledFuture<?> selagemFuture;

    // E2-04 - Reconciliador e pedidos FETCH à espera de DATA
    private final Reconciler reconciler;
    private final Recovery recovery;
    private final Map<String, CompletableFuture<Wire.Data>> pedidosFetch = new ConcurrentHashMap<>();
    // Réplicas que passaram a MORTA e ainda não voltaram a enviar INVENTARIO (para REGRESSO).
    private final Set<String> mortas = ConcurrentHashMap.newKeySet();
    // Versão do manifesto que cada réplica anuncia no HB (5.º campo).
    private final Map<String, Long> versoesManifesto = new ConcurrentHashMap<>();

    // E2-04 - Recuperação total. Em AGUARDA_MANIFESTO os INVENTARIO são ignorados (o catálogo
    // ainda está vazio e o onInventario apagaria tudo); em RECONSTRUINDO já são aplicados. Em
    // ambas, o reconciliador está parado e as escritas bloqueadas.
    enum Fase { NORMAL, AGUARDA_MANIFESTO, RECONSTRUINDO }
    private volatile Fase fase = Fase.NORMAL;
    private volatile boolean aRecolherManifestos;
    private volatile boolean replicasComDados;
    // Réplicas que já responderam (INVENTARIO ou MANIFESTO) desde o arranque: maioria na recuperação.
    private final Set<String> responderam = ConcurrentHashMap.newKeySet();
    // Réplicas cujo INVENTARIO chegou antes do primeiro HB (versão do manifesto desconhecida) e
    // que tinham chunks desconhecidos: pede-se novo INVENTARIO quando o HB chegar.
    private final Set<String> inventarioRepetir = ConcurrentHashMap.newKeySet();
    private final java.util.List<Recovery.ManifestoRecebido> manifestosRecebidos =
            java.util.Collections.synchronizedList(new java.util.ArrayList<>());
    private static final Set<String> COMANDOS_ESCRITA = Set.of("registar", "rajada", "config", "recuperar");
    // Pior tempo (ns) que uma decisão de reparação segurou o monitor do líder.
    private final java.util.concurrent.atomic.AtomicLong maxDecisaoNs =
            new java.util.concurrent.atomic.AtomicLong();

    public LeaderBot(Path dataDir, byte[] masterKey) throws IOException {
        this.dataDir = dataDir;
        this.seladosDir = dataDir.resolve("selados");
        this.masterKey = masterKey;
        Files.createDirectories(dataDir);
        Files.createDirectories(seladosDir);
        this.catalogo = new Catalogo(dataDir.resolve("catalogo.txt"));

        Path registosPath = dataDir.resolve("registos.log");
        this.eventosPath = dataDir.resolve("eventos-lider.txt");
        // E2-04: o R guardado no cabeçalho do catalogo.txt ganha à configuração local.
        if (catalogo.fatorReplicacao() != Wire.R) {
            registarEvento("AVISO", "R guardado no catalogo (" + catalogo.fatorReplicacao()
                    + ") difere de -Dtpf.R (" + Wire.R + "); usado o guardado");
        }
        this.ultimoLsn = carregarUltimoLsn(registosPath);
        // E2-04: nunca reutilizar um LSN que já está num chunk do catálogo. Se o registos.log se
        // perdeu (ou ficou atrás) mas o catálogo sobreviveu, retomar depois do último LSN selado.
        long ultimoNoCatalogo = catalogo.listar().stream()
                .mapToLong(Catalogo.ChunkInfo::lsnFinal).max().orElse(0L);
        if (ultimoNoCatalogo > ultimoLsn) {
            registarEvento("AVISO", "registos.log termina no LSN " + ultimoLsn + " mas o catalogo vai ate "
                    + ultimoNoCatalogo + "; numeracao retomada em " + (ultimoNoCatalogo + 1));
            this.ultimoLsn = ultimoNoCatalogo;
        }
        this.registosChannel = FileChannel.open(
                registosPath,
                StandardOpenOption.CREATE,
                StandardOpenOption.WRITE,
                StandardOpenOption.APPEND
        );
        this.scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "chunk-selagem-timer");
            t.setDaemon(true);
            return t;
        });
        // Inicializar o servidor PubSub e recuperar as identidades das réplicas
        this.pubSubHub = new PubSubHub(
                Wire.PORTO,
                dataDir.resolve("replicas.txt"),
                this::processarMensagemReplica
        );
        LiderReconciler ligacao = new LiderReconciler();
        this.reconciler = new Reconciler(catalogo, registry, masterKey, ligacao,
                new Desafios(dataDir.resolve("desafios.txt")));
        this.recovery = new Recovery(catalogo, registry, heartbeatMonitors, masterKey, ligacao);
    }

    /**
     * E2-04 - Arranque local (sem Discord): carrega/gera a master.key e decide se é preciso
     * uma recuperação total (master.key existe mas catalogo.txt não).
     */
    static LeaderBot arrancarLocal(Path dataDir) throws Exception {
        boolean tinhaChave = Files.exists(dataDir.resolve("master.key"));
        boolean semCatalogo = !Files.exists(dataDir.resolve("catalogo.txt"));
        byte[] masterKey = ChunkCrypto.loadOrCreateMasterKey(dataDir.resolve("master.key"));
        LeaderBot bot = new LeaderBot(dataDir, masterKey);
        if (!tinhaChave) {
            // Primeiro arranque: criar já o catalogo.txt (vazio, com cabeçalho), para que um
            // reinício antes da primeira selagem não seja confundido com perda do disco.
            bot.catalogo.gravarAtomico();
        } else if (semCatalogo) {
            bot.fase = Fase.AGUARDA_MANIFESTO;
        }
        return bot;
    }

    /** E2-04 - Arranca o hub, o detetor de falhas e o reconciliador (ou a recuperação total). */
    void iniciarServicos() {
        pubSubHub.start();
        scheduler.scheduleAtFixedRate(this::atualizarEstadosReplicas,
                Wire.PERIODO_HB_MS, Wire.PERIODO_HB_MS, TimeUnit.MILLISECONDS);
        if (fase == Fase.NORMAL) {
            reconciler.iniciar();
        } else {
            Thread t = new Thread(this::executarRecuperacaoTotal, "recuperacao-total");
            t.setDaemon(true);
            t.start();
        }
    }

    /** Para os serviços (usado nos ensaios para simular a falha do líder). */
    void parar() throws Exception {
        reconciler.parar();
        scheduler.shutdownNow();
        // Esperar que uma ronda ou selagem em curso termine, para nada escrever depois de parar.
        scheduler.awaitTermination(5, TimeUnit.SECONDS);
        pubSubHub.stop();
        registosChannel.close();
    }

    public static void main(String[] args) throws InterruptedException {
        // 1. Validar parâmetros Wire e carregar/gerar master.key + estado local antes de ligar o Discord
        Path dataDir = Path.of("dados-lider");
        LeaderBot bot;
        try {
            bot = arrancarLocal(dataDir);
            System.out.println("Estado local pronto (CHUNK_MAX_BYTES=" + Wire.CHUNK_MAX_BYTES
                    + ", ultimoLsn=" + bot.ultimoLsn + ", fase=" + bot.fase + ")");
        } catch (Exception e) {
            System.err.println("ERRO FATAL no arranque local: " + e.getMessage());
            return;
        }

        // 2. Ler as variáveis de ambiente estritamente do launch.json
        String token = System.getenv("DISCORD_TOKEN");
        String guildId = System.getenv("DISCORD_GUILD_ID");

        // Verificação de segurança (se falhar, nao arranca)
        if (token == null || token.isBlank()) {
            System.err.println("ERRO FATAL: Variavel DISCORD_TOKEN nao definida no launch.json.");
            return;
        }
        if (guildId == null || guildId.isBlank()) {
            System.err.println("ERRO FATAL: Variavel DISCORD_GUILD_ID nao definida no launch.json.");
            return;
        }

        // 3. Construir o JDA com os Intents necessários
        JDA jda = JDABuilder.createDefault(token)
                .enableIntents(GatewayIntent.MESSAGE_CONTENT, GatewayIntent.GUILD_MESSAGES)
                .addEventListeners(bot)
                .build();

        jda.awaitReady();
        System.out.println("Bot ligado como " + jda.getSelfUser().getName());

        // 4. Registar os comandos no servidor de teste (Guild Commands)
        Guild guild = jda.getGuildById(guildId);
        if (guild == null) {
            System.err.println("ERRO: servidor nao encontrado. Verifica o Guild ID.");
            return;
        }

        bot.iniciarServicos();

        guild.updateCommands().addCommands(
                Commands.slash("registar", "Registar um texto")
                        .addOption(OptionType.STRING, "texto", "Texto a registar", true),
                Commands.slash("estado", "Ver estado do sistema"),
                Commands.slash("config", "Configurar parâmetro r")
                        .addOption(OptionType.INTEGER, "r", "Valor de r", true),
                Commands.slash("recuperar", "Recuperar intervalo de LSN")
                        .addOption(OptionType.INTEGER, "de", "LSN inicial", true)
                        .addOption(OptionType.INTEGER, "ate", "LSN final", true),
                Commands.slash("replica-token", "Gerar token para nova réplica"),
                Commands.slash("replica-remover", "Remover réplica")
                        .addOption(OptionType.STRING, "id", "ID da réplica", true),
                Commands.slash("rajada", "Injetar registos sintéticos")
                        .addOption(OptionType.INTEGER, "n", "Número de registos", true)
                        .addOption(OptionType.INTEGER, "intervalo", "Intervalo entre registos (ms)", true)
        ).queue(
                success -> System.out.println("✅ Comandos registados com sucesso no servidor " + guild.getName()),
                error -> System.err.println("❌ ERRO CRITICO ao registar comandos: " + error.getMessage())
        );
    }

    private synchronized void processarMensagemReplica(String id, String mensagem) {
        String[] p = mensagem.split(";", -1);
        try {
            if (revogadas.contains(id)) return;
            // E2-04: a resposta MANIFESTO não tem campo <replica>; usa-se o id autenticado da ligação.
            if (p[0].equals("MANIFESTO")) {
                responderam.add(id);
                if (aRecolherManifestos) {
                    manifestosRecebidos.add(new Recovery.ManifestoRecebido(id, Wire.Manifesto.decode(mensagem)));
                }
                return;
            }
            if (p.length < 2 || !id.equals(p[1])) {
                if (p[0].equals("ACK")) registarEvento("ACK-REJEITADO", id + " identidade invalida");
                return;
            }
            switch (p[0]) {
                case "HB" -> {
                    // E2-04: o HB passa a trazer <versaoManifesto> (5 campos).
                    if (p.length != 4 && p.length != 5) return;
                    var anterior = registry.obter(id);
                    registry.registar(id, Long.parseLong(p[3]), Long.parseLong(p[2]));
                    if (p.length == 5 && versoesManifesto.put(id, Long.parseLong(p[4])) == null
                            && inventarioRepetir.remove(id)) {
                        // Primeiro HB desta réplica: já se sabe a versão do manifesto dela, por
                        // isso pede-se de novo o INVENTARIO que ficou com DELETE adiados.
                        pubSubHub.publish(Wire.topicoReplica(id),
                                new Wire.PedidoInventario(java.util.UUID.randomUUID().toString()).encode());
                    }
                    long agora = System.currentTimeMillis();
                    heartbeatMonitors.computeIfAbsent(id, k -> new HeartbeatMonitor(agora)).onHeartbeat(agora);
                    if (anterior.isPresent() && anterior.get().estado() != Registry.Estado.VIVA)
                        registarEvento("ESTADO", id + " " + anterior.get().estado() + " -> VIVA");
                }
                case "ACK" -> {
                    String chunkId = p.length > 2 ? p[2] : "?";
                    var reservas = pendentes.get(chunkId);
                    if (p.length != 4 || !chunkId.equals(p[3]) || reservas == null || !reservas.containsKey(id)) {
                        registarEvento("ACK-REJEITADO", chunkId + " " + id + " hash ou reserva invalida");
                        return;
                    }
                    var antes = catalogo.obter(chunkId).orElseThrow();
                    if (!catalogo.confirmar(chunkId, id)) return;
                    long bytes = reservas.remove(id);
                    if (!registry.confirmarReserva(id, bytes)) registry.libertarReserva(id, bytes);
                    // E2-04: todos os ACK chegaram -> a reparação deixa de estar "em curso" já,
                    // sem esperar pelo timer (o expirarReservas vê que já não é o mesmo mapa).
                    if (reservas.isEmpty()) pendentes.remove(chunkId);
                    var depois = catalogo.obter(chunkId).orElseThrow();
                    registarEvento("ACK", chunkId + " " + id);
                    reconciler.copiaConfirmada(chunkId, id);
                    // DURAVEL definitivo (decisão do Tiago): o evento só sai na primeira vez. Uma
                    // reparação depois de COPIA_PERDIDA/POSSE_FALHOU não o repete.
                    if (antes.estado() != Catalogo.Estado.DURAVEL && depois.estado() == Catalogo.Estado.DURAVEL)
                        registarEvento("DURAVEL", chunkId);
                }
                case "DATA" -> {
                    // E2-04: resposta a um FETCH; entrega a quem está à espera (fora do monitor).
                    var dados = Wire.Data.decode(mensagem);
                    var pedido = pedidosFetch.get(dados.pedido());
                    if (pedido != null) pedido.complete(dados);
                }
                case "INVENTARIO" -> {
                    // E2-04: INVENTARIO;<replica>;<pedido>;<n>;<ids>
                    var inv = Wire.Inventario.decode(mensagem);
                    responderam.add(id);
                    if (fase == Fase.AGUARDA_MANIFESTO) {
                        // Catálogo ainda vazio: aplicar este INVENTARIO apagaria tudo.
                        if (!inv.chunkIds().isEmpty()) replicasComDados = true;
                        registarEvento("INVENTARIO-IGNORADO", id + " " + inv.chunkIds().size()
                                + " chunks (recuperacao em curso)");
                        // Réplica que ligou depois da difusão MANIFESTO?: perguntar-lhe diretamente.
                        if (aRecolherManifestos) pubSubHub.publish(Wire.topicoReplica(id),
                                new Wire.PedidoManifesto(java.util.UUID.randomUUID().toString()).encode());
                        return;
                    }
                    // COPIA_PERDIDA só em estado normal (decisão do Tiago).
                    int adiados = reconciler.onInventario(id, inv.chunkIds(), mortas.remove(id),
                            fase == Fase.NORMAL);
                    if (adiados > 0 && !versoesManifesto.containsKey(id)) inventarioRepetir.add(id);
                }
                case "POSSE" -> reconciler.onPosse(id, Wire.Posse.decode(mensagem));
                default -> { }
            }
        } catch (IOException | RuntimeException e) {
            System.err.println("Mensagem invalida de " + id + ": " + e.getMessage());
        }
    }

    private synchronized void atualizarEstadosReplicas() {
        long agora = System.currentTimeMillis();
        heartbeatMonitors.forEach((id, monitor) -> {
            var anterior = registry.obter(id);
            var estado = Registry.Estado.valueOf(monitor.atualizarEstado(agora).name());
            registry.atualizarEstado(id, estado);
            if (estado == Registry.Estado.MORTA) mortas.add(id);   // E2-04: REGRESSO
            if (anterior.isPresent() && anterior.get().estado() != estado) {
                try { registarEvento("ESTADO", id + " " + anterior.get().estado() + " -> " + estado); }
                catch (IOException e) { System.err.println(e.getMessage()); }
            }
        });
    }

    private synchronized void distribuirChunk(Catalogo.ChunkInfo info) throws IOException {
        distribuirChunk(info, info.replicasConfirmadas(), null);
    }

    /**
     * E2-04: versão usada também pelo reconciliador.
     * @param copias cópias que contam (na reparação: só réplicas não MORTA)
     * @param origem null na distribuição inicial; "selados" ou a réplica de origem na reparação
     * @return número de STORE enviados
     */
    private synchronized int distribuirChunk(Catalogo.ChunkInfo info, Set<String> copias,
            String origem) throws IOException {
        String chunkId = info.chunkId();
        int faltam = info.fatorReplicacao() - copias.size();
        if (faltam <= 0 || pendentes.containsKey(chunkId) || rondas.getOrDefault(chunkId, 0) >= Wire.MAX_RONDAS) return 0;
        byte[] hdr = Files.readAllBytes(seladosDir.resolve(chunkId + ".hdr"));
        byte[] bin = Files.readAllBytes(seladosDir.resolve(chunkId + ".bin"));
        String mensagem = "STORE;" + chunkId + ";" + Base64.getEncoder().encodeToString(hdr)
                + ";" + Base64.getEncoder().encodeToString(bin);
        Set<String> anteriores = tentadas.computeIfAbsent(chunkId, k -> new java.util.HashSet<>());
        Set<String> excluir = new java.util.HashSet<>(anteriores);
        excluir.addAll(info.replicasConfirmadas());
        excluir.addAll(revogadas);
        var escolhidas = registry.reserveAndChoose(chunkId, bin.length, faltam, excluir);
        int ronda = rondas.merge(chunkId, 1, Integer::sum);
        Map<String, Long> reservas = new java.util.HashMap<>();
        for (String id : escolhidas) reservas.put(id, (long) bin.length);
        anteriores.addAll(escolhidas);
        pendentes.put(chunkId, reservas);
        scheduler.schedule(() -> expirarReservas(chunkId, reservas), Wire.ACK_TIMEOUT_MS, TimeUnit.MILLISECONDS);
        registarEvento("RONDA", chunkId + " " + ronda);
        if (escolhidas.size() < faltam) registarEvento("SUBREPLICADO", chunkId + " " + (info.numeroConfirmacoes()+escolhidas.size()) + "/" + info.fatorReplicacao());
        for (String id : escolhidas) {
            pubSubHub.publish(Wire.topicoReplica(id), mensagem);
            registarEvento("STORE", chunkId + " -> " + id);
            if (origem != null) registarEvento("REPARACAO", chunkId + ";" + origem + ";" + id);
        }
        return escolhidas.size();
    }

    // =========================================================
    // E2-04 - Ligação ao reconciliador
    // =========================================================

    private final class LiderReconciler implements Reconciler.Lider, Recovery.Total {

        // ---- Recovery.Total (recuperação total) ----

        @Override
        public java.util.List<Recovery.ManifestoRecebido> recolherManifestos(long esperaMs) {
            manifestosRecebidos.clear();
            aRecolherManifestos = true;
            try {
                pubSubHub.publish(Wire.TOPICO_CTL,
                        new Wire.PedidoManifesto(java.util.UUID.randomUUID().toString()).encode());
                esperar(esperaMs);
            } finally {
                aRecolherManifestos = false;
            }
            synchronized (manifestosRecebidos) {
                return java.util.List.copyOf(manifestosRecebidos);
            }
        }

        @Override
        public boolean replicasComDados() {
            return replicasComDados;
        }

        @Override
        public int replicasConhecidas() {
            return pubSubHub.replicasRegistadas().size();
        }

        @Override
        public int replicasQueResponderam() {
            Set<String> registadas = pubSubHub.replicasRegistadas();
            return (int) responderam.stream().filter(registadas::contains).count();
        }

        @Override
        public long versaoManifestoDe(String replica) {
            return versoesManifesto.getOrDefault(replica, -1L);
        }

        @Override
        public void catalogoReconstruido() {
            fase = Fase.RECONSTRUINDO;
        }

        @Override
        public void pedirInventarios() {
            pubSubHub.publish(Wire.TOPICO_CTL,
                    new Wire.PedidoInventario(java.util.UUID.randomUUID().toString()).encode());
        }

        @Override
        public void guardarChunk(Recovery.ChunkObtido chunk) {
            guardarLocal(chunk.dados());
            String id = chunk.dados().chunkId();
            if (reconciler.desafios().restantes(id) == 0) {
                reconciler.desafios().gerar(id, chunk.dados().dados());
            }
        }

        @Override
        public void reescreverRegistos(java.util.List<Registo> registos, long ultimo) {
            synchronized (LeaderBot.this) {
                try {
                    Path registosPath = dataDir.resolve("registos.log");
                    registosChannel.close();
                    StringBuilder sb = new StringBuilder();
                    for (Registo r : registos) {
                        sb.append(r.lsn()).append(';').append(r.instante()).append(';').append(r.autor())
                                .append(';').append(r.canal()).append(';')
                                .append(Base64.getEncoder().encodeToString(r.texto().getBytes(StandardCharsets.UTF_8)))
                                .append('\n');
                    }
                    Catalogo.gravarDuravel(registosPath, sb.toString().getBytes(StandardCharsets.UTF_8));
                    registosChannel = FileChannel.open(registosPath, StandardOpenOption.CREATE,
                            StandardOpenOption.WRITE, StandardOpenOption.APPEND);
                    ultimoLsn = ultimo;
                } catch (IOException e) {
                    throw new java.io.UncheckedIOException(e);
                }
            }
        }

        @Override
        public void esperar(long ms) {
            try {
                Thread.sleep(ms);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }

        // ---- Reconciler.Lider e Recovery.Fonte ----

        @Override
        public int reparar(String chunkId, java.util.function.Supplier<Set<String>> copiasValidas,
                String origem) {
            synchronized (LeaderBot.this) {
                long t0 = System.nanoTime();
                try {
                    // Tudo relido dentro do monitor: nenhum ACK está a meio (o handler do ACK
                    // corre sob este monitor), por isso catálogo, pendentes e cópias são
                    // coerentes entre si. O que a ronda viu fora do lock pode estar velho.
                    if (pendentes.containsKey(chunkId)) return 0;
                    var atual = catalogo.obter(chunkId);
                    if (atual.isEmpty()) return 0;
                    Catalogo.ChunkInfo info = atual.get();
                    Set<String> validas = copiasValidas.get();
                    if (validas.size() >= info.fatorReplicacao()) return 0;   // já reparado entretanto
                    // Nova reparação: os limites da distribuição inicial (MAX_RONDAS e
                    // réplicas já tentadas) recomeçam, senão o chunk ficava bloqueado.
                    tentadas.remove(chunkId);
                    rondas.remove(chunkId);
                    return distribuirChunk(info, validas, origem);
                } catch (IOException | RuntimeException e) {
                    evento("ERRO", "reparacao " + chunkId + ": " + e.getMessage());
                    return 0;
                } finally {
                    maxDecisaoNs.accumulateAndGet(System.nanoTime() - t0, Math::max);
                }
            }
        }

        @Override
        public <T> T sobMonitor(java.util.function.Supplier<T> decisao) {
            synchronized (LeaderBot.this) {
                long t0 = System.nanoTime();
                try {
                    return decisao.get();
                } finally {
                    maxDecisaoNs.accumulateAndGet(System.nanoTime() - t0, Math::max);
                }
            }
        }

        @Override
        public boolean pendente(String chunkId) {
            synchronized (LeaderBot.this) {
                return pendentes.containsKey(chunkId);
            }
        }

        @Override
        public boolean temBytesLocais(String chunkId) {
            return Files.isRegularFile(seladosDir.resolve(chunkId + ".bin"))
                    && Files.isRegularFile(seladosDir.resolve(chunkId + ".hdr"));
        }

        @Override
        public java.util.Optional<Wire.Data> fetch(String replica, String chunkId, long timeoutMs) {
            String pedido = java.util.UUID.randomUUID().toString();
            CompletableFuture<Wire.Data> futuro = new CompletableFuture<>();
            pedidosFetch.put(pedido, futuro);
            try {
                pubSubHub.publish(Wire.topicoReplica(replica), new Wire.Fetch(pedido, chunkId).encode());
                Wire.Data d = futuro.get(timeoutMs, TimeUnit.MILLISECONDS);
                if (!d.replica().equals(replica) || !d.chunkId().equals(chunkId)) {
                    return java.util.Optional.empty();
                }
                return java.util.Optional.of(d);
            } catch (java.util.concurrent.TimeoutException | java.util.concurrent.ExecutionException e) {
                return java.util.Optional.empty();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return java.util.Optional.empty();
            } finally {
                pedidosFetch.remove(pedido);
            }
        }

        @Override
        public void guardarLocal(Wire.Data d) {
            String hdr = ChunkCrypto.formatHeader(new Sealed(d.chunkId(), d.versaoChave(),
                    d.salt(), d.nonce(), d.dados())) + "\n";
            Catalogo.gravarDuravel(seladosDir.resolve(d.chunkId() + ".bin"), d.dados());
            Catalogo.gravarDuravel(seladosDir.resolve(d.chunkId() + ".hdr"),
                    hdr.getBytes(StandardCharsets.UTF_8));
        }

        @Override
        public java.util.Optional<byte[]> lerLocal(String chunkId) {
            try {
                Path bin = seladosDir.resolve(chunkId + ".bin");
                return Files.isRegularFile(bin)
                        ? java.util.Optional.of(Files.readAllBytes(bin))
                        : java.util.Optional.empty();
            } catch (IOException e) {
                return java.util.Optional.empty();
            }
        }

        @Override
        public void enviar(String topico, String mensagem) {
            pubSubHub.publish(topico, mensagem);
        }

        @Override
        public void evento(String tipo, String detalhe) {
            try {
                registarEvento(tipo, detalhe);
            } catch (IOException e) {
                System.err.println("Erro a registar evento " + tipo + ": " + e.getMessage());
            }
        }
    }

    private synchronized void expirarReservas(String chunkId, Map<String, Long> reservas) {
        if (pendentes.get(chunkId) != reservas) return;
        reservas.forEach((id, bytes) -> registry.libertarReserva(id, bytes));
        pendentes.remove(chunkId);
        try {
            var info = catalogo.obter(chunkId).orElseThrow();
            if (info.numeroConfirmacoes() < info.fatorReplicacao()) {
                registarEvento("SUBREPLICADO", chunkId + " " + info.numeroConfirmacoes() + "/" + info.fatorReplicacao());
                distribuirChunk(info);
            }
        } catch (IOException | RuntimeException e) { System.err.println("Erro na ronda: " + e.getMessage()); }
    }

    private static long carregarUltimoLsn(Path logPath) throws IOException {
        if (Files.notExists(logPath)) {
            return 0L;
        }

        long maxLsn = 0L;
        try (BufferedReader reader = Files.newBufferedReader(logPath, StandardCharsets.UTF_8)) {
            String linha;
            while ((linha = reader.readLine()) != null) {
                if (linha.isBlank()) {
                    continue;
                }
                String[] partes = linha.split(";", 2);
                long lsn = Long.parseLong(partes[0].trim());
                if (lsn > maxLsn) {
                    maxLsn = lsn;
                }
            }
        }
        return maxLsn;
    }

    public synchronized Registo registar(String autor, String canal, String texto) throws IOException {
        long proximoLsn = ultimoLsn + 1;
        Instant agora = Instant.now().truncatedTo(ChronoUnit.MILLIS);
        Registo registo = new Registo(proximoLsn, agora, autor, canal, texto);

        String textoB64 = Base64.getEncoder().encodeToString(texto.getBytes(StandardCharsets.UTF_8));
        String linhaLog = proximoLsn + ";" + agora + ";" + autor + ";" + canal + ";" + textoB64 + "\n";

        ByteBuffer buf = ByteBuffer.wrap(linhaLog.getBytes(StandardCharsets.UTF_8));
        while (buf.hasRemaining()) {
            registosChannel.write(buf);
        }
        registosChannel.force(true);
        this.ultimoLsn = proximoLsn;

        registarEvento("REGISTO", "lsn=" + proximoLsn + " canal=" + canal + " autor=" + autor);

        adicionarAoChunk(registo);

        return registo;
    }

    private synchronized void adicionarAoChunk(Registo registo) throws IOException {
        if (chunkAtual == null) {
            chunkAtual = new Chunk();
            final Chunk chunkAlvo = chunkAtual;
            selagemFuture = scheduler.schedule(() -> {
                try {
                    selarChunk(chunkAlvo);
                } catch (Exception e) {
                    System.err.println("Erro ao selar chunk por timer: " + e.getMessage());
                }
            }, Wire.SELAGEM_MS, TimeUnit.MILLISECONDS);
        }

        chunkAtual.adicionar(registo);

        if (chunkAtual.getTamanhoBruto() >= Wire.CHUNK_MAX_BYTES) {
            selarChunk(chunkAtual);
        }
    }

    private synchronized void selarChunk(Chunk chunkAlvo) throws IOException {
        if (chunkAtual == null || chunkAtual != chunkAlvo || chunkAtual.isSelado() || chunkAtual.estaVazio()) {
            return;
        }
        if (selagemFuture != null) {
            selagemFuture.cancel(false);
            selagemFuture = null;
        }

        Chunk chunkParaSelar = chunkAtual;
        chunkParaSelar.selar();
        chunkAtual = null;

        byte[] plaintextPadded = chunkParaSelar.serializar(Wire.PAD_BYTES);
        try {
            Sealed sealed = ChunkCrypto.seal(plaintextPadded, masterKey);
            Path binPath = seladosDir.resolve(sealed.chunkId() + ".bin");
            Path hdrPath = seladosDir.resolve(sealed.chunkId() + ".hdr");

            Files.write(binPath, sealed.ciphertext());
            // E2-04: desafios de posse pré-calculados no momento da selagem. São opcionais aqui:
            // se a escrita do desafios.txt falhar, a selagem continua (o reconciliador gera mais a
            // partir dos bytes em selados/ quando se esgotarem). Uma exceção neste ponto perdia o
            // chunk: chunkAtual já é null e os registos nunca seriam selados.
            try {
                reconciler.desafios().gerar(sealed.chunkId(), sealed.ciphertext());
            } catch (RuntimeException e) {
                registarEvento("AVISO", "desafios de " + sealed.chunkId() + " nao gerados: " + e.getMessage());
            }
            Files.writeString(hdrPath, ChunkCrypto.formatHeader(sealed) + "\n", StandardCharsets.UTF_8);

            long lsnInicial = chunkParaSelar.getLsnInicial();
            long lsnFinal = chunkParaSelar.getLsnFinal();
            registarEvento(
                    "SELADO",
                    "chunkId=" + sealed.chunkId()
                            + " lsn=" + lsnInicial + "-" + lsnFinal
                            + " tamanho=" + plaintextPadded.length
            );
            catalogo.registar(sealed.chunkId(), lsnInicial, lsnFinal,
                    sealed.ciphertext().length, catalogo.fatorReplicacao()); // E2-04: R atual (/config r)
            distribuirChunk(catalogo.obter(sealed.chunkId()).orElseThrow());
            System.out.println("Chunk selado [lsn " + lsnInicial + "-" + lsnFinal
                    + "] id=" + sealed.chunkId() + " plaintext=" + plaintextPadded.length
                    + "B bin=" + sealed.ciphertext().length + "B");
        } catch (java.security.GeneralSecurityException e) {
            throw new IOException("Falha ao cifrar chunk: " + e.getMessage(), e);
        }
    }

    private synchronized void registarEvento(String evento, String detalhe) throws IOException {
        String linha = Instant.now() + ";" + evento + ";" + detalhe + "\n";
        Files.writeString(
                eventosPath,
                linha,
                StandardCharsets.UTF_8,
                StandardOpenOption.CREATE,
                StandardOpenOption.APPEND
        );
    }

    @Override
    public synchronized void onSlashCommandInteraction(SlashCommandInteractionEvent event) {
        String comando = event.getName();

        // E2-04: durante a recuperação total só a leitura (/estado) fica disponível.
        if (fase != Fase.NORMAL && COMANDOS_ESCRITA.contains(comando)) {
            event.reply("⏳ Líder em recuperação total (" + fase + "). Só `/estado` está disponível.")
                    .setEphemeral(true).queue();
            return;
        }

        // Validação específica para /recuperar
        if (comando.equals("recuperar")) {
            long de = event.getOption("de").getAsLong();
            long ate = event.getOption("ate").getAsLong();
            if (de > ate) {
                event.reply("❌ Intervalo invalido: `de` (" + de + ") é maior que `ate` (" + ate + ").")
                        .setEphemeral(true).queue();
                return;
            }
            if (de <= 0) {
                event.reply("❌ Intervalo invalido: os LSN começam em 1.").setEphemeral(true).queue();
                return;
            }
            handleRecuperar(event, de, ate);   // E2-04
            return;
        }

        // Verificação de permissões para comandos de admin
        if (ADMIN_COMMANDS.contains(comando) && !temPapelAdmin(event.getMember())) {
            event.reply("❌ Nao tens o papel `" + ADMIN_ROLE + "` para executar este comando.")
                    .setEphemeral(true)
                    .queue();
            System.out.println("Comando /" + comando + " recusado a " + event.getUser().getName()
                    + " (sem papel admin)");
            return;
        }

        if (comando.equals("config")) {
            handleConfigR(event);   // E2-04
            return;
        }

        if (comando.equals("registar")) {
            String autor = event.getUser().getName();
            String texto = event.getOption("texto").getAsString();
            try {
                Registo registo = registar(autor, "registar", texto);
                event.reply("✅ Registado com LSN `" + registo.lsn() + "`.").setEphemeral(true).queue();
            } catch (IOException e) {
                event.reply("❌ Erro ao gravar registo: " + e.getMessage()).setEphemeral(true).queue();
            }
            return;
        }

        if (comando.equals("rajada")) {
            handleRajada(event);
            return;
        }

        if (comando.equals("replica-token")) {
            event.reply("Token: `" + pubSubHub.gerarToken() + "`")
                    .setEphemeral(true).queue();
            return;
        }

        if (comando.equals("replica-remover")) {
            String id = event.getOption("id").getAsString();
            try {
                if (pubSubHub.removerReplica(id)) {
                    revogadas.add(id);
                    heartbeatMonitors.remove(id);
                    registry.atualizarEstado(id, Registry.Estado.MORTA);
                    event.reply("Replica revogada: " + id).setEphemeral(true).queue();
                } else event.reply("Replica desconhecida.").setEphemeral(true).queue();
            } catch (IOException e) { event.reply("Erro: " + e.getMessage()).setEphemeral(true).queue(); }
            return;
        }
        if (comando.equals("estado")) {
            String respostaEstado = textoEstado();
            if (respostaEstado.length() > 1900) respostaEstado = respostaEstado.substring(0, 1900) + "...";
            event.reply(respostaEstado).setEphemeral(true).queue();
            return;
        }

        // Handler provisório para os restantes comandos
        StringBuilder resposta = new StringBuilder("✅ Comando `/" + comando + "` recebido. Args: ");

        if (event.getOptions().isEmpty()) {
            resposta.append("(nenhum)");
        } else {
            event.getOptions().forEach(opt ->
                    resposta.append(opt.getName()).append("=").append(opt.getAsString()).append(" ")
            );
        }
        resposta.append("— ainda não implementado.");

        event.reply(resposta.toString()).setEphemeral(true).queue();
        System.out.println("Slash Command: /" + comando + " por " + event.getUser().getName());
    }

    /**
     * E2-04 - /config r <n>: altera R em execução. R é estado do catálogo (decisão do grupo):
     * fica no cabeçalho do catalogo.txt, provoca um manifesto novo e o reconciliador converge
     * sozinho (repara se R subiu, remove excesso se R desceu).
     */
    private void handleConfigR(SlashCommandInteractionEvent event) {
        int n = event.getOption("r", 0, OptionMapping::getAsInt);
        event.reply(configurarR(n)).setEphemeral(true).queue();
    }

    /** Lógica do /config r, partilhada com o líder sem Discord dos ensaios (LiderLocal). */
    String configurarR(int n) {
        long identidades = registry.listar().stream()
                .filter(r -> !revogadas.contains(r.replicaId())).count();
        if (n < Wire.W_MIN) {
            return "❌ R tem de ser pelo menos W_MIN = " + Wire.W_MIN + ".";
        }
        if (n > identidades) {
            return "❌ R = " + n + " é maior do que o número de réplicas conhecidas (" + identidades
                    + "): nunca convergiria.";
        }
        int anterior = catalogo.fatorReplicacao();
        try {
            catalogo.definirFatorReplicacao(n);
            registarEvento("CONFIG", "R " + anterior + " -> " + n);
            return "✅ R alterado de " + anterior + " para " + n + ". O reconciliador vai "
                    + (n > anterior ? "repor cópias" : n < anterior ? "remover o excesso" : "manter tudo")
                    + "; acompanha em `/estado`.";
        } catch (RuntimeException | IOException e) {
            return "❌ Erro ao alterar R: " + e.getMessage();
        }
    }

    /** Para os ensaios sem Discord: token de uso único para uma réplica nova. */
    String gerarTokenReplica() {
        return pubSubHub.gerarToken();
    }

    /** Para os ensaios sem Discord: o líder já saiu da recuperação total? */
    boolean emFaseNormal() {
        return fase == Fase.NORMAL;
    }

    /** E2-04 - Texto do /estado (réplicas, manifesto, cópias por chunk, reparações em curso). */
    synchronized String textoEstado() {
        StringBuilder e = new StringBuilder();
        if (fase != Fase.NORMAL) e.append("⏳ RECUPERANDO (").append(fase).append(")\n\n");
        int r = catalogo.fatorReplicacao();
        e.append("R=").append(r).append(" | W_MIN=").append(Wire.W_MIN)
                .append(" | manifesto v").append(catalogo.versaoManifesto()).append("\n\n");

        e.append("Replicas:\n");
        for (Registry.ReplicaInfo replica : registry.listar()) {
            if (revogadas.contains(replica.replicaId())) continue;
            String id = replica.replicaId();
            long copias = catalogo.listar().stream().filter(c -> c.replicasConfirmadas().contains(id)).count();
            HeartbeatMonitor m = heartbeatMonitors.get(id);
            long atraso = m == null ? -1 : m.atrasoMedioMs();
            e.append(id.length() > 12 ? id.substring(0, 12) : id).append(": ").append(replica.estado())
                    .append(" | usados=").append(replica.utilizado()).append("/").append(replica.quota())
                    .append(" B | chunks=").append(copias)
                    .append(" | manifesto v").append(versoesManifesto.getOrDefault(id, 0L))
                    .append(" | atrasoHB=").append(atraso < 0 ? "-" : atraso + "ms").append("\n");
        }

        int menos = 0, exato = 0, mais = 0;
        for (Catalogo.ChunkInfo c : catalogo.listar()) {
            int n = catalogo.copiasNaoMortas(c.chunkId(), registry).size();
            if (n < r) menos++; else if (n == r) exato++; else mais++;
        }
        long duraveis = catalogo.contarPorEstado(Catalogo.Estado.DURAVEL);
        e.append("\nChunks: ").append(catalogo.tamanho())
                .append(" | DURAVEL=").append(duraveis)
                .append(" | SELADO=").append(catalogo.tamanho() - duraveis).append("\n")
                .append("Copias (nao MORTA): <R=").append(menos)
                .append(" | =R=").append(exato)
                .append(" | >R=").append(mais).append("\n")
                .append("Reparacoes em curso=").append(pendentes.size())
                .append(" | desafios em curso=").append(reconciler.desafiosEmCurso())
                .append(" | copias por verificar=").append(reconciler.copiasPorVerificar())
                .append(" | pior decisao=")
                .append(String.format("%.2f", maxDecisaoNs.get() / 1_000_000.0)).append("ms\n");
        return e.toString();
    }

    /**
     * E2-04 - Recuperação total (Recovery.recuperarTudo). No fim pergunta INVENTARIO? a todas
     * as réplicas ligadas nesse momento (condição do grupo) e só então arranca o reconciliador.
     * Se falhar, o líder fica em recuperação: não arranca o reconciliador nem aceita escritas.
     */
    private void executarRecuperacaoTotal() {
        try {
            registarEvento("RECUPERACAO", "inicio (master.key sem catalogo.txt)");
            Recovery.ResultadoTotal r = recovery.recuperarTudo(new LiderReconciler());
            fase = Fase.NORMAL;
            pubSubHub.publish(Wire.TOPICO_CTL,
                    new Wire.PedidoInventario(java.util.UUID.randomUUID().toString()).encode());
            registarEvento("RECUPERACAO", "fim: manifesto v" + r.versaoManifesto() + ", R=" + r.fatorReplicacao()
                    + ", proximo LSN " + (r.ultimoLsn() + 1) + ", em falta " + r.emFalta());
            reconciler.iniciar();
        } catch (Exception e) {
            System.err.println("ERRO na recuperacao total: " + e);
            try { registarEvento("ERRO", "recuperacao total: " + e); } catch (IOException ignorado) { }
        }
    }

    /** Lógica do /recuperar, partilhada com o líder sem Discord dos ensaios (LiderLocal). */
    Recovery.Resultado recuperarIntervalo(long de, long ate) throws IOException {
        long t0 = System.currentTimeMillis();
        Recovery.Resultado r = recovery.recuperar(de, ate);
        long ms = System.currentTimeMillis() - t0;
        registarEvento("RECUPERAR", de + "-" + ate + " registos=" + r.registos().size()
                + " emFalta=" + r.emFalta() + " naoCobertos=" + r.naoCobertos() + " " + ms + "ms");
        return r;
    }

    /**
     * E2-04 - /recuperar: lê o intervalo SÓ a partir das réplicas (Recovery.recuperar).
     * Pode demorar vários ACK_TIMEOUT_MS, por isso usa deferReply (o Discord exige resposta
     * em 3 s) e corre fora da thread do JDA.
     */
    private void handleRecuperar(SlashCommandInteractionEvent event, long de, long ate) {
        event.deferReply(true).queue(hook -> CompletableFuture.runAsync(() -> {
            try {
                long t0 = System.currentTimeMillis();
                Recovery.Resultado r = recuperarIntervalo(de, ate);
                long ms = System.currentTimeMillis() - t0;

                StringBuilder resumo = new StringBuilder("✅ Recuperados **" + r.registos().size()
                        + "** registos (LSN " + de + "–" + ate + ") a partir das réplicas, em " + ms + " ms.");
                if (!r.emFalta().isEmpty()) {
                    resumo.append("\n⚠️ Sem cópia válida nas réplicas: LSN ").append(r.emFalta());
                }
                if (!r.naoCobertos().isEmpty()) {
                    resumo.append("\nℹ️ Ainda não selados ou inexistentes: LSN ").append(r.naoCobertos());
                }

                StringBuilder linhas = new StringBuilder();
                for (Registo reg : r.registos()) {
                    linhas.append(reg.lsn()).append(" | ").append(reg.instante()).append(" | ")
                            .append(reg.autor()).append(" | #").append(reg.canal()).append(" | ")
                            .append(reg.texto()).append("\n");
                }
                if (resumo.length() + linhas.length() < 1900) {
                    hook.sendMessage(resumo + (linhas.isEmpty() ? "" : "\n```\n" + linhas + "```")).queue();
                } else {
                    hook.sendMessage(resumo + "\n(registos em anexo)")
                            .addFiles(net.dv8tion.jda.api.utils.FileUpload.fromData(
                                    linhas.toString().getBytes(StandardCharsets.UTF_8),
                                    "recuperados-" + de + "-" + ate + ".txt"))
                            .queue();
                }
            } catch (Exception e) {
                hook.sendMessage("❌ Erro na recuperação: " + e.getMessage()).queue();
            }
        }));
    }

    private void handleRajada(SlashCommandInteractionEvent event) {
        int n = event.getOption("n", 0, OptionMapping::getAsInt);
        long intervaloMs = event.getOption("intervalo", -1L, OptionMapping::getAsLong);

        if (n <= 0 || intervaloMs < 0) {
            event.reply("❌ Parâmetros inválidos: `n` deve ser > 0 e `intervalo` >= 0.")
                    .setEphemeral(true)
                    .queue();
            return;
        }

        String autor = event.getUser().getName();
        String canal = event.getChannel().getName();

        event.deferReply(true).queue(hook -> CompletableFuture.runAsync(() -> {
            try {
                long primeiroLsn = -1;
                long ultimoLsn = -1;
                String payload = "x".repeat(250);

                for (int i = 1; i <= n; i++) {
                    Registo r = registar(autor, canal, "rajada-" + i + "/" + n + " " + payload);
                    if (i == 1) {
                        primeiroLsn = r.lsn();
                    }
                    ultimoLsn = r.lsn();

                    if (intervaloMs > 0 && i < n) {
                        Thread.sleep(intervaloMs);
                    }
                }

                hook.sendMessage("✅ Rajada concluída: **" + n + "** registos injetados (LSN `"
                        + primeiroLsn + "` a `" + ultimoLsn + "`).").queue();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                hook.sendMessage("⚠️ Rajada interrompida.").queue();
            } catch (Exception e) {
                hook.sendMessage("❌ Erro durante a rajada: " + e.getMessage()).queue();
            }
        }));
    }

    @Override
    public void onMessageReceived(MessageReceivedEvent event) {
        if (event.getAuthor().isBot()) return;
        if (!event.getChannel().getName().equals(ARQUIVO_CHANNEL)) return;

        String texto = event.getMessage().getContentRaw();
        if (texto.isBlank()) return;
        if (fase != Fase.NORMAL) {                       // E2-04: escritas bloqueadas
            event.getMessage().addReaction(Emoji.fromUnicode("⏳")).queue();
            return;
        }

        String autor = event.getAuthor().getName();
        String canal = event.getChannel().getName();

        try {
            registar(autor, canal, texto);
            event.getMessage().addReaction(Emoji.fromUnicode("✅")).queue();
        } catch (IOException e) {
            event.getMessage().addReaction(Emoji.fromUnicode("❌")).queue();
        }
    }

    /**
     * Verifica se o membro tem o papel admin-arquivo.
     */
    private boolean temPapelAdmin(Member member) {
        if (member == null) return false;
        return member.getRoles().stream()
                .anyMatch(role -> role.getName().equals(ADMIN_ROLE));
    }
}
