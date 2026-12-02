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
    private final FileChannel registosChannel;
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

    public LeaderBot(Path dataDir, byte[] masterKey) throws IOException {
        this.dataDir = dataDir;
        this.seladosDir = dataDir.resolve("selados");
        this.masterKey = masterKey;
        Files.createDirectories(dataDir);
        Files.createDirectories(seladosDir);
        this.catalogo = new Catalogo(dataDir.resolve("catalogo.txt"));

        Path registosPath = dataDir.resolve("registos.log");
        this.eventosPath = dataDir.resolve("eventos-lider.txt");
        this.ultimoLsn = carregarUltimoLsn(registosPath);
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
    }

    public static void main(String[] args) throws InterruptedException {
        // 1. Validar parâmetros Wire e carregar/gerar master.key + estado local antes de ligar o Discord
        Path dataDir = Path.of("dados-lider");
        LeaderBot bot;
        try {
            int maxBytes = Wire.CHUNK_MAX_BYTES;
            byte[] masterKey = ChunkCrypto.loadOrCreateMasterKey(dataDir.resolve("master.key"));
            bot = new LeaderBot(dataDir, masterKey);
            System.out.println("Estado local pronto (CHUNK_MAX_BYTES=" + maxBytes
                    + ", ultimoLsn=" + bot.ultimoLsn + ")");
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

        bot.pubSubHub.start();
        bot.scheduler.scheduleAtFixedRate(bot::atualizarEstadosReplicas,
                Wire.PERIODO_HB_MS, Wire.PERIODO_HB_MS, TimeUnit.MILLISECONDS);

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
            if (p.length < 2 || !id.equals(p[1])) {
                if (p[0].equals("ACK")) registarEvento("ACK-REJEITADO", id + " identidade invalida");
                return;
            }
            switch (p[0]) {
                case "HB" -> {
                    if (p.length != 4) return;
                    var anterior = registry.obter(id);
                    registry.registar(id, Long.parseLong(p[3]), Long.parseLong(p[2]));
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
                    var depois = catalogo.obter(chunkId).orElseThrow();
                    registarEvento("ACK", chunkId + " " + id);
                    int minimo = Wire.minimoConfirmacoes(depois.fatorReplicacao());
                    if (antes.numeroConfirmacoes() < minimo && depois.numeroConfirmacoes() >= minimo)
                        registarEvento("DURAVEL", chunkId);
                }
                case "INVENTARIO" -> {
                    if (p.length == 3) registarEvento("INVENTARIO", id + " " + p[2]);
                }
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
            if (anterior.isPresent() && anterior.get().estado() != estado) {
                try { registarEvento("ESTADO", id + " " + anterior.get().estado() + " -> " + estado); }
                catch (IOException e) { System.err.println(e.getMessage()); }
            }
        });
    }

    private synchronized void distribuirChunk(Catalogo.ChunkInfo info) throws IOException {
        String chunkId = info.chunkId();
        int faltam = info.fatorReplicacao() - info.numeroConfirmacoes();
        if (faltam <= 0 || pendentes.containsKey(chunkId) || rondas.getOrDefault(chunkId, 0) >= Wire.MAX_RONDAS) return;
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
                    sealed.ciphertext().length, Wire.R);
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

        // Validação específica para /recuperar
        if (comando.equals("recuperar")) {
            long de = event.getOption("de").getAsLong();
            long ate = event.getOption("ate").getAsLong();
            if (de > ate) {
                event.reply("❌ Intervalo invalido: `de` (" + de + ") é maior que `ate` (" + ate + ").")
                        .setEphemeral(true).queue();
                return;
            }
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
            StringBuilder estado = new StringBuilder("Estado das replicas:\n");
            for (Registry.ReplicaInfo replica : registry.listar()) {
                if (revogadas.contains(replica.replicaId())) continue;
                long copias = catalogo.listar().stream().filter(c -> c.replicasConfirmadas().contains(replica.replicaId())).count();
                estado.append(replica.replicaId()).append(": ").append(replica.estado())
                        .append(" | usados=").append(replica.utilizado()).append("/").append(replica.quota())
                        .append(" B | chunks=").append(copias).append("\n");
            }
            long duraveis = catalogo.listar().stream().filter(c -> c.numeroConfirmacoes() >= Wire.minimoConfirmacoes(c.fatorReplicacao())).count();
            estado.append("\nSELADO=").append(catalogo.tamanho()-duraveis)
                    .append(" | DURAVEL=").append(duraveis)
                    .append(" | SUBREPLICADOS=").append(catalogo.listarIncompletos().size());
            String respostaEstado = estado.toString();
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
