package tpf;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * E2-04 - Manutenção da replicação.
 *
 * Concorrência (decisão do grupo: "opção 1 sem segurar o monitor a ronda inteira"):
 * - a ronda corre numa thread própria e percorre uma CÓPIA do catálogo, sem segurar o
 *   monitor do líder;
 * - cada decisão de reparação é feita por Lider.reparar, que entra no monitor do líder
 *   apenas para esse chunk. Como distribuirChunk começa por verificar os pendentes, uma
 *   decisão tomada a partir de uma cópia antiga continua segura;
 * - entre chunks, os ACK e HB (thread do WebSocket) podem intercalar-se.
 */
public final class Reconciler {

    /** O que o reconciliador precisa do líder (implementado pelo LeaderBot). */
    public interface Lider {

        /**
         * Decide e marca a reparação de um chunk, sob o monitor do líder. A decisão RELÊ o
         * catálogo, os pendentes e as cópias depois de obter o monitor: o que a ronda viu fora
         * do lock (e antes de um FETCH que pode demorar segundos) é só uma lista de candidatos.
         * @param copiasValidas recalcula as cópias que contam (chamado já dentro do monitor)
         * @param origem "selados" ou a réplica de onde vieram os bytes
         * @return número de STORE enviados (0 se, entretanto, já não for preciso)
         */
        int reparar(String chunkId, java.util.function.Supplier<Set<String>> copiasValidas, String origem);

        /** Executa uma decisão sob o monitor do líder (o mesmo que protege o processamento dos ACK). */
        <T> T sobMonitor(java.util.function.Supplier<T> decisao);

        /** Há reparação em curso (STORE enviado, à espera de ACK)? */
        boolean pendente(String chunkId);

        /** Os bytes do chunk estão em selados/? */
        boolean temBytesLocais(String chunkId);

        /** FETCH a uma réplica, à espera de DATA até timeoutMs (fora do monitor). */
        Optional<Wire.Data> fetch(String replica, String chunkId, long timeoutMs);

        /** Guarda em selados/ os bytes obtidos por FETCH (já verificados). */
        void guardarLocal(Wire.Data dados);

        /** Lê de selados/ o texto cifrado do chunk (para gerar desafios). */
        Optional<byte[]> lerLocal(String chunkId);

        void enviar(String topico, String mensagem);

        void evento(String tipo, String detalhe);

        /** Versão do manifesto que a réplica anunciou no último HB; -1 se ainda não enviou HB. */
        long versaoManifestoDe(String replica);
    }

    private final Catalogo catalogo;
    private final Registry registry;
    private final byte[] masterKey;
    private final Lider lider;
    private final Desafios desafios;
    private final ScheduledExecutorService executor;
    private final java.util.Random sorteio = new java.security.SecureRandom();

    /** Desafio enviado e à espera de POSSE (pedido -> desafio). */
    private record EmCurso(String replica, String chunkId, String esperado, long enviadoEm) {
    }

    private final Map<String, EmCurso> emCurso = new ConcurrentHashMap<>();
    // Decisão do grupo (c): cópias acrescentadas pelo INVENTARIO que ainda não puderam ser
    // desafiadas (sem desafios nem bytes locais), no formato replica|chunkId.
    private final Set<String> porVerificar = ConcurrentHashMap.newKeySet();
    // Decisão do Tiago (COPIA_PERDIDA): instante da última confirmação (ACK) de cada cópia,
    // replica|chunkId -> ms. Um INVENTARIO que não traga uma cópia confirmada há menos de
    // COPIA_RECENTE_MS não a retira (o inventário pode ter sido construído antes da escrita).
    private final Map<String, Long> confirmadasEm = new ConcurrentHashMap<>();

    // Só a thread do reconciliador mexe nestes campos.
    private final Set<String> subreplicadosAnunciados = new HashSet<>();
    private long ultimaPublicacao;
    private boolean primeiraRonda = true;

    public Reconciler(Catalogo catalogo, Registry registry, byte[] masterKey, Lider lider,
            Desafios desafios) {
        this.catalogo = catalogo;
        this.registry = registry;
        this.masterKey = masterKey;
        this.lider = lider;
        this.desafios = desafios;
        this.executor = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "reconciliador");
            t.setDaemon(true);
            return t;
        });
    }

    public void iniciar() {
        // Atraso fixo entre rondas: uma ronda nunca se sobrepõe à seguinte.
        executor.scheduleWithFixedDelay(this::ronda, Wire.RECONCILIACAO_MS,
                Wire.RECONCILIACAO_MS, TimeUnit.MILLISECONDS);
    }

    public void parar() {
        executor.shutdownNow();
        try {
            // Uma ronda em curso pode estar a gravar o catálogo ou o manifesto: esperar por ela.
            executor.awaitTermination(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** Uma ronda completa, pela ordem da Issue. Cada passo isolado para a ronda não morrer. */
    public void ronda() {
        passo("repararSubreplicados", this::repararSubreplicados);
        passo("removerExcesso", this::removerExcesso);
        passo("desafiarPosse", this::desafiarPosse);
        passo("publicarManifesto", this::publicarManifesto);
    }

    private void passo(String nome, Runnable r) {
        try {
            r.run();
        } catch (RuntimeException e) {
            lider.evento("ERRO", "reconciliador " + nome + ": " + e);
        }
    }

    // ------------------------------------------------------------------
    // 1. Reparação
    // ------------------------------------------------------------------

    private record Candidato(Catalogo.ChunkInfo info, Set<String> validas) {
    }

    /** @return número de chunks para os quais foi enviado pelo menos um STORE */
    int repararSubreplicados() {
        int r = catalogo.fatorReplicacao();
        List<Candidato> fila = new ArrayList<>();
        Set<String> agoraSub = new HashSet<>();

        for (Catalogo.ChunkInfo info : catalogo.listar()) {          // cópia do catálogo
            Set<String> validas = copiasQueContam(info.chunkId());
            if (validas.size() < r) {
                // STORE em curso (distribuição inicial ou reparação, à espera de ACK): ainda não é
                // sub-replicado. Sem isto, um chunk acabado de selar aparecia como "1/3" entre o
                // 1.º e o 2.º ACK (visto no ensaio ao vivo) e o 11(b) parava num falso alarme.
                if (lider.pendente(info.chunkId())) {
                    if (subreplicadosAnunciados.contains(info.chunkId())) agoraSub.add(info.chunkId());
                    continue;
                }
                fila.add(new Candidato(info, validas));
                agoraSub.add(info.chunkId());
                // SUBREPLICADO só quando o chunk passa a sub-replicado (não a cada 5 s).
                if (subreplicadosAnunciados.add(info.chunkId())) {
                    lider.evento("SUBREPLICADO", info.chunkId() + " " + validas.size() + "/" + r);
                }
            }
        }
        subreplicadosAnunciados.retainAll(agoraSub);

        // Fila de prioridade: menos cópias primeiro (em empate, LSN mais antigo).
        fila.sort(Comparator.comparingInt((Candidato c) -> c.validas().size())
                .thenComparingLong(c -> c.info().lsnInicial()));

        int reparados = 0;
        for (Candidato c : fila) {
            if (reparados >= Wire.REPARACOES_POR_RONDA) {
                break;
            }
            String chunkId = c.info().chunkId();
            if (lider.pendente(chunkId)) {
                continue;                                             // já em curso
            }
            String origem = obterBytes(chunkId, c.validas());
            if (origem == null) {
                continue;
            }
            if (lider.reparar(chunkId, () -> copiasQueContam(chunkId), origem) > 0) {
                reparados++;
            }
        }
        return reparados;
    }

    /**
     * Cópias que contam para a reparação: réplicas não MORTA (VIVA e SUSPEITA), para uma
     * réplica que só reinicia ou perde a rede por pouco tempo não provocar reparações.
     * Com a Falha 4 ativa, contam só as VIVA (e uma SUSPEITA já provoca reparação).
     */
    private Set<String> copiasQueContam(String chunkId) {
        Set<String> naoMortas = catalogo.copiasNaoMortas(chunkId, registry);
        if (!Falhas.ativa(4)) {
            return naoMortas;
        }
        Set<String> vivas = new HashSet<>();
        for (String r : naoMortas) {
            if (registry.obter(r).map(i -> i.estado() == Registry.Estado.VIVA).orElse(false)) {
                vivas.add(r);
            }
        }
        return vivas;
    }

    /**
     * Garante os bytes em selados/. Se não estiverem, FETCH a uma réplica viva e
     * verificação do hash ANTES de os guardar e reenviar.
     * @return origem dos bytes, ou null se não foi possível obtê-los
     */
    private String obterBytes(String chunkId, Set<String> validas) {
        if (lider.temBytesLocais(chunkId)) {
            // Os bytes locais também são verificados: o chunkId é o SHA-256, por isso o líder
            // confirma o ficheiro sem depender de ninguém. Se estiver estragado, vai por FETCH.
            Optional<byte[]> local = lider.lerLocal(chunkId);
            if (local.isEmpty() || sha256Hex(local.get()).equals(chunkId)) {
                return "selados";
            }
            lider.evento("INTEGRIDADE", chunkId + ";selados");
        }
        List<String> fontes = validas.stream()
                .filter(id -> registry.obter(id)
                        .map(i -> i.estado() == Registry.Estado.VIVA).orElse(false))
                .sorted()
                .toList();
        for (String fonte : fontes) {
            Optional<Wire.Data> d = lider.fetch(fonte, chunkId, Wire.ACK_TIMEOUT_MS);
            if (d.isEmpty()) {
                continue;                                             // sem resposta
            }
            if (!sha256Hex(d.get().dados()).equals(chunkId)) {
                lider.evento("INTEGRIDADE", chunkId + ";" + fonte);
                continue;
            }
            lider.guardarLocal(d.get());
            return fonte;
        }
        lider.evento("ERRO", "sem fonte para reparar " + chunkId);
        return null;
    }

    // ------------------------------------------------------------------
    // 2. Excesso
    // ------------------------------------------------------------------

    /** @return número de DELETE enviados */
    int removerExcesso() {
        int r = catalogo.fatorReplicacao();
        int apagados = 0;
        for (Catalogo.ChunkInfo info : catalogo.listar()) {
            // Cada decisão sob o monitor do líder: entre ler as cópias e retirar uma, nenhum
            // ACK, INVENTARIO ou POSSE pode mudar o chunk (processam-se sob o mesmo monitor).
            apagados += lider.sobMonitor(() -> removerExcessoDe(info.chunkId(), r));
        }
        return apagados;
    }

    /** Chamado sob o monitor do líder. */
    private int removerExcessoDe(String chunkId, int r) {
        int apagados = 0;
        if (lider.pendente(chunkId)) {
            return 0;                     // a contagem ainda vai mudar com os ACK
        }
        Set<String> validas = catalogo.copiasNaoMortas(chunkId, registry);
        int excesso = validas.size() - r;
        if (excesso <= 0) {
            return 0;
        }
        lider.evento("EXCESSO", chunkId + " " + validas.size() + "/" + r);

        // Apagar nas réplicas VIVA com menos espaço livre (por identificador).
        List<String> alvos = validas.stream()
                .map(registry::obter)
                .flatMap(Optional::stream)
                .filter(i -> i.estado() == Registry.Estado.VIVA)
                .sorted(Comparator.comparingLong(Registry.ReplicaInfo::livre)
                        .thenComparing(Registry.ReplicaInfo::replicaId))
                .limit(excesso)
                .map(Registry.ReplicaInfo::replicaId)
                .toList();

        for (String alvo : alvos) {
            lider.enviar(Wire.topicoReplica(alvo), new Wire.Delete(chunkId).encode());
            catalogo.removerReplica(chunkId, alvo);
            lider.evento("REMOVIDO", chunkId + " " + alvo);
            apagados++;
        }
        return apagados;
    }

    // ------------------------------------------------------------------
    // 3. Desafios de posse
    // ------------------------------------------------------------------

    public Desafios desafios() {
        return desafios;
    }

    /**
     * Primeiro, as verificações imediatas pedidas pelo INVENTARIO que ainda não tinham
     * desafio disponível. Depois, o sorteio normal: UM POSSE? a uma réplica VIVA e a um
     * chunk que ela tem, escolhidos ao acaso.
     * @return número de POSSE? enviados
     */
    int desafiarPosse() {
        int enviados = 0;
        for (String chave : List.copyOf(porVerificar)) {
            String[] rc = chave.split("\\|", 2);
            if (!catalogo.copias(rc[1]).contains(rc[0])) {
                porVerificar.remove(chave);                    // a cópia já saiu do catálogo
            } else if (desafiar(rc[0], rc[1])) {
                porVerificar.remove(chave);
                enviados++;
            }
        }

        List<String[]> pares = new ArrayList<>();
        for (Catalogo.ChunkInfo info : catalogo.listar()) {
            for (String r : info.replicasConfirmadas()) {
                boolean viva = registry.obter(r)
                        .map(i -> i.estado() == Registry.Estado.VIVA).orElse(false);
                if (viva) {
                    pares.add(new String[] {r, info.chunkId()});
                }
            }
        }
        if (!pares.isEmpty()) {
            String[] par = pares.get(sorteio.nextInt(pares.size()));
            if (desafiar(par[0], par[1])) {
                enviados++;
            }
        }
        return enviados;
    }

    /**
     * Envia um POSSE? com um desafio ainda não usado. Se o chunk já não tem desafios e os
     * bytes estão em selados/, gera novos.
     * @return false se não havia desafio nem bytes para o gerar
     */
    boolean desafiar(String replica, String chunkId) {
        Optional<Desafios.Desafio> d = desafios.consumir(chunkId);
        if (d.isEmpty()) {
            Optional<byte[]> bytes = lider.lerLocal(chunkId);
            if (bytes.isEmpty()) {
                return false;
            }
            desafios.gerar(chunkId, bytes.get());
            d = desafios.consumir(chunkId);
            if (d.isEmpty()) {
                return false;
            }
        }
        Desafios.Desafio desafio = d.get();
        String pedido = UUID.randomUUID().toString();
        emCurso.put(pedido, new EmCurso(replica, chunkId, desafio.esperado(), System.currentTimeMillis()));
        lider.enviar(Wire.topicoReplica(replica), new Wire.PedidoPosse(pedido, chunkId,
                desafio.inicio(), desafio.comprimento(), desafio.nonce()).encode());
        if (!executor.isShutdown()) {
            executor.schedule(() -> expirarPosse(pedido), Wire.ACK_TIMEOUT_MS,
                    TimeUnit.MILLISECONDS);
        }
        return true;
    }

    /** Resposta POSSE (thread do WebSocket). */
    public void onPosse(String replica, Wire.Posse posse) {
        EmCurso e = emCurso.get(posse.pedido());
        if (e == null || !e.replica().equals(replica)) {
            return;   // tardia (já expirou) ou de outra réplica: ignorada, como o ACK tardio
        }
        // remove(chave, valor) é atómico: se a expiração (thread do reconciliador) já o tirou,
        // esta resposta perde a corrida e é ignorada. Nunca há falha E sucesso para o mesmo desafio.
        if (!emCurso.remove(posse.pedido(), e)) {
            return;
        }
        if (e.esperado().equals(posse.sha256())) {
            lider.evento("POSSE", e.chunkId() + " " + replica + " OK");
        } else {
            falhou(e, "resposta errada");
        }
    }

    /**
     * Desafio sem resposta em ACK_TIMEOUT_MS. Decisão do Tiago (opção a): se a réplica já não
     * está VIVA, ou não mandou nenhum HB desde que o desafio saiu, está parada por inteiro (pausa,
     * rede, processo morto) e não é prova de que perdeu o chunk. Regista POSSE-ADIADA e a cópia
     * fica; se a falha for real, MORTA trata dela. O desafio já foi gasto e não se repete.
     * Uma réplica que continua a mandar HB mas não responde ao desafio dá POSSE_FALHOU.
     */
    void expirarPosse(String pedido) {
        EmCurso e = emCurso.remove(pedido);
        if (e == null) {
            return;
        }
        Optional<Registry.ReplicaInfo> info = registry.obter(e.replica());
        boolean viva = info.map(i -> i.estado() == Registry.Estado.VIVA).orElse(false);
        boolean hbDepois = info.map(i -> i.ultimoHeartbeat() > e.enviadoEm()).orElse(false);
        if (!viva || !hbDepois) {
            lider.evento("POSSE-ADIADA", e.chunkId() + ";" + e.replica() + " sem resposta, mas a replica "
                    + (!viva ? "ja nao esta VIVA" : "nao mandou HB desde o desafio") + ": a copia fica");
            return;
        }
        falhou(e, "sem resposta em " + Wire.ACK_TIMEOUT_MS + " ms");
    }

    /** Retira a cópia do catálogo; a reparação acontece na ronda seguinte. */
    private void falhou(EmCurso e, String motivo) {
        catalogo.removerReplica(e.chunkId(), e.replica());
        lider.evento("POSSE_FALHOU", e.chunkId() + ";" + e.replica() + " " + motivo);
    }

    int desafiosEmCurso() {
        return emCurso.size();
    }

    /** Cópias anunciadas por INVENTARIO que ainda esperam pelo primeiro POSSE? (opção c). */
    int copiasPorVerificar() {
        return porVerificar.size();
    }

    // ------------------------------------------------------------------
    // INVENTARIO
    // ------------------------------------------------------------------

    /**
     * Aplica um INVENTARIO (o que a réplica diz que tem).
     * - Chunk desconhecido do catálogo: DELETE.
     * - Chunk conhecido mas sem esta cópia registada: acrescenta-a e desafia-a logo
     *   (decisão do grupo, opção c). Se ainda não houver desafio possível, fica em
     *   porVerificar e é desafiada assim que houver.
     * - Cópia registada no catálogo mas ausente do inventário: retirada (a réplica perdeu-a;
     *   "o INVENTARIO é a fonte que diz o que a réplica tem"). A reparação trata do resto.
     * Proteção contra DELETE em massa (decisão do Tiago, incidente do ensaio 11a): um chunk
     * desconhecido só é apagado se a réplica anunciou no HB uma versão do manifesto que o
     * líder já tem (<= a sua). Versão mais alta: quem está atrasado é o líder (perdeu o
     * catálogo), não a réplica. Versão desconhecida (INVENTARIO antes do primeiro HB): espera.
     * @param estavaMorta a réplica estava MORTA antes desta ligação (regista REGRESSO)
     * @return número de DELETE adiados por esta proteção
     */
    public int onInventario(String replica, List<String> chunkIds, boolean estavaMorta,
            boolean removerPerdidas) {
        if (estavaMorta) {
            lider.evento("REGRESSO", replica);
        }
        Set<String> tem = new HashSet<>(chunkIds);
        long versaoReplica = lider.versaoManifestoDe(replica);
        long versaoLider = catalogo.versaoManifesto();
        int adiados = 0;
        for (String chunkId : tem) {
            if (!catalogo.existe(chunkId)) {
                if (versaoReplica < 0 || versaoReplica > versaoLider) {
                    adiados++;
                    continue;
                }
                lider.enviar(Wire.topicoReplica(replica), new Wire.Delete(chunkId).encode());
                lider.evento("DELETE", chunkId + " " + replica + " (desconhecido do catalogo)");
            } else if (catalogo.adicionarReplica(chunkId, replica)) {
                lider.evento("INVENTARIO", chunkId + " +" + replica);
                if (!desafiar(replica, chunkId)) {
                    porVerificar.add(replica + "|" + chunkId);
                }
            }
        }
        if (adiados > 0) {
            lider.evento("DELETE-ADIADO", replica + ": " + adiados
                    + " chunks desconhecidos nao apagados ("
                    + (versaoReplica < 0 ? "versao do manifesto ainda desconhecida; novo INVENTARIO apos o HB"
                            : "replica tem manifesto v" + versaoReplica + " > v" + versaoLider
                                    + " do lider: o lider esta atrasado")
                    + ")");
        }
        // Decisão do Tiago: só em estado normal (durante a recuperação total não se retira nada).
        // O inventário é sempre completo: é uma só mensagem, com n verificado no decode, e a
        // réplica constrói-o sob o lock dos dados ou não o envia (erro de leitura -> nada).
        if (!removerPerdidas) {
            return adiados;
        }
        long agora = System.currentTimeMillis();
        confirmadasEm.values().removeIf(t -> agora - t >= Wire.COPIA_RECENTE_MS);
        for (Catalogo.ChunkInfo info : catalogo.listar()) {
            if (info.replicasConfirmadas().contains(replica) && !tem.contains(info.chunkId())) {
                Long confirmada = confirmadasEm.get(replica + "|" + info.chunkId());
                if (confirmada != null) {
                    // Corrida com um ACK recente: não retirar (evita ruído: reparar e apagar depois).
                    lider.evento("COPIA_PERDIDA-ADIADA", info.chunkId() + " " + replica
                            + " (ACK ha " + (agora - confirmada) + " ms)");
                    continue;
                }
                // removerReplica persiste o catálogo e marca-o alterado: a ronda seguinte publica
                // uma nova versão do manifesto.
                catalogo.removerReplica(info.chunkId(), replica);
                lider.evento("COPIA_PERDIDA", info.chunkId() + " " + replica);
            }
        }
        return adiados;
    }

    /** O líder confirmou (ACK) a cópia de chunkId em replica. Chamado com o monitor do líder. */
    public void copiaConfirmada(String chunkId, String replica) {
        confirmadasEm.put(replica + "|" + chunkId, System.currentTimeMillis());
    }

    // ------------------------------------------------------------------
    // 4. Manifesto
    // ------------------------------------------------------------------

    /** @return a versão publicada, ou 0 se não publicou nada nesta ronda */
    long publicarManifesto() {
        long agora = System.currentTimeMillis();

        // Primeira ronda após o arranque: reenviar os bytes exatos do último manifesto
        // (decisão do grupo), se o catálogo não mudou entretanto.
        if (primeiraRonda) {
            primeiraRonda = false;
            Optional<Wire.Manifesto> ultimo = catalogo.ultimoManifesto();
            if (ultimo.isPresent() && !catalogo.alteradoDesdeManifesto()) {
                difundir(ultimo.get().encode());
                ultimaPublicacao = agora;
                lider.evento("MANIFESTO", ultimo.get().versao() + " (reenvio)");
                return ultimo.get().versao();
            }
        }

        boolean periodo = agora - ultimaPublicacao >= Wire.MANIFESTO_MS;
        if (!catalogo.alteradoDesdeManifesto() && !periodo) {
            return 0;
        }
        Wire.Manifesto m;
        try {
            m = catalogo.selarManifesto(masterKey);     // grava ANTES de enviar
        } catch (java.security.GeneralSecurityException e) {
            throw new IllegalStateException("Falha a cifrar o manifesto", e);
        }
        difundir(m.encode());
        ultimaPublicacao = agora;
        lider.evento("MANIFESTO", String.valueOf(m.versao()));
        return m.versao();
    }

    private void difundir(String mensagem) {
        for (Registry.ReplicaInfo r : registry.listarVivas()) {
            lider.enviar(Wire.topicoReplica(r.replicaId()), mensagem);
        }
    }

    static String sha256Hex(byte[] dados) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(dados));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
