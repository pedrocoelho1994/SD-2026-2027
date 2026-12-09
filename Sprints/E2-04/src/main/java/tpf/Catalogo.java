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
        // E2-04: deixa de ser final porque /config r altera R em execução.
        private int fatorReplicacao;

        private final Set<String> replicasConfirmadas =
                new HashSet<>();

        // E2-04 (decisão do Tiago): DURAVEL é definitivo. Depois de um chunk ter atingido o
        // mínimo de confirmações, perder cópias (COPIA_PERDIDA, POSSE_FALHOU, /config r) não o
        // devolve a SELADO: a promessa ao cliente já foi feita. As cópias em falta aparecem
        // como <R e o reconciliador repara-as.
        private boolean foiDuravel;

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

        private boolean atingeMinimo() {
            return replicasConfirmadas.size() >= Wire.minimoConfirmacoes(fatorReplicacao);
        }

        private Estado estado() {

            if (foiDuravel || atingeMinimo()) {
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

    // E2-04 - R atual (alterável com /config r) e versão do último manifesto.
    private int fatorAtual = Wire.R;
    private long versaoManifesto;
    // Verdadeiro se o catálogo mudou desde o último manifesto serializado.
    private boolean alterado;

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

        if (ficheiroCatalogo != null && fatorReplicacao != fatorAtual) {
            throw new IllegalArgumentException("Fator deve corresponder ao R atual");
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
        boolean eraDuravel = entrada.foiDuravel;

        try {
            persistir();
        } catch (UncheckedIOException e) {
            entrada.replicasConfirmadas.remove(replicaId);
            throw e;
        }

        // Só depois de persistido: se a escrita falhar, a confirmação não conta.
        entrada.foiDuravel = eraDuravel || entrada.atingeMinimo();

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
        return registar(chunkId, lsnDe, lsnAte, tamanho, fatorAtual);
    }

    public synchronized Set<String> copias(String chunkId) {
        return obter(chunkId).map(ChunkInfo::replicasConfirmadas)
                .orElse(Set.of());
    }

    public synchronized void gravarAtomico() {
        persistir();
    }


    // ------------------------------------------------------------------
    // E2-04 - Métodos usados pelo reconciliador
    // ------------------------------------------------------------------

    /** Acrescenta uma cópia confirmada (reparação ou INVENTARIO). */
    public synchronized boolean adicionarReplica(String chunkId, String replica) {
        return confirmar(chunkId, replica);
    }

    /** Retira uma cópia (DELETE do excesso ou POSSE_FALHOU). */
    public synchronized boolean removerReplica(String chunkId, String replica) {
        return removerConfirmacao(chunkId, replica);
    }

    /** Chunks que intersetam [lsnDe, lsnAte], ordenados por LSN. */
    public synchronized List<ChunkInfo> chunksEntre(long lsnDe, long lsnAte) {
        return procurarPorLsn(lsnDe, lsnAte);
    }

    /**
     * Cópias em réplicas não MORTA (VIVA e SUSPEITA contam).
     * Não é synchronized de propósito: tira a cópia do conjunto sob o lock do
     * catálogo e só depois consulta o Registry, para nunca segurar os dois locks
     * ao mesmo tempo (evita deadlock com quem segure o Registry e chame o catálogo).
     */
    public Set<String> copiasNaoMortas(String chunkId, Registry registry) {
        Set<String> copias = copias(chunkId);
        Set<String> resultado = new HashSet<>();
        for (String replica : copias) {
            boolean naoMorta = registry.obter(replica)
                    .map(r -> r.estado() != Registry.Estado.MORTA)
                    .orElse(false);
            if (naoMorta) {
                resultado.add(replica);
            }
        }
        return Set.copyOf(resultado);
    }

    public synchronized int fatorReplicacao() {
        return fatorAtual;
    }

    /**
     * /config r: R faz parte do estado do catálogo. Mudar R marca o catálogo como
     * alterado, para que o reconciliador publique logo um manifesto novo com o R novo.
     */
    public synchronized void definirFatorReplicacao(int r) {
        if (r < Wire.W_MIN) {
            throw new IllegalArgumentException("R tem de ser >= W_MIN");
        }
        if (r == fatorAtual) {
            return;
        }
        int anterior = fatorAtual;
        // DURAVEL definitivo: os que já o eram com o R antigo continuam a sê-lo com o novo.
        for (Entrada e : chunks.values()) {
            e.foiDuravel = e.foiDuravel || e.atingeMinimo();
        }
        fatorAtual = r;
        for (Entrada e : chunks.values()) {
            e.fatorReplicacao = r;
        }
        try {
            persistir();
        } catch (UncheckedIOException e) {
            fatorAtual = anterior;
            for (Entrada en : chunks.values()) {
                en.fatorReplicacao = anterior;
            }
            throw e;
        }
        for (Entrada e : chunks.values()) {
            e.foiDuravel = e.foiDuravel || e.atingeMinimo();
        }
    }

    public synchronized long versaoManifesto() {
        return versaoManifesto;
    }

    public synchronized boolean alteradoDesdeManifesto() {
        return alterado;
    }

    // ------------------------------------------------------------------
    // E2-04 - Formato comum de catalogo.txt e do manifesto
    //
    //   TPF-CATALOGO;1;<versao>;<R>;<proximoLsn>;<nLinhas>
    //   <chunkId>;<lsnDe>;<lsnAte>;<tamanho>;<replicas>;<estado>
    //   ...
    //
    // O texto em claro do manifesto tem exatamente este formato: o manifesto é o
    // catalogo.txt cifrado. Um só serializador (serializar) e um só parser
    // (lerCatalogo) para os dois.
    //
    // No catalogo.txt, <versao> é a última versão de manifesto atribuída (0 se nunca
    // houve nenhuma). No manifesto, é a versão desse manifesto. Como vai dentro do
    // texto cifrado, fica protegida pela tag GCM; o campo <versao> da mensagem
    // MANIFESTO viaja em claro (a réplica precisa dele) e o líder não confia nele.
    //
    // Ficheiros da E2-03 sem cabeçalho continuam a ser aceites (versão 0, R = Wire.R).
    // ------------------------------------------------------------------

    public static final String CABECALHO_MAGIC = "TPF-CATALOGO";
    public static final int CABECALHO_FORMATO = 1;
    public static final String FICHEIRO_MANIFESTO = "manifesto.bin";

    /** Cabeçalho já validado. */
    public record Cabecalho(long versao, int fatorReplicacao, long proximoLsn, int linhas) {
    }

    /** Manifesto serializado em claro, com a versão que lhe foi atribuída. */
    public record Serializado(long versao, byte[] texto) {
    }

    private record Lido(Cabecalho cabecalho, Map<String, Entrada> entradas) {
    }

    // Último manifesto publicado (bytes exatos), para o reenviar no arranque.
    private Wire.Manifesto ultimoManifesto;

    /**
     * Serializa o catálogo completo com a versão seguinte. Incrementar e serializar
     * acontecem sob o mesmo lock, por isso a versão corresponde sempre ao conteúdo.
     * Não grava nada: para publicar usa-se selarManifesto.
     */
    public synchronized Serializado paraManifesto() {
        long versao = versaoManifesto + 1;
        versaoManifesto = versao;
        alterado = false;
        return new Serializado(versao, serializar(versao).getBytes(StandardCharsets.UTF_8));
    }

    /**
     * Prepara a publicação de um manifesto novo: serializa, cifra e GRAVA ANTES de
     * devolver (o reconciliador só envia depois). Ordem das escritas, ambas duráveis:
     *   1. manifesto.bin com os bytes exatos da mensagem MANIFESTO;
     *   2. catalogo.txt com a nova versão no cabeçalho.
     * Assim, um número de versão nunca fica associado a dois conteúdos diferentes:
     * se o líder morrer depois de gravar, no arranque reenvia exatamente o mesmo
     * manifesto; se morrer antes, a versão nunca saiu do processo.
     */
    public synchronized Wire.Manifesto selarManifesto(byte[] masterKey)
            throws java.security.GeneralSecurityException {
        Serializado s = paraManifesto();
        Sealed sealed = ChunkCrypto.seal(s.texto(), masterKey);
        Wire.Manifesto m = new Wire.Manifesto(s.versao(), sealed.chunkId(), sealed.keyVersion(),
                sealed.salt(), sealed.nonce(), sealed.ciphertext());
        if (ficheiroCatalogo != null) {
            try {
                gravarDuravel(ficheiroManifesto(),
                        m.encode().getBytes(StandardCharsets.UTF_8));
                escreverCatalogo();
            } catch (UncheckedIOException e) {
                // A versão s.versao() fica "gasta" (há um buraco na numeração, o que
                // não faz mal: só é preciso que cresça). O catálogo volta a contar
                // como alterado, para a próxima ronda tentar de novo.
                alterado = true;
                throw e;
            }
        }
        ultimoManifesto = m;
        return m;
    }

    /** Último manifesto publicado, tal como foi enviado (para reenviar no arranque). */
    public synchronized Optional<Wire.Manifesto> ultimoManifesto() {
        return Optional.ofNullable(ultimoManifesto);
    }

    /**
     * Abre um manifesto recebido de uma réplica. ChunkCrypto.open verifica primeiro
     * o hash (chunkId) e só depois a versão da chave e a tag GCM. Por fim confirma
     * que a versão em claro coincide com a versão autenticada.
     *
     * @throws SecurityException se o hash falhar ou a versão em claro for adulterada
     * @throws java.security.GeneralSecurityException se a tag GCM falhar
     * @throws IllegalArgumentException se o conteúdo autenticado estiver mal formado
     */
    public static byte[] abrirManifesto(Wire.Manifesto m, byte[] masterKey)
            throws java.security.GeneralSecurityException {
        byte[] texto = ChunkCrypto.open(new Sealed(m.chunkId(), m.versaoChave(),
                m.salt(), m.nonce(), m.dados()), masterKey);
        Cabecalho c = cabecalho(texto);
        if (c.versao() != m.versao()) {
            throw new SecurityException("Versão em claro (" + m.versao()
                    + ") difere da versão autenticada (" + c.versao() + ")");
        }
        return texto;
    }

    /** Valida um manifesto completo (cabeçalho e linhas) e devolve o cabeçalho. */
    public static Cabecalho cabecalho(byte[] texto) {
        return lerManifesto(texto).cabecalho();
    }

    /**
     * Reconstrói o catálogo a partir de um manifesto autenticado (recuperação total).
     * Tudo é validado antes de mexer no estado: se falhar, o catálogo fica igual.
     * O R passa a ser o do manifesto (o manifesto ganha à configuração local).
     * A versão fica igual à recuperada, por isso o próximo manifesto é superior.
     */
    public synchronized Cabecalho deManifesto(byte[] texto) {
        Lido lido = lerManifesto(texto);
        Map<String, Entrada> antes = new HashMap<>(chunks);
        int fatorAntes = fatorAtual;
        long versaoAntes = versaoManifesto;

        chunks.clear();
        chunks.putAll(lido.entradas());
        fatorAtual = lido.cabecalho().fatorReplicacao();
        versaoManifesto = Math.max(versaoManifesto, lido.cabecalho().versao());
        try {
            persistir();
        } catch (UncheckedIOException e) {
            chunks.clear();
            chunks.putAll(antes);
            fatorAtual = fatorAntes;
            versaoManifesto = versaoAntes;
            throw e;
        }
        return lido.cabecalho();
    }

    private static Lido lerManifesto(byte[] texto) {
        List<String> linhas = new String(texto, StandardCharsets.UTF_8).lines().toList();
        Lido lido = lerCatalogo(linhas, true);
        if (lido.cabecalho().versao() <= 0) {
            throw new IllegalArgumentException("Versão de manifesto inválida");
        }
        return lido;
    }

    private Path ficheiroManifesto() {
        return ficheiroCatalogo.resolveSibling(FICHEIRO_MANIFESTO);
    }

    /** Último lsnFinal + 1 (1 se o catálogo estiver vazio). */
    private static long proximoLsn(java.util.Collection<Entrada> entradas) {
        long max = 0;
        for (Entrada e : entradas) {
            max = Math.max(max, e.lsnFinal);
        }
        return max + 1;
    }

    // ------------------------------------------------------------------
    // Serializador e parser partilhados
    // ------------------------------------------------------------------

    private String serializar(long versao) {
        List<String> linhas = linhasCatalogo();
        StringBuilder sb = new StringBuilder();
        sb.append(CABECALHO_MAGIC).append(';')
                .append(CABECALHO_FORMATO).append(';')
                .append(versao).append(';')
                .append(fatorAtual).append(';')
                .append(proximoLsn(chunks.values())).append(';')
                .append(linhas.size()).append('\n');
        for (String linha : linhas) {
            sb.append(linha).append('\n');
        }
        return sb.toString();
    }

    /**
     * Lê catalogo.txt ou o texto de um manifesto. Se a primeira linha não for um
     * cabeçalho e exigirCabecalho for falso, é um ficheiro da E2-03 (versão 0, Wire.R).
     */
    private static Lido lerCatalogo(List<String> linhas, boolean exigirCabecalho) {
        boolean temCabecalho = !linhas.isEmpty()
                && linhas.get(0).startsWith(CABECALHO_MAGIC + ";");

        if (!temCabecalho) {
            if (exigirCabecalho) {
                throw new IllegalArgumentException("Cabeçalho em falta");
            }
            Map<String, Entrada> entradas = lerLinhas(linhas, Wire.R);
            return new Lido(new Cabecalho(0, Wire.R, proximoLsn(entradas.values()),
                    entradas.size()), entradas);
        }

        String[] h = linhas.get(0).split(";", -1);
        Cabecalho c;
        try {
            if (h.length != 6 || Integer.parseInt(h[1]) != CABECALHO_FORMATO) {
                throw new IllegalArgumentException("Cabeçalho inválido");
            }
            c = new Cabecalho(Long.parseLong(h[2]), Integer.parseInt(h[3]),
                    Long.parseLong(h[4]), Integer.parseInt(h[5]));
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Cabeçalho inválido", e);
        }
        if (c.versao() < 0 || c.fatorReplicacao() < Wire.W_MIN || c.proximoLsn() <= 0) {
            throw new IllegalArgumentException("Valores do cabeçalho inválidos");
        }

        List<String> corpo = linhas.subList(1, linhas.size()).stream()
                .filter(l -> !l.isBlank()).toList();
        if (corpo.size() != c.linhas()) {
            throw new IllegalArgumentException("Número de linhas não confere: esperado "
                    + c.linhas() + ", encontrado " + corpo.size());
        }
        Map<String, Entrada> entradas = lerLinhas(corpo, c.fatorReplicacao());
        if (proximoLsn(entradas.values()) != c.proximoLsn()) {
            throw new IllegalArgumentException("proximoLsn não confere com as linhas");
        }
        return new Lido(c, entradas);
    }

    // Carregar o catálogo existente (e a versão do último manifesto publicado)
    private void carregar() throws IOException {

        if (Files.exists(ficheiroCatalogo)) {
            List<String> linhas = Files.readAllLines(ficheiroCatalogo, StandardCharsets.UTF_8);
            try {
                Lido lido = lerCatalogo(linhas, false);
                chunks.putAll(lido.entradas());
                // O R guardado ganha ao -Dtpf.R; o LeaderBot avisa se forem diferentes.
                fatorAtual = lido.cabecalho().fatorReplicacao();
                versaoManifesto = lido.cabecalho().versao();
            } catch (IllegalArgumentException e) {
                throw new IOException(e.getMessage(), e.getCause() != null ? e.getCause() : e);
            }
        }

        // Se o líder morreu entre gravar manifesto.bin e catalogo.txt, o manifesto.bin
        // tem uma versão maior: essa versão já foi usada e não pode ser reutilizada.
        Path manifesto = ficheiroManifesto();
        if (Files.exists(manifesto)) {
            try {
                ultimoManifesto = Wire.Manifesto.decode(
                        Files.readString(manifesto, StandardCharsets.UTF_8).strip());
                versaoManifesto = Math.max(versaoManifesto, ultimoManifesto.versao());
            } catch (IllegalArgumentException e) {
                throw new IOException("manifesto.bin inválido", e);
            }
        }
    }

    private static Map<String, Entrada> lerLinhas(List<String> linhas, int fatorReplicacao) {

        Map<String, Entrada> resultado = new HashMap<>();
        int numeroLinha = 0;

        for (String linha : linhas) {

            numeroLinha++;

            if (linha.isBlank()) {
                continue;
            }

            try {
                Entrada entrada = lerLinha(linha, fatorReplicacao);

                if (resultado.putIfAbsent(entrada.chunkId, entrada) != null) {
                    throw new IllegalArgumentException(
                            "Chunk duplicado no catalogo");
                }

            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException(
                        "Catalogo invalido na linha " + numeroLinha, e);
            }
        }

        return resultado;
    }

    private static Entrada lerLinha(String linha, int fatorReplicacao) {

        String[] partes = linha.split(";", -1);

        if (partes.length != 6) {
            throw new IllegalArgumentException(
                    "Formato de catalogo invalido");
        }

        String chunkId = partes[0];
        long lsnInicial = Long.parseLong(partes[1]);
        long lsnFinal = Long.parseLong(partes[2]);
        long tamanho = Long.parseLong(partes[3]);

        validarEntrada(chunkId, lsnInicial, lsnFinal, tamanho, fatorReplicacao);

        Entrada entrada = new Entrada(chunkId, lsnInicial, lsnFinal, tamanho, fatorReplicacao);

        if (!partes[4].isEmpty()) {
            for (String replicaId : partes[4].split(",", -1)) {
                if (!identificadorValido(replicaId)) {
                    throw new IllegalArgumentException("Replica invalida");
                }
                entrada.replicasConfirmadas.add(replicaId);
            }
        }

        // DURAVEL definitivo: um DURAVEL com menos cópias do que o mínimo é válido (perdeu
        // cópias depois de durável). Um SELADO que já atinge o mínimo é inconsistente.
        Estado guardado = Estado.valueOf(partes[5]);
        if (guardado == Estado.DURAVEL) {
            entrada.foiDuravel = true;
        } else if (entrada.atingeMinimo()) {
            throw new IllegalArgumentException("Estado inconsistente");
        }

        return entrada;
    }

    private List<String> linhasCatalogo() {

        List<String> linhas = new ArrayList<>();

        List<Entrada> ordenadas = chunks.values()
                .stream()
                .sorted((a, b) -> a.chunkId.compareTo(b.chunkId))
                .toList();

        for (Entrada entrada : ordenadas) {

            String replicas = String.join(",",
                    entrada.replicasConfirmadas.stream().sorted().toList());

            linhas.add(entrada.chunkId + ";" +
                    entrada.lsnInicial + ";" +
                    entrada.lsnFinal + ";" +
                    entrada.tamanho + ";" +
                    replicas + ";" +
                    entrada.estado());
        }

        return linhas;
    }

    // Guardar automaticamente após cada alteração ao conteúdo
    private void persistir() {
        // E2-04: qualquer alteração obriga a publicar um manifesto novo.
        alterado = true;
        escreverCatalogo();
    }

    // Reescreve catalogo.txt (cabeçalho com a última versão atribuída + linhas)
    private void escreverCatalogo() {
        if (ficheiroCatalogo == null) {
            return;
        }
        gravarDuravel(ficheiroCatalogo,
                serializar(versaoManifesto).getBytes(StandardCharsets.UTF_8));
    }

    /**
     * Escrita atómica e durável: ficheiro temporário na mesma pasta, fsync do
     * temporário, renomeação atómica e fsync da pasta (para a renomeação sobreviver
     * a uma falha de energia). No Windows não é possível abrir uma pasta para fsync;
     * aí o NTFS regista a renomeação no seu journal e o passo é ignorado.
     */
    /**
     * Rename atómico. No Windows, o rename por cima de um ficheiro que outro processo (antivírus,
     * indexador) tenha aberto por instantes falha com AccessDeniedException ou com
     * FileSystemException ("being used by another process"). Repete-se algumas
     * vezes (até ~1,5 s). Não muda a garantia: ou o destino fica com o conteúdo novo completo,
     * ou com o antigo.
     */
    static void moverAtomico(Path origem, Path destino) throws IOException {
        long espera = 5;
        for (int tentativa = 1; ; tentativa++) {
            try {
                Files.move(origem, destino,
                        StandardCopyOption.REPLACE_EXISTING,
                        StandardCopyOption.ATOMIC_MOVE);
                return;
            } catch (java.nio.file.FileSystemException e) {
                // AccessDeniedException ou FileSystemException genérica ("ficheiro em uso por
                // outro processo", ERROR_SHARING_VIOLATION). As outras subclasses (por exemplo,
                // NoSuchFileException) não são temporárias: não se repetem.
                boolean temporaria = e instanceof java.nio.file.AccessDeniedException
                        || e.getClass() == java.nio.file.FileSystemException.class;
                if (!temporaria || tentativa >= 20) {
                    throw e;
                }
                try {
                    Thread.sleep(espera);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw e;
                }
                espera = Math.min(espera * 2, 100);
            }
        }
    }

    static void gravarDuravel(Path destino, byte[] conteudo) {
        Path pasta = destino.getParent();
        Path temporario = null;
        try {
            temporario = Files.createTempFile(pasta, destino.getFileName() + "-", ".tmp");
            try (java.nio.channels.FileChannel ch = java.nio.channels.FileChannel.open(
                    temporario, java.nio.file.StandardOpenOption.WRITE)) {
                java.nio.ByteBuffer buf = java.nio.ByteBuffer.wrap(conteudo);
                while (buf.hasRemaining()) {
                    ch.write(buf);
                }
                ch.force(true);
            }
            moverAtomico(temporario, destino);
            temporario = null;
            try (java.nio.channels.FileChannel dir = java.nio.channels.FileChannel.open(
                    pasta, java.nio.file.StandardOpenOption.READ)) {
                dir.force(true);
            } catch (IOException ignorado) {
                // Windows: não suporta fsync de pastas.
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Erro ao gravar " + destino.getFileName()
                    + " (" + e.getClass().getSimpleName() + ": " + e.getMessage() + ")", e);
        } finally {
            if (temporario != null) {
                try {
                    Files.deleteIfExists(temporario);
                } catch (IOException ignorado) {
                    // Limpeza do ficheiro temporário
                }
            }
        }
    }
}
