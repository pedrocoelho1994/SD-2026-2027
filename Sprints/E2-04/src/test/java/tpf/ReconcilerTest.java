package tpf;

import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** E2-04: reconciliador com um líder falso que regista o que lhe pedem. */
class ReconcilerTest {

    private static final byte[] CHAVE = new byte[32];
    private static final long MB = 1024 * 1024;

    /** Líder falso: guarda as chamadas em listas para os testes verificarem. */
    static final class LiderFalso implements Reconciler.Lider {
        final List<String> reparacoes = new ArrayList<>();      // "chunk<-origem copias=n"
        final List<String> enviados = new ArrayList<>();        // "topico|tipo"
        final List<String> eventos = new ArrayList<>();         // "TIPO detalhe"
        final Set<String> pendentes = new HashSet<>();
        final Set<String> locais = new HashSet<>();
        final Map<String, Wire.Data> respostasFetch = new HashMap<>();   // replica -> DATA
        final List<String> guardados = new ArrayList<>();
        final Map<String, byte[]> bytesLocais = new HashMap<>();
        final List<String> mensagens = new ArrayList<>();       // mensagens completas

        @Override
        public int reparar(String chunkId, java.util.function.Supplier<Set<String>> validas, String origem) {
            reparacoes.add(chunkId.substring(0, 2) + "<-" + origem + " copias=" + validas.get().size());
            pendentes.add(chunkId);
            return 1;
        }

        @Override
        public <T> T sobMonitor(java.util.function.Supplier<T> decisao) { return decisao.get(); }

        @Override public boolean pendente(String c) { return pendentes.contains(c); }
        @Override public boolean temBytesLocais(String c) { return locais.contains(c); }

        Runnable duranteFetch = () -> { };                      // p. ex. um ACK que chega entretanto

        @Override
        public Optional<Wire.Data> fetch(String replica, String chunkId, long t) {
            duranteFetch.run();
            return Optional.ofNullable(respostasFetch.get(replica));
        }

        @Override public void guardarLocal(Wire.Data d) { guardados.add(d.replica()); }
        @Override public Optional<byte[]> lerLocal(String c) { return Optional.ofNullable(bytesLocais.get(c)); }
        @Override public void enviar(String t, String m) { enviados.add(t + "|" + Wire.tipo(m)); mensagens.add(m); }

        /** Último POSSE? enviado. */
        Wire.PedidoPosse ultimoPedidoPosse() {
            for (int i = mensagens.size() - 1; i >= 0; i--) {
                if (Wire.tipo(mensagens.get(i)).equals("POSSE?")) {
                    return Wire.PedidoPosse.decode(mensagens.get(i));
                }
            }
            throw new AssertionError("nenhum POSSE? enviado");
        }
        @Override public void evento(String t, String d) { eventos.add(t + " " + d); }

        /** Versão do manifesto anunciada no HB (por omissão 0, como uma réplica nova). */
        final Map<String, Long> versoes = new HashMap<>();
        @Override public long versaoManifestoDe(String r) { return versoes.getOrDefault(r, 0L); }

        long contar(String prefixo) {
            return eventos.stream().filter(e -> e.startsWith(prefixo)).count();
        }
    }

    private Catalogo catalogo;
    private Registry registry;
    private LiderFalso lider;
    private Reconciler rec;
    private Desafios desafios;

    @BeforeEach
    void preparar() {
        catalogo = new Catalogo();
        registry = new Registry();
        lider = new LiderFalso();
        desafios = new Desafios();
        rec = new Reconciler(catalogo, registry, CHAVE, lider, desafios);
        // livre: A=10, B=20, C=30, D=5, E=40 MB
        long[] usados = {90, 80, 70, 95, 60};
        String[] ids = {"A", "B", "C", "D", "E"};
        for (int i = 0; i < ids.length; i++) {
            registry.registar(ids[i], 100 * MB, usados[i] * MB);
        }
    }

    private String chunk(char c, long lsn, String... replicas) {
        String id = String.valueOf(c).repeat(64);
        catalogo.registar(id, lsn, lsn + 9, 4096, Wire.R);
        for (String r : replicas) {
            catalogo.confirmar(id, r);
        }
        return id;
    }

    @Test
    void copiaEmReplicaMortaNaoContaESuspeitaConta() {
        String c1 = chunk('1', 1, "A", "B", "C");
        String c2 = chunk('2', 11, "A", "B", "C");
        lider.locais.add(c1);
        lider.locais.add(c2);
        registry.atualizarEstado("A", Registry.Estado.MORTA);
        registry.atualizarEstado("B", Registry.Estado.SUSPEITA);

        assertEquals(2, rec.repararSubreplicados());
        assertEquals(List.of("11<-selados copias=2", "22<-selados copias=2"), lider.reparacoes);
        assertEquals(2, lider.contar("SUBREPLICADO"));

        // Ronda seguinte antes dos ACK: os dois estão pendentes, nada é reenviado e o
        // SUBREPLICADO não se repete.
        assertEquals(0, rec.repararSubreplicados());
        assertEquals(2, lider.reparacoes.size());
        assertEquals(2, lider.contar("SUBREPLICADO"));
    }

    @Test
    void decisaoDeReparacaoReleAsCopiasDepoisDoFetch() throws Exception {
        // A ronda vê 2/3 e faz FETCH (pode demorar segundos). Entretanto chega o ACK de uma
        // reparação anterior e o chunk passa a 3/3. A decisão, sob o monitor, tem de ver 3.
        Sealed s = ChunkCrypto.seal(new byte[4096], CHAVE);
        catalogo.registar(s.chunkId(), 1, 10, 4096, Wire.R);
        catalogo.confirmar(s.chunkId(), "B");
        catalogo.confirmar(s.chunkId(), "C");
        lider.respostasFetch.put("B", new Wire.Data("B", "p", s.chunkId(), 1, s.salt(), s.nonce(), s.ciphertext()));
        lider.duranteFetch = () -> catalogo.confirmar(s.chunkId(), "E");

        rec.repararSubreplicados();
        assertEquals(s.chunkId().substring(0, 2) + "<-B copias=3", lider.reparacoes.get(0));
    }

    @Test
    void menosCopiasPrimeiro() {
        String duas = chunk('1', 1, "A", "B");
        String uma = chunk('2', 11, "A");
        lider.locais.add(duas);
        lider.locais.add(uma);

        rec.repararSubreplicados();
        assertEquals(List.of("22<-selados copias=1", "11<-selados copias=2"), lider.reparacoes);
    }

    @Test
    void semBytesLocaisFazFetchEVerificaHashAntes() throws Exception {
        Sealed s = ChunkCrypto.seal(new byte[4096], CHAVE);
        catalogo.registar(s.chunkId(), 1, 10, 4096, Wire.R);
        catalogo.confirmar(s.chunkId(), "B");
        catalogo.confirmar(s.chunkId(), "C");

        // B responde com bytes adulterados, C com os corretos.
        byte[] maus = s.ciphertext().clone();
        maus[0] ^= 1;
        lider.respostasFetch.put("B", new Wire.Data("B", "p", s.chunkId(), 1, s.salt(), s.nonce(), maus));
        lider.respostasFetch.put("C", new Wire.Data("C", "p", s.chunkId(), 1, s.salt(), s.nonce(), s.ciphertext()));

        assertEquals(1, rec.repararSubreplicados());
        assertEquals(1, lider.contar("INTEGRIDADE " + s.chunkId() + ";B"));
        assertEquals(List.of("C"), lider.guardados);
        assertEquals(s.chunkId().substring(0, 2) + "<-C copias=2", lider.reparacoes.get(0));
    }

    @Test
    void excessoApagaNasReplicasComMenosEspacoLivre() {
        String c = chunk('1', 1, "A", "B", "C", "D", "E");

        assertEquals(2, rec.removerExcesso());
        // Menos livre: D (5 MB) e A (10 MB).
        assertEquals(List.of("tpf-r-D|DELETE", "tpf-r-A|DELETE"), lider.enviados);
        assertEquals(Set.of("B", "C", "E"), catalogo.copias(c));
        assertEquals(1, lider.contar("EXCESSO"));
        assertEquals(2, lider.contar("REMOVIDO"));
    }

    @Test
    void excessoIgnoraChunkPendenteEConvergeParaNovoR() {
        String c = chunk('1', 1, "A", "B", "C");
        lider.pendentes.add(c);
        catalogo.definirFatorReplicacao(2);
        assertEquals(0, rec.removerExcesso());           // pendente: espera pelos ACK

        lider.pendentes.clear();
        assertEquals(1, rec.removerExcesso());           // /config r 2 -> apaga 1
        assertEquals(2, catalogo.copias(c).size());
    }

    @Test
    void manifestoPublicadoQuandoCatalogoMudaESoAsVivas() {
        chunk('1', 1, "A", "B", "C");
        registry.atualizarEstado("E", Registry.Estado.MORTA);

        assertEquals(1, rec.publicarManifesto());
        assertEquals(4, lider.enviados.stream().filter(e -> e.endsWith("|MANIFESTO")).count());
        assertFalse(lider.enviados.contains("tpf-r-E|MANIFESTO"));

        // Sem alterações e dentro de MANIFESTO_MS: não publica.
        assertEquals(0, rec.publicarManifesto());

        // Uma confirmação nova altera o catálogo: versão 2.
        catalogo.confirmar("1".repeat(64), "D");
        assertEquals(2, rec.publicarManifesto());
    }

    @Test
    void primeiraRondaReenviaOsBytesDoUltimoManifesto() throws Exception {
        chunk('1', 1, "A", "B", "C");
        Wire.Manifesto anterior = catalogo.selarManifesto(CHAVE);

        Reconciler novo = new Reconciler(catalogo, registry, CHAVE, lider, desafios);
        assertEquals(anterior.versao(), novo.publicarManifesto());
        assertEquals(1, lider.contar("MANIFESTO " + anterior.versao() + " (reenvio)"));
        assertEquals(anterior.versao(), catalogo.versaoManifesto());   // não gastou versão
    }

    // ------------------------------------------------------------------
    // Desafios de posse e INVENTARIO
    // ------------------------------------------------------------------

    /** Chunk com bytes reais em "selados/" do líder falso. */
    private String chunkComBytes(char c, String... replicas) {
        byte[] bytes = new byte[8192];
        new java.util.Random(c).nextBytes(bytes);
        String id = chunk(c, 1, replicas);
        lider.bytesLocais.put(id, bytes);
        return id;
    }

    /** O que uma réplica honesta responderia. */
    private String respostaHonesta(String chunkId, Wire.PedidoPosse q) {
        return Desafios.resposta(q.nonce(), lider.bytesLocais.get(chunkId), q.inicio(), q.comprimento());
    }

    @Test
    void posseCertaOkErradaRetiraCopia() {
        String c = chunkComBytes('1', "A");
        assertTrue(rec.desafiar("A", c));
        Wire.PedidoPosse q = lider.ultimoPedidoPosse();
        assertEquals(Wire.DESAFIO_BYTES, q.comprimento());
        rec.onPosse("A", new Wire.Posse("A", q.pedido(), respostaHonesta(c, q)));
        assertEquals(1, lider.contar("POSSE " + c + " A OK"));
        assertEquals(Set.of("A"), catalogo.copias(c));

        assertTrue(rec.desafiar("A", c));
        Wire.PedidoPosse q2 = lider.ultimoPedidoPosse();
        assertNotEquals(q.pedido(), q2.pedido());
        rec.onPosse("A", new Wire.Posse("A", q2.pedido(), "00".repeat(32)));
        assertEquals(1, lider.contar("POSSE_FALHOU " + c + ";A resposta errada"));
        assertEquals(Set.of(), catalogo.copias(c));
    }

    /** A réplica mandou um HB depois de o desafio sair: está a funcionar. */
    private void heartbeatDepoisDoDesafio(String id) throws InterruptedException {
        Thread.sleep(3);
        registry.registar(id, 100 * MB, registry.obter(id).orElseThrow().utilizado());
    }

    /** Decisão do Tiago (opção a): réplica parada por inteiro (sem HB desde o desafio). */
    @Test
    void semRespostaDeReplicaSemHbFicaAdiada() {
        String c = chunkComBytes('1', "A", "B");
        rec.desafiar("A", c);
        Wire.PedidoPosse q = lider.ultimoPedidoPosse();
        rec.expirarPosse(q.pedido());                       // nenhum HB de A desde o desafio
        assertEquals(1, lider.contar("POSSE-ADIADA " + c + ";A"));
        assertEquals(0, lider.contar("POSSE_FALHOU"));
        assertEquals(Set.of("A", "B"), catalogo.copias(c));
        assertEquals(0, rec.desafiosEmCurso());
    }

    /** Decisão do Tiago (opção a): réplica que entretanto ficou SUSPEITA. */
    @Test
    void semRespostaDeReplicaSuspeitaFicaAdiada() throws InterruptedException {
        String c = chunkComBytes('1', "A", "B");
        rec.desafiar("A", c);
        Wire.PedidoPosse q = lider.ultimoPedidoPosse();
        heartbeatDepoisDoDesafio("A");
        registry.atualizarEstado("A", Registry.Estado.SUSPEITA);
        rec.expirarPosse(q.pedido());
        assertEquals(1, lider.contar("POSSE-ADIADA " + c + ";A"));
        assertEquals(Set.of("A", "B"), catalogo.copias(c));
    }

    /** Uma resposta errada é prova de que os bytes não estão lá, mesmo de uma réplica SUSPEITA. */
    @Test
    void respostaErradaDeReplicaSuspeitaFalhaNaMesma() {
        String c = chunkComBytes('1', "A", "B");
        rec.desafiar("A", c);
        Wire.PedidoPosse q = lider.ultimoPedidoPosse();
        registry.atualizarEstado("A", Registry.Estado.SUSPEITA);
        rec.onPosse("A", new Wire.Posse("A", q.pedido(), "00".repeat(32)));
        assertEquals(1, lider.contar("POSSE_FALHOU " + c + ";A resposta errada"));
        assertEquals(Set.of("B"), catalogo.copias(c));
    }

    @Test
    void semRespostaFalhaERespostaTardiaEIgnorada() throws InterruptedException {
        String c = chunkComBytes('1', "A", "B");
        rec.desafiar("A", c);
        Wire.PedidoPosse q = lider.ultimoPedidoPosse();
        heartbeatDepoisDoDesafio("A");                       // continua a mandar HB, mas não responde
        rec.expirarPosse(q.pedido());                       // passou ACK_TIMEOUT_MS
        assertEquals(1, lider.contar("POSSE_FALHOU " + c + ";A sem resposta"));
        assertEquals(Set.of("B"), catalogo.copias(c));

        rec.onPosse("A", new Wire.Posse("A", q.pedido(), respostaHonesta(c, q)));  // tardia
        assertEquals(0, lider.contar("POSSE " + c + " A OK"));
        assertEquals(0, rec.desafiosEmCurso());
    }

    @Test
    void respostaDeOutraReplicaEIgnorada() {
        String c = chunkComBytes('1', "A", "B");
        rec.desafiar("A", c);
        Wire.PedidoPosse q = lider.ultimoPedidoPosse();
        rec.onPosse("B", new Wire.Posse("B", q.pedido(), respostaHonesta(c, q)));
        assertEquals(1, rec.desafiosEmCurso());             // continua à espera da de A
    }

    @Test
    void cadaDesafioUsadoUmaVezERegeneradoQuandoAcaba() {
        String c = chunkComBytes('1', "A");
        Set<String> nonces = new HashSet<>();
        for (int i = 0; i < Wire.DESAFIOS_POR_CHUNK * 2; i++) {
            assertTrue(rec.desafiar("A", c));
            nonces.add(java.util.HexFormat.of().formatHex(lider.ultimoPedidoPosse().nonce()));
        }
        assertEquals(Wire.DESAFIOS_POR_CHUNK * 2, nonces.size());   // nunca repetido

        String semBytes = chunk('2', 11, "A");
        assertFalse(rec.desafiar("A", semBytes));
    }

    @Test
    void sorteioNormalEnviaUmDesafioSoAReplicasVivas() {
        chunkComBytes('1', "A", "B");
        registry.atualizarEstado("A", Registry.Estado.SUSPEITA);
        assertEquals(1, rec.desafiarPosse());
        assertEquals(List.of("tpf-r-B|POSSE?"), lider.enviados);
    }

    @Test
    void inventarioApagaDesconhecidosEDesafiaCopiasNovasLogo() {
        String c = chunkComBytes('1', "A", "B");
        String desconhecido = "f".repeat(64);

        rec.onInventario("C", List.of(c, desconhecido), false, true);

        assertTrue(lider.enviados.contains("tpf-r-C|DELETE"));
        assertEquals(Set.of("A", "B", "C"), catalogo.copias(c));
        assertTrue(lider.enviados.contains("tpf-r-C|POSSE?"));           // opção (c): logo
        assertEquals(c, lider.ultimoPedidoPosse().chunkId());
    }

    /** Ensaio ao vivo: chunk acabado de selar com 1 ACK de 3, STORE ainda em curso. */
    @Test
    void distribuicaoEmCursoNaoEAnunciadaComoSubreplicada() {
        String c = chunk('1', 1, "A");
        lider.pendentes.add(c);
        assertEquals(0, rec.repararSubreplicados());
        assertEquals(0, lider.contar("SUBREPLICADO"));
        // Os ACK em falta não chegaram (reserva expirou): agora sim, é sub-replicado.
        lider.pendentes.remove(c);
        lider.locais.add(c);
        assertEquals(1, rec.repararSubreplicados());
        assertEquals(1, lider.contar("SUBREPLICADO " + c + " 1/3"));
    }

    /** Falha 4: só as VIVA contam, por isso uma réplica SUSPEITA já provoca reparação. */
    @Test
    void falha4SuspeitaJaProvocaReparacao() {
        String c1 = chunk('1', 1, "A", "B", "C");
        lider.locais.add(c1);
        registry.atualizarEstado("B", Registry.Estado.SUSPEITA);
        assertEquals(0, rec.repararSubreplicados());                    // sem a falha: B conta
        try {
            Falhas.definirParaTeste(4);
            assertEquals(1, rec.repararSubreplicados());
            assertEquals(List.of("11<-selados copias=2"), lider.reparacoes);
        } finally {
            Falhas.definirParaTeste();
        }
    }

    /** Incidente do ensaio 11a: líder com catálogo vazio (v0) e réplicas com o manifesto v22. */
    @Test
    void replicaComManifestoMaisRecenteNaoRecebeDelete() {
        String c = chunkComBytes('1', "A", "B");
        String desconhecido = "f".repeat(64);
        lider.versoes.put("C", 22L);

        assertEquals(1, rec.onInventario("C", List.of(c, desconhecido), false, true));

        assertFalse(lider.enviados.contains("tpf-r-C|DELETE"));
        assertEquals(1, lider.contar("DELETE-ADIADO C: 1 chunks"));
        assertEquals(Set.of("A", "B", "C"), catalogo.copias(c));         // o resto aplica-se
    }

    @Test
    void inventarioAntesDoPrimeiroHbAdiaODelete() {
        lider.versoes.put("C", -1L);                                    // ainda sem HB
        assertEquals(1, rec.onInventario("C", List.of("f".repeat(64)), false, true));
        assertFalse(lider.enviados.contains("tpf-r-C|DELETE"));
        assertEquals(1, lider.contar("DELETE-ADIADO"));
    }

    @Test
    void replicaComManifestoIgualOuAntigoRecebeDelete() {
        catalogo.paraManifesto();
        catalogo.paraManifesto();                                       // líder em v2
        lider.versoes.put("C", 2L);
        lider.versoes.put("D", 1L);
        assertEquals(0, rec.onInventario("C", List.of("f".repeat(64)), false, true));
        assertEquals(0, rec.onInventario("D", List.of("e".repeat(64)), false, true));
        assertTrue(lider.enviados.contains("tpf-r-C|DELETE"));
        assertTrue(lider.enviados.contains("tpf-r-D|DELETE"));
        assertEquals(0, lider.contar("DELETE-ADIADO"));
    }

    @Test
    void copiaSemDesafioPossivelFicaPorVerificarAteHaverBytes() {
        String c = chunk('1', 1, "A", "B");                            // sem bytes locais
        rec.onInventario("C", List.of(c), false, true);
        assertEquals(Set.of("A", "B", "C"), catalogo.copias(c));
        assertFalse(lider.enviados.contains("tpf-r-C|POSSE?"));

        byte[] bytes = new byte[4096];
        lider.bytesLocais.put(c, bytes);                                // p. ex. depois de um FETCH
        registry.atualizarEstado("A", Registry.Estado.MORTA);
        registry.atualizarEstado("B", Registry.Estado.MORTA);
        registry.atualizarEstado("C", Registry.Estado.SUSPEITA);        // fora do sorteio normal
        assertEquals(1, rec.desafiarPosse());
        assertEquals(List.of("tpf-r-C|POSSE?"), lider.enviados);
    }

    @Test
    void inventarioRetiraCopiaPerdidaERegistaRegresso() {
        String c1 = chunk('1', 1, "A", "B", "C");
        String c2 = chunk('2', 11, "A", "B", "C");
        rec.onInventario("A", List.of(c1), true, true);
        assertEquals(1, lider.contar("REGRESSO A"));
        assertEquals(1, lider.contar("COPIA_PERDIDA " + c2 + " A"));
        assertEquals(Set.of("B", "C"), catalogo.copias(c2));
        assertEquals(Set.of("A", "B", "C"), catalogo.copias(c1));
        assertFalse(lider.enviados.contains("tpf-r-A|POSSE?"));        // c1 já estava registada
    }

    @Test
    void copiaPerdidaMudaOCatalogoParaHaverNovoManifesto() {
        String c1 = chunk('1', 1, "A", "B", "C");
        rec.publicarManifesto();
        assertFalse(catalogo.alteradoDesdeManifesto());
        rec.onInventario("A", List.of(), false, true);
        assertEquals(1, lider.contar("COPIA_PERDIDA " + c1 + " A"));
        assertTrue(catalogo.alteradoDesdeManifesto());              // a ronda seguinte publica
    }

    @Test
    void copiaPerdidaNaoRetiraNadaForaDoEstadoNormal() {
        String c1 = chunk('1', 1, "A", "B", "C");
        String c2 = chunk('2', 11, "A", "B");
        rec.onInventario("C", List.of(c2), false, false);           // p. ex. RECONSTRUINDO
        assertEquals(Set.of("A", "B", "C"), catalogo.copias(c1));   // não retirada
        assertEquals(Set.of("A", "B", "C"), catalogo.copias(c2));   // acrescentar continua
        assertEquals(0, lider.contar("COPIA_PERDIDA"));
    }

    @Test
    void copiaConfirmadaHaPoucoNaoERetiradaPorInventarioAtrasado() {
        String c1 = chunk('1', 1, "A", "B", "C");
        String c2 = chunk('2', 11, "A", "B", "C");
        rec.copiaConfirmada(c1, "A");                               // ACK acabado de chegar
        rec.onInventario("A", List.of(), false, true);              // inventário de antes da escrita
        assertEquals(Set.of("A", "B", "C"), catalogo.copias(c1));
        assertEquals(1, lider.contar("COPIA_PERDIDA-ADIADA " + c1 + " A"));
        assertEquals(Set.of("B", "C"), catalogo.copias(c2));        // a outra sai normalmente
        assertEquals(1, lider.contar("COPIA_PERDIDA " + c2 + " A"));
    }

    @Test
    void desafiosPersistidosEConsumidosDoFicheiro() throws Exception {
        java.nio.file.Path f = java.nio.file.Files.createTempDirectory("d").resolve("desafios.txt");
        Desafios d = new Desafios(f);
        d.gerar("c".repeat(64), new byte[2048]);
        d.consumir("c".repeat(64));
        Desafios reaberto = new Desafios(f);
        assertEquals(Wire.DESAFIOS_POR_CHUNK - 1, reaberto.restantes("c".repeat(64)));
        String linha = java.nio.file.Files.readAllLines(f).get(0);
        assertEquals(5, linha.split(";", -1).length);
    }

    @Test
    void bytesLocaisCorrompidosSaoDetetadosEVaiPorFetch() throws Exception {
        Sealed s = ChunkCrypto.seal(new byte[4096], CHAVE);
        catalogo.registar(s.chunkId(), 1, 10, 4096, Wire.R);
        catalogo.confirmar(s.chunkId(), "C");
        byte[] estragado = s.ciphertext().clone();
        estragado[0] ^= 1;
        lider.locais.add(s.chunkId());
        lider.bytesLocais.put(s.chunkId(), estragado);           // selados/ alterado
        lider.respostasFetch.put("C", new Wire.Data("C", "p", s.chunkId(), 1, s.salt(), s.nonce(), s.ciphertext()));

        assertEquals(1, rec.repararSubreplicados());
        assertEquals(1, lider.contar("INTEGRIDADE " + s.chunkId() + ";selados"));
        assertEquals(List.of("C"), lider.guardados);
    }
}
