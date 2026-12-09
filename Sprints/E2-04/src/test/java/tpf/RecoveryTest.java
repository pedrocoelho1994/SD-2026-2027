package tpf;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** E2-04: recuperação parcial só a partir das réplicas (com réplicas falsas). */
class RecoveryTest {

    private static final byte[] CHAVE = new byte[32];

    /** Réplicas falsas: cada uma responde com o que estiver em respostas (ou não responde). */
    static final class FonteFalsa implements Recovery.Total {
        final Map<String, Map<String, Wire.Data>> respostas = new HashMap<>();  // replica -> chunk -> DATA
        final List<String> pedidos = new ArrayList<>();                         // replica pedida
        final List<String> eventos = new ArrayList<>();

        @Override
        public Optional<Wire.Data> fetch(String replica, String chunkId, long t) {
            pedidos.add(replica);
            return Optional.ofNullable(respostas.getOrDefault(replica, Map.of()).get(chunkId));
        }

        @Override
        public void evento(String tipo, String detalhe) {
            eventos.add(tipo + " " + detalhe);
        }

        long contar(String prefixo) {
            return eventos.stream().filter(e -> e.startsWith(prefixo)).count();
        }

        // ---- recuperação total ----
        final java.util.ArrayDeque<List<Recovery.ManifestoRecebido>> rondasManifesto = new java.util.ArrayDeque<>();
        int recolhas;
        boolean comDados;
        boolean reconstruido;
        boolean inventariosPedidos;
        final List<String> guardados = new ArrayList<>();
        List<Registo> reescritos;
        long ultimo = -1;

        int conhecidas;                                     // 0: nenhuma réplica registada
        int responderam;
        // Quantas réplicas já responderam no fim de cada recolha (ligam-se aos poucos).
        final java.util.ArrayDeque<Integer> respostasPorRecolha = new java.util.ArrayDeque<>();

        @Override
        public List<Recovery.ManifestoRecebido> recolherManifestos(long esperaMs) {
            recolhas++;
            if (!respostasPorRecolha.isEmpty()) responderam = respostasPorRecolha.poll();
            return rondasManifesto.isEmpty() ? List.of() : rondasManifesto.poll();
        }

        @Override public boolean replicasComDados() { return comDados; }
        @Override public int replicasConhecidas() { return conhecidas; }
        @Override public int replicasQueResponderam() { return responderam; }
        @Override public void catalogoReconstruido() { reconstruido = true; }
        @Override public void pedirInventarios() { inventariosPedidos = true; }
        @Override public void guardarChunk(Recovery.ChunkObtido c) { guardados.add(c.dados().chunkId()); }
        @Override public void esperar(long ms) { }

        @Override
        public void reescreverRegistos(List<Registo> registos, long ultimoLsn) {
            reescritos = registos;
            ultimo = ultimoLsn;
        }
    }

    private Catalogo catalogo;
    private Registry registry;
    private Map<String, HeartbeatMonitor> monitores;
    private FonteFalsa fonte;
    private Recovery rec;

    @BeforeEach
    void preparar() {
        catalogo = new Catalogo();
        registry = new Registry();
        monitores = new ConcurrentHashMap<>();
        fonte = new FonteFalsa();
        rec = new Recovery(catalogo, registry, monitores, CHAVE, fonte);
        for (String id : List.of("A", "B", "C", "D")) {
            registry.registar(id, 1_000_000, 0);
        }
    }

    /** Sela os LSN [de, ate] num chunk, regista-o no catálogo e põe-no nas réplicas indicadas. */
    private Sealed chunk(long de, long ate, String... replicas) throws Exception {
        Chunk c = new Chunk();
        for (long lsn = de; lsn <= ate; lsn++) {
            c.adicionar(new Registo(lsn, Instant.ofEpochMilli(lsn * 1000), "autor", "arquivo", "texto " + lsn));
        }
        Sealed s = ChunkCrypto.seal(c.serializar(), CHAVE);
        catalogo.registar(s.chunkId(), de, ate, s.ciphertext().length, Wire.R);
        for (String r : replicas) {
            catalogo.confirmar(s.chunkId(), r);
            responder(r, s, s.ciphertext(), s.nonce());
        }
        return s;
    }

    private void responder(String replica, Sealed s, byte[] dados, byte[] nonce) {
        fonte.respostas.computeIfAbsent(replica, k -> new HashMap<>()).put(s.chunkId(),
                new Wire.Data(replica, "p", s.chunkId(), s.keyVersion(), s.salt(), nonce, dados));
    }

    private static List<Long> lsns(Recovery.Resultado r) {
        return r.registos().stream().map(Registo::lsn).toList();
    }

    @Test
    void devolveExatamenteOIntervaloOrdenadoPorLsn() throws Exception {
        chunk(11, 20, "A", "B", "C");
        chunk(1, 10, "A", "B", "C");
        chunk(21, 30, "A", "B", "C");

        Recovery.Resultado r = rec.recuperar(8, 23);
        List<Long> esperado = new ArrayList<>();
        for (long l = 8; l <= 23; l++) {
            esperado.add(l);
        }
        assertEquals(esperado, lsns(r));
        assertEquals("texto 8", r.registos().get(0).texto());
        assertTrue(r.emFalta().isEmpty());
        assertTrue(r.naoCobertos().isEmpty());
        assertEquals(0, fonte.contar("INTEGRIDADE"));
    }

    @Test
    void copiaCorrompidaEContornadaEGeraIntegridade() throws Exception {
        Sealed s = chunk(1, 10, "A", "B", "C");
        byte[] mau = s.ciphertext().clone();
        mau[5] ^= 1;
        responder("A", s, mau, s.nonce());                 // .bin alterado em A

        Recovery.Resultado r = rec.recuperar(1, 10);
        assertEquals(10, r.registos().size());
        assertEquals(List.of("A", "B"), fonte.pedidos);
        assertEquals(1, fonte.contar("INTEGRIDADE " + s.chunkId() + ";A"));
    }

    @Test
    void cabecalhoAlteradoFalhaNaTagGcm() throws Exception {
        Sealed s = chunk(1, 10, "A", "B");
        byte[] nonce = s.nonce().clone();
        nonce[0] ^= 1;
        responder("A", s, s.ciphertext(), nonce);          // hash certo, nonce errado

        Recovery.Resultado r = rec.recuperar(1, 10);
        assertEquals(10, r.registos().size());
        assertEquals(1, fonte.contar("INTEGRIDADE " + s.chunkId() + ";A"));
    }

    @Test
    void semRespostaPassaASeguinteSemIntegridade() throws Exception {
        Sealed s = chunk(1, 10, "A", "B");
        fonte.respostas.get("A").remove(s.chunkId());       // A não responde

        assertEquals(10, rec.recuperar(1, 10).registos().size());
        assertEquals(List.of("A", "B"), fonte.pedidos);
        assertEquals(0, fonte.contar("INTEGRIDADE"));
    }

    @Test
    void nenhumaCopiaValidaIndicaLsnEmFalta() throws Exception {
        chunk(1, 10, "A", "B");
        Sealed s = chunk(11, 20, "A", "B");
        byte[] mau = s.ciphertext().clone();
        mau[0] ^= 1;
        responder("A", s, mau, s.nonce());
        responder("B", s, mau, s.nonce());

        Recovery.Resultado r = rec.recuperar(5, 15);
        assertEquals(List.of(5L, 6L, 7L, 8L, 9L, 10L), lsns(r));
        assertEquals(List.of(new Recovery.Intervalo(11, 15)), r.emFalta());
        assertEquals(1, fonte.contar("ERRO"));
        assertEquals(2, fonte.contar("INTEGRIDADE"));
    }

    @Test
    void lsnSemChunkSaoIndicadosComoNaoCobertos() throws Exception {
        chunk(1, 10, "A");
        chunk(21, 30, "A");
        Recovery.Resultado r = rec.recuperar(5, 40);
        assertEquals(List.of(new Recovery.Intervalo(11, 20), new Recovery.Intervalo(31, 40)),
                r.naoCobertos());
        assertEquals(16, r.registos().size());
    }

    @Test
    void replicaMortaNaoEPedida() throws Exception {
        chunk(1, 10, "A", "B");
        registry.atualizarEstado("A", Registry.Estado.MORTA);
        rec.recuperar(1, 10);
        assertEquals(List.of("B"), fonte.pedidos);
    }

    @Test
    void ordemPeloAtrasoDosUltimosHeartbeats() {
        long p = Wire.PERIODO_HB_MS;
        // A: HB atrasados 300 ms; B: pontuais; C: sem medição (um só HB); D: SUSPEITA e pontual.
        monitores.put("A", monitor(0, p + 300, 2 * (p + 300)));
        monitores.put("B", monitor(0, p, 2 * p));
        monitores.put("C", monitor(0));
        monitores.put("D", monitor(0, p, 2 * p));
        registry.atualizarEstado("D", Registry.Estado.SUSPEITA);

        assertEquals(List.of("B", "A", "C", "D"), rec.ordenar(Set.of("A", "B", "C", "D")));
        assertEquals(300, monitores.get("A").atrasoMedioMs());
        assertEquals(0, monitores.get("B").atrasoMedioMs());
        assertEquals(-1, monitores.get("C").atrasoMedioMs());
    }

    @Test
    void empateDesempatadoPeloIdentificador() {
        assertEquals(List.of("A", "B", "C"), rec.ordenar(Set.of("C", "A", "B")));
    }

    @Test
    void historicoGuardaSoOsUltimosHeartbeats() {
        long p = Wire.PERIODO_HB_MS;
        HeartbeatMonitor m = new HeartbeatMonitor(0);
        long t = 0;
        m.onHeartbeat(t);
        t += p + 10_000;                // um intervalo muito longo (p. ex. réplica reiniciou)
        m.onHeartbeat(t);
        for (int i = 0; i < HeartbeatMonitor.HB_HISTORICO; i++) {
            t += p;
            m.onHeartbeat(t);
        }
        assertEquals(0, m.atrasoMedioMs());   // o intervalo longo já saiu do histórico
    }

    private static HeartbeatMonitor monitor(long... chegadas) {
        HeartbeatMonitor m = new HeartbeatMonitor(chegadas[0]);
        for (long t : chegadas) {
            m.onHeartbeat(t);
        }
        return m;
    }

    // ------------------------------------------------------------------
    // Recuperação total
    // ------------------------------------------------------------------

    /**
     * Prepara o cenário da Figura 4: o catálogo do líder antigo com 2 chunks (LSN 1-90) e os
     * manifestos v1 (antigo, só com o 1.º chunk) e v2. O catálogo do líder novo está vazio.
     */
    private Wire.Manifesto[] cenarioFigura4() throws Exception {
        Catalogo antigo = new Catalogo();
        Sealed c1 = chunkNoCatalogo(antigo, 1, 45, "A", "B", "C");
        Wire.Manifesto v1 = antigo.selarManifesto(CHAVE);
        chunkNoCatalogo(antigo, 46, 90, "B", "C", "D");
        Wire.Manifesto v2 = antigo.selarManifesto(CHAVE);
        assertNotNull(c1);
        return new Wire.Manifesto[] {v1, v2};
    }

    /** Como chunk(), mas regista noutro catálogo (o do líder antigo). */
    private Sealed chunkNoCatalogo(Catalogo cat, long de, long ate, String... replicas) throws Exception {
        Chunk c = new Chunk();
        for (long lsn = de; lsn <= ate; lsn++) {
            c.adicionar(new Registo(lsn, Instant.ofEpochMilli(lsn * 1000), "autor", "arquivo", "texto " + lsn));
        }
        Sealed s = ChunkCrypto.seal(c.serializar(), CHAVE);
        cat.registar(s.chunkId(), de, ate, s.ciphertext().length, Wire.R);
        for (String r : replicas) {
            cat.confirmar(s.chunkId(), r);
            responder(r, s, s.ciphertext(), s.nonce());
        }
        return s;
    }

    @Test
    void escolheAVersaoMaisAltaQueAutenticaEReconstroiTudo() throws Exception {
        Wire.Manifesto[] v = cenarioFigura4();
        fonte.rondasManifesto.add(List.of(
                new Recovery.ManifestoRecebido("A", v[0]),          // A regressa com v1
                new Recovery.ManifestoRecebido("B", v[1]),
                new Recovery.ManifestoRecebido("C", v[1])));

        Recovery.ResultadoTotal r = rec.recuperarTudo(fonte);

        assertEquals(2, r.versaoManifesto());
        assertEquals(1, fonte.contar("MANIFESTO-IGNORADO v1 de A"));
        assertEquals(1, fonte.contar("MANIFESTO-ESCOLHIDO v2 de B"));
        assertEquals(2, catalogo.tamanho());
        assertTrue(fonte.reconstruido && fonte.inventariosPedidos);
        assertEquals(2, fonte.guardados.size());                 // selados/ + desafios
        assertEquals(90, fonte.reescritos.size());
        assertEquals(1, fonte.reescritos.get(0).lsn());
        assertEquals(90, fonte.reescritos.get(89).lsn());
        assertEquals(90, fonte.ultimo);                         // retoma no 91
        assertEquals(1, fonte.contar("RECUPERADO 1;90;90"));
        assertEquals(3, catalogo.selarManifesto(CHAVE).versao()); // versão seguinte > recuperada
    }

    /** Falha 5: aceita o primeiro que autentica, mesmo antigo; o 2.º chunk (LSN 46-90) perde-se. */
    @Test
    void falha5AceitaOPrimeiroManifestoMesmoAntigo() throws Exception {
        Wire.Manifesto[] v = cenarioFigura4();
        fonte.rondasManifesto.add(List.of(
                new Recovery.ManifestoRecebido("A", v[0]),          // A responde primeiro, com v1
                new Recovery.ManifestoRecebido("B", v[1])));
        try {
            Falhas.definirParaTeste(5);
            Recovery.ResultadoTotal r = rec.recuperarTudo(fonte);
            assertEquals(1, r.versaoManifesto());
            assertEquals(1, fonte.contar("MANIFESTO-ESCOLHIDO v1 de A (FALHA 5"));
            assertEquals(1, catalogo.tamanho());
            assertEquals(45, r.nRegistos());
            assertEquals(45, fonte.ultimo);                     // o LSN seguinte seria o 46: reutilizado
        } finally {
            Falhas.definirParaTeste();
        }
    }

    @Test
    void manifestoAdulteradoOuForjadoERejeitado() throws Exception {
        Wire.Manifesto[] v = cenarioFigura4();
        Wire.Manifesto v1Como99 = new Wire.Manifesto(99, v[0].chunkId(), v[0].versaoChave(),
                v[0].salt(), v[0].nonce(), v[0].dados());
        byte[] outraChave = new byte[32];
        outraChave[0] = 7;
        Catalogo forjador = new Catalogo();
        forjador.registar("e".repeat(64), 1, 500, 4096, Wire.R);
        for (int i = 0; i < 50; i++) forjador.paraManifesto();
        Wire.Manifesto forjado = forjador.selarManifesto(outraChave);   // v51, chave errada

        fonte.rondasManifesto.add(List.of(
                new Recovery.ManifestoRecebido("A", v1Como99),
                new Recovery.ManifestoRecebido("D", forjado),
                new Recovery.ManifestoRecebido("C", v[1])));

        assertEquals(2, rec.recuperarTudo(fonte).versaoManifesto());
        assertEquals(2, fonte.contar("MANIFESTO-REJEITADO"));
    }

    @Test
    void semManifestoValidoComReplicasComDadosTentaDeNovo() throws Exception {
        Wire.Manifesto[] v = cenarioFigura4();
        fonte.comDados = true;
        fonte.rondasManifesto.add(List.of());                       // 1.ª recolha: nada
        fonte.rondasManifesto.add(List.of(new Recovery.ManifestoRecebido("B", v[1])));

        assertEquals(2, rec.recuperarTudo(fonte).versaoManifesto());
        assertEquals(2, fonte.recolhas);
        assertEquals(1, fonte.contar("ERRO nenhum manifesto valido"));
    }

    @Test
    void semManifestoESemDadosFicaComCatalogoVazio() {
        Recovery.ResultadoTotal r = rec.recuperarTudo(fonte);
        assertEquals(0, r.versaoManifesto());
        assertEquals(0, catalogo.tamanho());
        assertEquals(List.of(), fonte.reescritos);
        assertEquals(1, fonte.contar("RECUPERADO 0;0;0"));
    }

    /**
     * Incidente do ensaio 11a: 4 réplicas registadas, nenhuma ligada nos primeiros 10 s
     * (backoff de religação até 30 s). Não se pode concluir "catálogo vazio": espera-se.
     */
    @Test
    void semManifestoNemMaioriaDeRespostasContinuaAEsperar() throws Exception {
        Wire.Manifesto[] v = cenarioFigura4();
        fonte.conhecidas = 4;
        fonte.respostasPorRecolha.addAll(List.of(0, 2, 3));        // 2/4 ainda não é maioria
        fonte.rondasManifesto.add(List.of());
        fonte.rondasManifesto.add(List.of());
        fonte.rondasManifesto.add(List.of(new Recovery.ManifestoRecebido("B", v[1])));

        Recovery.ResultadoTotal r = rec.recuperarTudo(fonte);

        assertEquals(2, r.versaoManifesto());
        assertEquals(3, fonte.recolhas);
        assertEquals(2, fonte.contar("RECUPERACAO sem manifesto"));
        assertEquals(0, fonte.contar("RECUPERACAO nenhum manifesto"));
        assertEquals(2, catalogo.tamanho());
    }

    @Test
    void maioriaSemManifestoNemDadosConcluiCatalogoVazio() {
        fonte.conhecidas = 4;
        fonte.respostasPorRecolha.addAll(List.of(1, 3));            // 3/4: maioria

        Recovery.ResultadoTotal r = rec.recuperarTudo(fonte);

        assertEquals(0, r.versaoManifesto());
        assertEquals(2, fonte.recolhas);
        assertEquals(1, fonte.contar("RECUPERACAO sem manifesto: responderam 1/4 replicas, maioria 3"));
        assertEquals(1, fonte.contar("RECUPERACAO nenhum manifesto e nenhuma replica com dados (3/4"));
    }

    @Test
    void chunkSemCopiaValidaNaoReutilizaOsSeusLsn() throws Exception {
        Wire.Manifesto[] v = cenarioFigura4();
        fonte.respostas.values().forEach(m -> m.entrySet().removeIf(
                e -> e.getValue().dados().length > 0 && !catalogoTemLsn1(e.getKey())));
        fonte.rondasManifesto.add(List.of(new Recovery.ManifestoRecebido("B", v[1])));

        Recovery.ResultadoTotal r = rec.recuperarTudo(fonte);
        assertEquals(45, r.nRegistos());
        assertEquals(List.of(new Recovery.Intervalo(46, 90)), r.emFalta());
        assertEquals(90, fonte.ultimo);                         // 46-90 não são reutilizados
    }

    /** Verdadeiro se o chunk (pelo id) é o que começa no LSN 1, segundo o manifesto v1. */
    private boolean catalogoTemLsn1(String chunkId) {
        // Antes da recuperação o catálogo novo está vazio; identifica-se pelo conteúdo decifrado.
        try {
            for (var porReplica : fonte.respostas.values()) {
                Wire.Data d = porReplica.get(chunkId);
                if (d != null) {
                    byte[] claro = ChunkCrypto.open(new Sealed(chunkId, d.versaoChave(), d.salt(),
                            d.nonce(), d.dados()), CHAVE);
                    return Chunk.desserializar(claro).get(0).lsn() == 1;
                }
            }
        } catch (Exception e) {
            return false;
        }
        return false;
    }

    @Test
    void falhasLidasDaPropriedade() {
        assertEquals(Set.of(4, 5), Falhas.ler("4, 5"));
        assertEquals(Set.of(), Falhas.ler(""));
    }
}
