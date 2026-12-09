package tpf;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** E2-04 - ArquivoCheck: verificação do arquivo só a partir de ficheiros. */
class ArquivoCheckTest {

    @TempDir
    Path tmp;

    Path lider, repA, repB, repC, ref, falhas;
    String chunkX, chunkY;
    byte[] bytesX = "cifrado-X-sem-texto".getBytes(StandardCharsets.ISO_8859_1);
    byte[] bytesY = "cifrado-Y-sem-texto".getBytes(StandardCharsets.ISO_8859_1);

    @BeforeEach
    void preparar() throws Exception {
        lider = Files.createDirectories(tmp.resolve("lider"));
        repA = Files.createDirectories(tmp.resolve("dados-A"));
        repB = Files.createDirectories(tmp.resolve("dados-B"));
        repC = Files.createDirectories(tmp.resolve("dados-C"));
        chunkX = sha(bytesX);
        chunkY = sha(bytesY);

        // Referência (líder antigo): 6 LSN aceites; X = 1-3 DURAVEL; Y = 4-5 selado sem DURAVEL; 6 nunca selado.
        StringBuilder r = new StringBuilder();
        for (int i = 1; i <= 6; i++) {
            r.append("2026-12-08T10:00:0").append(i).append("Z;REGISTO;lsn=").append(i)
                    .append(" canal=arquivo autor=ana\n");
        }
        r.append("2026-12-08T10:00:07Z;SELADO;chunkId=").append(chunkX).append(" lsn=1-3 tamanho=8192\n");
        r.append("2026-12-08T10:00:08Z;DURAVEL;").append(chunkX).append('\n');
        r.append("2026-12-08T10:00:09Z;SELADO;chunkId=").append(chunkY).append(" lsn=4-5 tamanho=8192\n");
        // Falha de A às 10:01:00, MORTA às 10:01:10, reparação de X de selados para C e ACK às 10:01:12.
        r.append("2026-12-08T10:01:10Z;ESTADO;A SUSPEITA -> MORTA\n");
        r.append("2026-12-08T10:01:11Z;REPARACAO;").append(chunkX).append(";selados;C\n");
        r.append("2026-12-08T10:01:12Z;ACK;").append(chunkX).append(" C\n");
        r.append("2026-12-08T10:01:13Z;POSSE_FALHOU;").append(chunkX).append(";B timeout\n");
        r.append("2026-12-08T10:01:14Z;COPIA_PERDIDA;").append(chunkX).append(" C\n");
        r.append("2026-12-08T10:01:15Z;COPIA_PERDIDA-ADIADA;").append(chunkX).append(" C (ACK ha 10 ms)\n");
        ref = tmp.resolve("eventos-lider-antes.txt");
        Files.writeString(ref, r.toString());

        falhas = tmp.resolve("falhas.txt");
        Files.writeString(falhas, "A;2026-12-08T10:01:00Z\n");

        // Disco final do líder: só os LSN 1-3 recuperados; catálogo com X em B e C (R=3).
        Files.writeString(lider.resolve("registos.log"), registo(1) + registo(2) + registo(3));
        Files.writeString(lider.resolve("catalogo.txt"),
                "TPF-CATALOGO;1;9;3;4;1\n" + chunkX + ";1;3;8192;B,C;DURAVEL\n");

        // Réplicas: B e C com X válido; A com X corrompido e um órfão.
        guardar(repB, chunkX, bytesX);
        guardar(repC, chunkX, bytesX);
        guardar(repA, chunkX, "adulterado".getBytes(StandardCharsets.ISO_8859_1));
        guardar(repA, chunkY, bytesY);
        for (String id : List.of("A", "B", "C")) {
            Files.writeString(tmp.resolve("eventos-" + id + ".txt"),
                    "2026-12-08T09:59:00Z;ARRANQUE;" + id + " quota=1000\n");
        }
    }

    private static String registo(long lsn) {
        String texto = "segredo numero " + lsn + " do cliente";
        return lsn + ";2026-12-08T10:00:00Z;ana;arquivo;"
                + Base64.getEncoder().encodeToString(texto.getBytes(StandardCharsets.UTF_8)) + "\n";
    }

    private static void guardar(Path rep, String chunk, byte[] bytes) throws Exception {
        Files.write(rep.resolve(chunk + ".bin"), bytes);
        Files.writeString(rep.resolve(chunk + ".hdr"), "cabecalho");
    }

    private static String sha(byte[] b) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(b));
    }

    private String correr(String... args) throws Exception {
        ByteArrayOutputStream buf = new ByteArrayOutputStream();
        try (PrintStream ps = new PrintStream(buf, true, StandardCharsets.UTF_8)) {
            new ArquivoCheck(ArquivoCheck.lerArgumentos(args), ps).executar();
        }
        return buf.toString(StandardCharsets.UTF_8);
    }

    // ---------------- argumentos ----------------

    @Test
    void referenciaEmQualquerPosicaoEFicheiroEFalhas() {
        ArquivoCheck.Argumentos a = ArquivoCheck.lerArgumentos(new String[] {
                "--referencia", ref.toString(), lider.toString(), repA.toString(), falhas.toString(), repB.toString()});
        assertEquals(lider, a.lider());
        assertEquals(List.of(repA, repB), a.replicas());
        assertEquals(falhas, a.falhas());
        assertEquals(ref, a.referencia());

        ArquivoCheck.Argumentos b = ArquivoCheck.lerArgumentos(new String[] {
                lider.toString(), repA.toString(), "--referencia", ref.toString()});
        assertEquals(ref, b.referencia());
        assertNull(b.falhas());
    }

    @Test
    void referenciaInexistenteTerminaComErro() {
        assertThrows(IllegalArgumentException.class, () -> ArquivoCheck.lerArgumentos(new String[] {
                lider.toString(), repA.toString(), "--referencia", tmp.resolve("nao-existe.txt").toString()}));
        assertThrows(IllegalArgumentException.class, () -> ArquivoCheck.lerArgumentos(new String[] {
                lider.toString(), repA.toString(), "--referencia"}));
    }

    @Test
    void caminhoInexistenteOuSemReplicasTerminaComErro() {
        assertThrows(IllegalArgumentException.class, () -> ArquivoCheck.lerArgumentos(new String[] {
                lider.toString(), tmp.resolve("dados-Z").toString()}));
        assertThrows(IllegalArgumentException.class, () -> ArquivoCheck.lerArgumentos(new String[] {
                lider.toString(), falhas.toString()}));
    }

    // ---------------- secções ----------------

    @Test
    void durabilidadeComReferenciaClassificaOsEmFalta() throws Exception {
        String s = correr(lider.toString(), repA.toString(), repB.toString(), repC.toString(),
                "--referencia", ref.toString());
        assertTrue(s.contains("Aceites na referencia: 6"), s);
        assertTrue(s.contains("nunca selados:        1 [6]"), s);
        assertTrue(s.contains("selados sem DURAVEL:  2 [4-5]"), s);
        assertTrue(s.contains("Registos DURAVEIS perdidos: 0"), s);
    }

    @Test
    void duravelPerdidoEAssinaladoComoViolacao() throws Exception {
        Files.writeString(lider.resolve("registos.log"), registo(1) + registo(3));
        String s = correr(lider.toString(), repB.toString(), "--referencia", ref.toString());
        assertTrue(s.contains("Registos DURAVEIS perdidos: 1 [2]   <-- VIOLACAO"), s);
    }

    @Test
    void lsnReutilizadoPeloLiderNovoContaComoEmFalta() throws Exception {
        // O LSN 4 (selado sem DURAVEL, perdido) foi dado a outro registo depois da recuperação.
        Files.writeString(lider.resolve("registos.log"), registo(1) + registo(2) + registo(3)
                + "4;2026-12-08T11:00:00Z;ana;arquivo;"
                + Base64.getEncoder().encodeToString("novo".getBytes(StandardCharsets.UTF_8)) + "\n");
        String s = correr(lider.toString(), repB.toString(), "--referencia", ref.toString());
        assertTrue(s.contains("selados sem DURAVEL:  2 [4-5]"), s);
        assertTrue(s.contains("LSN reutilizados pelo lider novo (outro registo com o mesmo LSN): 1 [4]"), s);
        assertTrue(s.contains("Registos DURAVEIS perdidos: 0"), s);
    }

    @Test
    void semReferenciaSoDetetaBuracos() throws Exception {
        Files.writeString(lider.resolve("registos.log"), registo(1) + registo(3));
        String s = correr(lider.toString(), repB.toString());
        assertTrue(s.contains("Buracos (nunca selados ou selados sem DURAVEL, indeterminado): 1 [2]"), s);
        assertTrue(s.contains("indeterminados"), s);
    }

    @Test
    void replicacaoCompararCatalogoComFicheirosReais() throws Exception {
        String s = correr(lider.toString(), repA.toString(), repB.toString(), repC.toString());
        assertTrue(s.contains("real=[B, C] corrompida=[A]"), s);
        assertTrue(s.contains("R=3 | chunks com <R=1 | =R=0 | >R=0 | catalogo diferente da realidade=0 | orfaos=1"), s);
        assertTrue(s.contains(chunkY.substring(0, 12) + " (desconhecido do catalogo) em [A]"), s);
    }

    @Test
    void ocupacaoUsaQuotaDoArranqueEDesvioPadrao() throws Exception {
        String s = correr(lider.toString(), repB.toString(), repC.toString());
        int n = bytesX.length;
        assertTrue(s.contains("B: " + n + " / 1000 B"), s);
        assertTrue(s.contains("desvio-padrao=0.00"), s);
    }

    @Test
    void reparacoesMedidasAPartirDaFalha() throws Exception {
        String s = correr(lider.toString(), repB.toString(), falhas.toString(), "--referencia", ref.toString());
        assertTrue(s.contains("MORTA:              +10.0 s"), s);
        assertTrue(s.contains("primeira REPARACAO: +11.0 s"), s);
        assertTrue(s.contains("ultimo ACK:         +12.0 s"), s);
        assertTrue(s.contains("chunks reparados:   1"), s);
    }

    @Test
    void zeroKnowledgeDetetaTextoEmClaro() throws Exception {
        String limpo = correr(lider.toString(), repA.toString(), repB.toString());
        assertTrue(limpo.contains("ficheiros com texto em claro: 0"), limpo);

        Files.writeString(repB.resolve("fuga.txt"), "xx segredo numero 2 yy");
        String fuga = correr(lider.toString(), repA.toString(), repB.toString());
        assertTrue(fuga.contains("ficheiros com texto em claro: 1"), fuga);
    }

    @Test
    void integridadeContaPorReplica() throws Exception {
        String s = correr(lider.toString(), repB.toString(), "--referencia", ref.toString());
        assertTrue(s.contains("B: INTEGRIDADE=0 POSSE_FALHOU=1 COPIA_PERDIDA=0"), s);
        assertTrue(s.contains("C: INTEGRIDADE=0 POSSE_FALHOU=0 COPIA_PERDIDA=1"), s);   // ADIADA não conta
    }

    @Test
    void semStoreNaoHaSobreposicao() throws Exception {
        String s = correr(lider.toString(), repB.toString());
        assertTrue(s.contains("B: pico prometido pelo lider 0 B (0.0% da quota) | STORE recusados por quota: 0"), s);
        assertFalse(s.contains("SOBREPOSICAO"), s);
    }

    /** Falha 1: três STORE de 400 B para B sem ACK, dentro de ACK_TIMEOUT_MS, com quota 1000. */
    @Test
    void falha1SobreposicaoDeQuotasDetetada() throws Exception {
        String a = "a".repeat(64), b = "b".repeat(64), c = "c".repeat(64);
        Files.writeString(lider.resolve("catalogo.txt"), "TPF-CATALOGO;1;9;3;4;3\n"
                + a + ";1;1;400;;SELADO\n" + b + ";2;2;400;;SELADO\n" + c + ";3;3;400;;SELADO\n");
        Files.writeString(lider.resolve("eventos-lider.txt"),
                "2026-12-08T12:00:00.000Z;STORE;" + a + " -> B\n"
                + "2026-12-08T12:00:00.100Z;ACK;" + a + " B\n"
                + "2026-12-08T12:00:00.200Z;STORE;" + b + " -> B\n"
                + "2026-12-08T12:00:00.300Z;STORE;" + c + " -> B\n");
        Files.writeString(tmp.resolve("eventos-B.txt"),
                "2026-12-08T09:59:00Z;ARRANQUE;B quota=1000\n2026-12-08T12:00:00.350Z;QUOTA;" + c + "\n");
        String s = correr(lider.toString(), repB.toString());
        assertTrue(s.contains("B: pico prometido pelo lider 1200 B (120.0% da quota) | STORE recusados por quota: 1"
                + "   <-- SOBREPOSICAO DE QUOTAS"), s);
    }

    /** Falha 6 (nonce repetido) e Falha 2 (nome do .bin não é o SHA-256 do conteúdo). */
    @Test
    void nonceRepetidoENomeErradoDetetados() throws Exception {
        String limpo = correr(lider.toString(), repB.toString(), repC.toString(), "--cabecalhos");
        assertTrue(limpo.contains("nao e o SHA-256 do conteudo (replicas e selados/): 0"), limpo);
        assertTrue(limpo.contains("nonces partilhados por chunks diferentes: 0"), limpo);

        String zero = Base64.getEncoder().encodeToString(new byte[12]);
        Files.writeString(repB.resolve(chunkX + ".hdr"), "1;c2FsdDE=;" + zero);
        guardar(repB, chunkY, bytesY);
        Files.writeString(repB.resolve(chunkY + ".hdr"), "1;c2FsdDI=;" + zero);
        // Sem --cabecalhos (as 6 secções especificadas), o nonce repetido não é verificado.
        assertFalse(correr(lider.toString(), repA.toString(), repB.toString()).contains("nonces partilhados"));
        String s = correr(lider.toString(), repA.toString(), repB.toString(), "--cabecalhos");
        assertTrue(s.contains("nonces partilhados por chunks diferentes: 1 (o mais repetido em 2 chunks)"
                + "   <-- NONCE REPETIDO"), s);
        assertTrue(s.contains("nao e o SHA-256 do conteudo (replicas e selados/): 1"), s);   // X adulterado em A
    }

    @Test
    void intervalosCompactos() {
        assertEquals("[1-3, 5, 7-8]",
                ArquivoCheck.intervalos(new java.util.TreeSet<>(List.of(1L, 2L, 3L, 5L, 7L, 8L))));
    }
}
