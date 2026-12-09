package tpf;

import static org.junit.jupiter.api.Assertions.*;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** E2-04: serialização, cifra e reconstrução do catálogo a partir do manifesto. */
class CatalogoManifestoTest {

    private static final byte[] CHAVE = new byte[32];
    private static final String C1 = "1".repeat(64);
    private static final String C2 = "2".repeat(64);

    @TempDir
    Path dir;

    private Catalogo exemplo() throws Exception {
        Catalogo c = new Catalogo(dir.resolve("origem").resolve("catalogo.txt"));
        c.adicionar(C1, 1, 45, 4096);
        c.adicionar(C2, 46, 90, 4096);
        for (String r : new String[] {"A", "B", "C"}) {
            c.adicionarReplica(C1, r);
        }
        c.adicionarReplica(C2, "B");
        return c;
    }

    @Test
    void idaEVolta() throws Exception {
        Catalogo origem = exemplo();
        Wire.Manifesto m = origem.selarManifesto(CHAVE);
        assertEquals(1, m.versao());
        assertEquals(1, origem.versaoManifesto());
        assertFalse(origem.alteradoDesdeManifesto());

        // A mensagem passa pela réplica tal como está (encode/decode).
        Wire.Manifesto recebido = Wire.Manifesto.decode(m.encode());
        byte[] texto = Catalogo.abrirManifesto(recebido, CHAVE);

        Catalogo novo = new Catalogo(dir.resolve("novo").resolve("catalogo.txt"));
        Catalogo.Cabecalho h = novo.deManifesto(texto);

        assertEquals(1, h.versao());
        assertEquals(Wire.R, h.fatorReplicacao());
        assertEquals(91, h.proximoLsn());
        assertEquals(2, h.linhas());
        assertEquals(origem.listar().size(), novo.listar().size());
        assertEquals(origem.copias(C1), novo.copias(C1));
        assertEquals(Catalogo.Estado.DURAVEL, novo.obter(C1).orElseThrow().estado());

        // catalogo.txt continua no formato da E2-03 (sem cabeçalho) e igual ao original.
        assertEquals(
                Files.readString(dir.resolve("origem").resolve("catalogo.txt")),
                Files.readString(dir.resolve("novo").resolve("catalogo.txt")));

        // A versão seguinte é superior à recuperada.
        assertEquals(2, novo.selarManifesto(CHAVE).versao());
    }

    @Test
    void versaoEmClaroAdulteradaERejeitada() throws Exception {
        Wire.Manifesto m = exemplo().selarManifesto(CHAVE);
        Wire.Manifesto adulterado = new Wire.Manifesto(99, m.chunkId(), m.versaoChave(),
                m.salt(), m.nonce(), m.dados());
        assertThrows(SecurityException.class, () -> Catalogo.abrirManifesto(adulterado, CHAVE));
    }

    @Test
    void textoCifradoAlteradoFalhaNoHash() throws Exception {
        Wire.Manifesto m = exemplo().selarManifesto(CHAVE);
        byte[] dados = m.dados().clone();
        dados[0] ^= 1;
        Wire.Manifesto mau = new Wire.Manifesto(m.versao(), m.chunkId(), m.versaoChave(),
                m.salt(), m.nonce(), dados);
        assertThrows(SecurityException.class, () -> Catalogo.abrirManifesto(mau, CHAVE));
    }

    @Test
    void chaveErradaFalhaNaTag() throws Exception {
        Wire.Manifesto m = exemplo().selarManifesto(CHAVE);
        byte[] outra = new byte[32];
        outra[0] = 1;
        assertThrows(GeneralSecurityException.class, () -> Catalogo.abrirManifesto(m, outra));
    }

    @Test
    void linhasCortadasSaoDetetadas() throws Exception {
        String texto = new String(exemplo().paraManifesto().texto(), StandardCharsets.UTF_8);
        String cortado = texto.substring(0, texto.lastIndexOf('\n', texto.length() - 2) + 1);
        assertThrows(IllegalArgumentException.class,
                () -> Catalogo.cabecalho(cortado.getBytes(StandardCharsets.UTF_8)));
    }

    @Test
    void reinicioMantemVersaoERAndReenviaMesmosBytes() throws Exception {
        Path f = dir.resolve("origem").resolve("catalogo.txt");
        Catalogo c = exemplo();
        c.definirFatorReplicacao(4);
        Wire.Manifesto m = c.selarManifesto(CHAVE);

        Catalogo reaberto = new Catalogo(f);
        assertEquals(m.versao(), reaberto.versaoManifesto());
        assertEquals(4, reaberto.fatorReplicacao());
        assertEquals(m.encode(), reaberto.ultimoManifesto().orElseThrow().encode());
        assertEquals(m.versao() + 1, reaberto.selarManifesto(CHAVE).versao());
    }

    @Test
    void morteEntreManifestoECatalogoNaoReutilizaVersao() throws Exception {
        Path f = dir.resolve("origem").resolve("catalogo.txt");
        Catalogo c = exemplo();
        c.selarManifesto(CHAVE);                                  // v1 gravado nos dois
        String catalogoV1 = Files.readString(f);
        Wire.Manifesto v2 = c.selarManifesto(CHAVE);              // v2
        Files.writeString(f, catalogoV1);                         // simula morte antes do catalogo.txt

        Catalogo reaberto = new Catalogo(f);
        assertEquals(2, reaberto.versaoManifesto());
        assertEquals(v2.encode(), reaberto.ultimoManifesto().orElseThrow().encode());
        assertEquals(3, reaberto.selarManifesto(CHAVE).versao());
    }

    @Test
    void catalogoDaE203SemCabecalhoContinuaAAbrir() throws Exception {
        Path f = dir.resolve("antigo").resolve("catalogo.txt");
        Files.createDirectories(f.getParent());
        Files.writeString(f, C1 + ";1;45;4096;A,B,C;DURAVEL\n");
        Catalogo c = new Catalogo(f);
        assertEquals(1, c.tamanho());
        assertEquals(0, c.versaoManifesto());
        assertEquals(Wire.R, c.fatorReplicacao());
    }

    @Test
    void alteracaoDeRMarcaCatalogoAlterado() throws Exception {
        Catalogo c = exemplo();
        c.paraManifesto();
        assertFalse(c.alteradoDesdeManifesto());
        c.definirFatorReplicacao(4);
        assertTrue(c.alteradoDesdeManifesto());
        Catalogo.Cabecalho h = Catalogo.cabecalho(c.paraManifesto().texto());
        assertEquals(4, h.fatorReplicacao());
        assertEquals(2, h.versao());
    }
}
