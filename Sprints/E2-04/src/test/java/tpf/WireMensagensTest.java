package tpf;

import static org.junit.jupiter.api.Assertions.*;

import java.util.List;
import org.junit.jupiter.api.Test;

/** Ida e volta (encode → decode) das mensagens novas da E2-04. */
class WireMensagensTest {

    private static final String ID = "a".repeat(64);
    private static final byte[] SALT = new byte[32];
    private static final byte[] NONCE = {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12};
    private static final byte[] DADOS = {(byte) 0xCA, (byte) 0xFE, 0x00, 0x3B};

    @Test
    void fetch() {
        var m = new Wire.Fetch("p1", ID);
        assertEquals("FETCH;p1;" + ID, m.encode());
        assertEquals(m, Wire.Fetch.decode(m.encode()));
    }

    @Test
    void data() {
        var m = new Wire.Data("r1", "p1", ID, 1, SALT, NONCE, DADOS);
        var d = Wire.Data.decode(m.encode());
        assertEquals("r1", d.replica());
        assertEquals("p1", d.pedido());
        assertEquals(ID, d.chunkId());
        assertEquals(1, d.versaoChave());
        assertArrayEquals(SALT, d.salt());
        assertArrayEquals(NONCE, d.nonce());
        assertArrayEquals(DADOS, d.dados());
    }

    @Test
    void delete() {
        var m = new Wire.Delete(ID);
        assertEquals(m, Wire.Delete.decode(m.encode()));
    }

    @Test
    void manifesto() {
        var m = new Wire.Manifesto(7, ID, 1, SALT, NONCE, DADOS);
        var d = Wire.Manifesto.decode(m.encode());
        assertEquals(7, d.versao());
        assertEquals(ID, d.chunkId());
        assertArrayEquals(DADOS, d.dados());
    }

    @Test
    void pedidos() {
        assertEquals("MANIFESTO?;p9", new Wire.PedidoManifesto("p9").encode());
        assertEquals("p9", Wire.PedidoManifesto.decode("MANIFESTO?;p9").pedido());
        assertEquals("p9", Wire.PedidoInventario.decode("INVENTARIO?;p9").pedido());
    }

    @Test
    void inventario() {
        var m = new Wire.Inventario("r2", "p3", List.of("x1", "x2"));
        assertEquals("INVENTARIO;r2;p3;2;x1,x2", m.encode());
        assertEquals(m, Wire.Inventario.decode(m.encode()));

        var vazio = new Wire.Inventario("r2", Wire.PEDIDO_ESPONTANEO, List.of());
        assertEquals(List.of(), Wire.Inventario.decode(vazio.encode()).chunkIds());

        assertThrows(IllegalArgumentException.class,
                () -> Wire.Inventario.decode("INVENTARIO;r2;p3;3;x1,x2"));
    }

    @Test
    void posse() {
        var q = new Wire.PedidoPosse("p4", ID, 4096, 1024, NONCE);
        var dq = Wire.PedidoPosse.decode(q.encode());
        assertEquals(4096, dq.inicio());
        assertEquals(1024, dq.comprimento());
        assertArrayEquals(NONCE, dq.nonce());

        var r = new Wire.Posse("r1", "p4", "ab".repeat(32));
        assertEquals(r, Wire.Posse.decode(r.encode()));
    }

    @Test
    void formatoInvalido() {
        assertThrows(IllegalArgumentException.class, () -> Wire.Fetch.decode("FETCH;p1"));
        assertThrows(IllegalArgumentException.class, () -> Wire.Delete.decode("FETCH;x"));
        assertEquals("POSSE?", Wire.tipo("POSSE?;p;c;0;1;AA=="));
    }
}
