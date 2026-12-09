package tpf;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** E2-04 - O líder nunca reutiliza um LSN que já está num chunk do catálogo. */
class LeaderBotLsnTest {

    @TempDir
    Path tmp;

    @Test
    void semRegistosLogRetomaDepoisDoUltimoLsnDoCatalogo() throws Exception {
        LeaderBot primeiro = LeaderBot.arrancarLocal(tmp);     // cria master.key e catálogo vazio
        primeiro.parar();

        // Perda parcial do disco: o catálogo sobrevive (chunk com os LSN 1-13), o registos.log não.
        String chunkId = "a".repeat(64);
        Files.writeString(tmp.resolve("catalogo.txt"),
                "TPF-CATALOGO;1;0;3;14;1\n" + chunkId + ";1;13;8192;;SELADO\n");
        Files.deleteIfExists(tmp.resolve("registos.log"));

        LeaderBot bot = LeaderBot.arrancarLocal(tmp);
        try {
            Registo r = bot.registar("ana", "arquivo", "depois da perda");
            assertEquals(14, r.lsn());
            assertTrue(Files.readString(tmp.resolve("eventos-lider.txt"))
                    .contains("registos.log termina no LSN 0 mas o catalogo vai ate 13"));
        } finally {
            bot.parar();
        }
    }
}
