package tpf;

import java.io.BufferedReader;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * E2-04 - Líder sem Discord, num processo próprio, para as experiências (decisão do Tiago: o
 * líder tem de poder ser terminado com kill -9 / destroyForcibly a meio de uma rajada).
 *
 * Usa o mesmo caminho dos comandos Discord (registar, configurarR, textoEstado). Comandos no
 * stdin, uma linha cada; as respostas começam por uma palavra fixa para o programa de ensaio:
 *   token                  -> TOKEN <token>              (como /replica-token)
 *   rajada <n> <ms>        -> RAJADA-FIM <lsn1> <lsnN>   (como /rajada, em segundo plano)
 *   registar <texto>       -> REGISTO <lsn>
 *   config <r>             -> CONFIG <mensagem>          (como /config r)
 *   recuperar <de> <ate>   -> RECUPERAR <n> <emFalta>    (como /recuperar)
 *   estado                 -> linhas do /estado e FIM-ESTADO
 *   fase                   -> FASE NORMAL | FASE RECUPERACAO
 *   sair                   -> pára os serviços e termina
 *
 *   java -cp <classpath> tpf.LiderLocal <pastaLider>
 */
public final class LiderLocal {

    private LiderLocal() {
    }

    public static void main(String[] args) throws Exception {
        PrintStream out = new PrintStream(System.out, true, StandardCharsets.UTF_8);
        LeaderBot bot = LeaderBot.arrancarLocal(Path.of(args.length > 0 ? args[0] : "dados-lider"));
        bot.iniciarServicos();
        out.println("PRONTO " + (bot.emFaseNormal() ? "NORMAL" : "RECUPERACAO"));

        ExecutorService rajadas = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "rajada");
            t.setDaemon(true);
            return t;
        });
        BufferedReader in = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
        String linha;
        while ((linha = in.readLine()) != null) {
            String[] p = linha.trim().split(" ", 2);
            try {
                switch (p[0]) {
                    case "token" -> out.println("TOKEN " + bot.gerarTokenReplica());
                    case "rajada" -> {
                        String[] a = p[1].split(" ");
                        int n = Integer.parseInt(a[0]);
                        long intervalo = Long.parseLong(a[1]);
                        rajadas.submit(() -> rajada(bot, out, n, intervalo));
                    }
                    case "registar" -> out.println("REGISTO " + bot.registar("ensaio", "arquivo", p[1]).lsn());
                    case "recuperar" -> {
                        String[] a = p[1].split(" ");
                        Recovery.Resultado r = bot.recuperarIntervalo(Long.parseLong(a[0]), Long.parseLong(a[1]));
                        out.println("RECUPERAR " + r.registos().size() + " " + r.emFalta());
                    }
                    case "config" -> out.println("CONFIG " + bot.configurarR(Integer.parseInt(p[1].trim())));
                    case "estado" -> {
                        out.print(bot.textoEstado());
                        out.println("FIM-ESTADO");
                    }
                    case "fase" -> out.println("FASE " + (bot.emFaseNormal() ? "NORMAL" : "RECUPERACAO"));
                    case "sair" -> {
                        bot.parar();
                        out.println("SAIU");
                        System.exit(0);
                    }
                    default -> out.println("ERRO comando desconhecido: " + linha);
                }
            } catch (Exception e) {
                out.println("ERRO " + p[0] + ": " + e);
            }
        }
    }

    /** Como o /rajada: mesmo texto (250 'x'), mesmo caminho (registar). */
    private static void rajada(LeaderBot bot, PrintStream out, int n, long intervaloMs) {
        long primeiro = -1, ultimo = -1;
        String payload = "x".repeat(250);
        try {
            for (int i = 1; i <= n; i++) {
                long lsn = bot.registar("ensaio", "arquivo", "rajada-" + i + "/" + n + " " + payload).lsn();
                if (i == 1) primeiro = lsn;
                ultimo = lsn;
                if (intervaloMs > 0 && i < n) Thread.sleep(intervaloMs);
            }
            out.println("RAJADA-FIM " + primeiro + " " + ultimo);
        } catch (Exception e) {
            out.println("RAJADA-ERRO " + e);
        }
    }
}
