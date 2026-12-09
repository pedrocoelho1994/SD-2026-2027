
package tpf;

import org.java_websocket.WebSocket;
import org.java_websocket.exceptions.WebsocketNotConnectedException;
import org.java_websocket.handshake.ClientHandshake;
import org.java_websocket.server.WebSocketServer;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.GeneralSecurityException;
import java.security.PublicKey;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.function.BiConsumer;

public class PubSubHub extends WebSocketServer {

    // =========================================================
    // ESTADOS E ESTRUTURAS INTERNAS
    // =========================================================

    // Estados possíveis de uma ligação
    private enum EstadoLigacao {
        NOVA,
        DESAFIADA,
        AUTENTICADA
    }

    // Informação associada a cada ligação WebSocket
    private static class Sessao {

        EstadoLigacao estado = EstadoLigacao.NOVA;

        String id;
        String nonce;
        String token;

        PublicKey chavePublica;

        boolean primeiroRegisto;
    }

    // Informação associada a um token de registo
    private record Token(long expiraEm) {
    }

    private final Object lock = new Object();

    private final SecureRandom random = new SecureRandom();

    // Ligações WebSocket e respetivas sessões
    private final Map<WebSocket, Sessao> sessoes =
            new HashMap<>();

    // Tópicos e respetivos subscritores
    private final Map<String, Set<WebSocket>> subscricoes =
            new HashMap<>();

    // Tokens de registo disponíveis
    private final Map<String, Token> tokens =
            new HashMap<>();

    // Identidades das réplicas registadas
    private final Map<String, PublicKey> replicas =
            new HashMap<>();

    // Localização do ficheiro de identidades
    private final Path ficheiroReplicas;

    // Comunicação interna com o líder
    private final BiConsumer<String, String> receptorLider;


    // =========================================================
    // CONSTRUTOR
    // =========================================================

    public PubSubHub(
            int porto,
            Path ficheiroReplicas,
            BiConsumer<String, String> receptorLider)
            throws IOException {

        super(new InetSocketAddress(porto));

        this.ficheiroReplicas = ficheiroReplicas;
        this.receptorLider = receptorLider;

        // Recuperar as identidades anteriormente registadas
        carregarReplicas();
    }


    // =========================================================
    // PERSISTÊNCIA DAS IDENTIDADES
    // =========================================================

    // Carregar as identidades das réplicas registadas
    private void carregarReplicas() throws IOException {

        synchronized (lock) {

            if (Files.notExists(ficheiroReplicas)) {
                return;
            }

            Map<String, PublicKey> carregadas =
                    new HashMap<>();

            List<String> linhas = Files.readAllLines(
                    ficheiroReplicas,
                    StandardCharsets.UTF_8);

            int numeroLinha = 0;

            for (String linha : linhas) {

                numeroLinha++;

                if (linha.isBlank()) {
                    continue;
                }

                String[] partes = linha.split(";", -1);

                if (partes.length != 2
                        || !partes[0].matches("[a-zA-Z0-9_-]+")
                        || partes[1].isBlank()) {

                    throw new IOException(
                            "Registo de replica invalido na linha "
                                    + numeroLinha);
                }

                String id = partes[0];
                String chavePublicaB64 = partes[1];

                try {

                    PublicKey chavePublica =
                            ReplicaCrypto.chavePublicaDeBase64(
                                    chavePublicaB64);

                    if (carregadas.putIfAbsent(id, chavePublica)
                            != null) {

                        throw new IOException(
                                "Identificador de replica duplicado: "
                                        + id);
                    }

                } catch (GeneralSecurityException |
                         IllegalArgumentException e) {

                    throw new IOException(
                            "Chave publica invalida na linha "
                                    + numeroLinha, e);
                }
            }

            replicas.clear();
            replicas.putAll(carregadas);

            System.out.println(
                    "Identidades de replicas carregadas: "
                            + replicas.size());
        }
    }

    // Persistir atomicamente as identidades das réplicas
    private void gravarReplicasAtomico(
            Map<String, PublicKey> identidades)
            throws IOException {

        synchronized (lock) {

            Path destino = ficheiroReplicas.toAbsolutePath();
            Path diretorio = destino.getParent();

            Files.createDirectories(diretorio);

            List<String> linhas = new ArrayList<>();

            // Ordenar as réplicas pelo identificador
            Map<String, PublicKey> ordenadas =
                    new TreeMap<>(identidades);

            for (Map.Entry<String, PublicKey> entrada
                    : ordenadas.entrySet()) {

                String chavePublicaB64 =
                        ReplicaCrypto.chavePublicaParaBase64(
                                entrada.getValue());

                linhas.add(
                        entrada.getKey() + ";" + chavePublicaB64);
            }

            // Criar ficheiro temporário no mesmo diretório
            Path temporario = Files.createTempFile(
                    diretorio, "replicas-", ".tmp");

            try {

                // Escrever todas as identidades
                Files.write(
                        temporario,
                        linhas,
                        StandardCharsets.UTF_8,
                        StandardOpenOption.WRITE,
                        StandardOpenOption.TRUNCATE_EXISTING);

                // Forçar a persistência do conteúdo
                try (FileChannel canal = FileChannel.open(
                        temporario,
                        StandardOpenOption.WRITE)) {

                    canal.force(true);
                }

                // Substituir atomicamente o ficheiro original
                // (E2-04: com repetição se o Windows recusar o acesso por instantes)
                Catalogo.moverAtomico(temporario, destino);

            } finally {

                // Remover o ficheiro temporário, caso ainda exista
                Files.deleteIfExists(temporario);
            }
        }
    }


    // =========================================================
    // GESTÃO DOS TOKENS
    // =========================================================

    // Gerar um token de registo
    public String gerarToken() {

        synchronized (lock) {

            long agora = System.currentTimeMillis();

            // Remover tokens expirados
            tokens.entrySet().removeIf(
                    entrada ->
                            entrada.getValue().expiraEm() <= agora);

            String token;

            do {

                byte[] bytes = new byte[32];

                random.nextBytes(bytes);

                token = Base64.getUrlEncoder()
                        .withoutPadding()
                        .encodeToString(bytes);

            } while (tokens.containsKey(token));

            tokens.put(
                    token,
                    new Token(agora + Wire.TOKEN_VALIDADE_MS));

            return token;
        }
    }

    // Verificar se um token existe e ainda está válido
    private boolean tokenValido(String token) {

        synchronized (lock) {

            if (token == null || token.isBlank()) {
                return false;
            }

            Token dados = tokens.get(token);

            if (dados == null) {
                return false;
            }

            if (dados.expiraEm() <= System.currentTimeMillis()) {

                tokens.remove(token);

                return false;
            }

            return true;
        }
    }


    // =========================================================
    // VALIDAÇÃO E GESTÃO DAS SESSÕES
    // =========================================================

    // Confirmar que a sessão continua ativa
    private void validarSessao(
            WebSocket conn,
            Sessao sessao) {

        synchronized (lock) {

            if (sessao == null
                    || sessoes.get(conn) != sessao
                    || !conn.isOpen()) {

                throw new IllegalArgumentException(
                        "Sessao invalida ou revogada");
            }
        }
    }

    // Confirmar que a sessão está autenticada e autorizada
    private void validarSessaoAutenticada(
            WebSocket conn,
            Sessao sessao) {

        synchronized (lock) {

            validarSessao(conn, sessao);

            if (sessao.estado != EstadoLigacao.AUTENTICADA) {

                throw new IllegalArgumentException(
                        "Sessao nao autenticada");
            }

            PublicKey chaveRegistada = replicas.get(sessao.id);

            if (chaveRegistada == null
                    || !chaveRegistada.equals(sessao.chavePublica)) {

                throw new IllegalArgumentException(
                        "Identidade revogada ou alterada");
            }
        }
    }

    // Remover uma sessão e as respetivas subscrições
    private void removerSessao(WebSocket conn) {

        synchronized (lock) {

            Sessao sessao = sessoes.remove(conn);

            if (sessao != null) {

                sessao.nonce = null;
                sessao.token = null;
            }

            for (Set<WebSocket> subscritores
                    : subscricoes.values()) {

                subscritores.remove(conn);
            }

            subscricoes.entrySet().removeIf(
                    entrada -> entrada.getValue().isEmpty());
        }
    }

    // Invalidar a sessão e encerrar a ligação
    private void rejeitar(
            WebSocket conn,
            int codigo,
            String motivo) {

        removerSessao(conn);

        conn.close(codigo, motivo);
    }


    // =========================================================
    // AUTENTICAÇÃO DAS RÉPLICAS
    // =========================================================

    // Processar o pedido inicial de autenticação
    private void tratarOla(
            WebSocket conn,
            Sessao sessao,
            String[] partes)
            throws GeneralSecurityException {

        synchronized (lock) {

            validarSessao(conn, sessao);

            // OLA apenas pode ser recebido numa ligação nova
            if (sessao.estado != EstadoLigacao.NOVA) {

                throw new IllegalArgumentException(
                        "OLA fora de ordem");
            }

            // Validar o formato da mensagem
            if (partes.length != 2 && partes.length != 4) {

                throw new IllegalArgumentException(
                        "Formato OLA invalido");
            }

            String id = partes[1];

            // Validar o identificador da réplica
            if (!id.matches("[a-zA-Z0-9_-]+")) {

                throw new IllegalArgumentException(
                        "Identificador de replica invalido");
            }

            PublicKey chaveRegistada = replicas.get(id);

            if (partes.length == 4) {

                // Primeiro registo de uma réplica
                if (chaveRegistada != null) {

                    throw new IllegalArgumentException(
                            "Identificador ja registado");
                }

                String chavePublicaB64 = partes[2];
                String token = partes[3];

                if (!tokenValido(token)) {

                    throw new IllegalArgumentException(
                            "Token invalido, expirado ou consumido");
                }

                PublicKey chavePublica =
                        ReplicaCrypto.chavePublicaDeBase64(
                                chavePublicaB64);

                sessao.chavePublica = chavePublica;
                sessao.token = token;
                sessao.primeiroRegisto = true;

            } else {

                // Reconexão de uma réplica registada
                if (chaveRegistada == null) {

                    throw new IllegalArgumentException(
                            "Replica nao registada");
                }

                sessao.chavePublica = chaveRegistada;
                sessao.token = null;
                sessao.primeiroRegisto = false;
            }

            // Preparar um novo desafio criptográfico
            sessao.id = id;
            sessao.nonce = ReplicaCrypto.gerarNonce();

            sessao.estado = EstadoLigacao.DESAFIADA;

            // Enviar o desafio à réplica
            conn.send("DESAFIO;" + sessao.nonce);
        }
    }

    // Validar a prova criptográfica da réplica
    private void verificarProva(
            WebSocket conn,
            Sessao sessao,
            String[] partes)
            throws GeneralSecurityException, IOException {

        synchronized (lock) {

            validarSessao(conn, sessao);

            // A réplica tem de ter recebido um desafio
            if (sessao.estado != EstadoLigacao.DESAFIADA
                    || sessao.nonce == null) {

                throw new IllegalArgumentException(
                        "PROVA fora de ordem");
            }

            // Recuperar e invalidar o nonce
            String nonce = sessao.nonce;

            sessao.nonce = null;

            // Validar o formato da mensagem
            if (partes.length != 3) {

                throw new IllegalArgumentException(
                        "Formato PROVA invalido");
            }

            String id = partes[1];
            String assinaturaB64 = partes[2];

            // Confirmar que o ID corresponde ao desafio
            if (!sessao.id.equals(id)) {

                throw new IllegalArgumentException(
                        "Identificador diferente do desafio");
            }

            // Verificar a assinatura Ed25519
            boolean assinaturaValida = ReplicaCrypto.verificar(
                    sessao.chavePublica,
                    id,
                    nonce,
                    assinaturaB64);

            if (!assinaturaValida) {

                throw new IllegalArgumentException(
                        "Assinatura Ed25519 invalida");
            }

            if (sessao.primeiroRegisto) {

                // Validar novamente o token
                if (!tokenValido(sessao.token)) {

                    throw new IllegalArgumentException(
                            "Token expirado ou consumido");
                }

                // Impedir registos concorrentes do mesmo ID
                if (replicas.containsKey(id)) {

                    throw new IllegalArgumentException(
                            "Identificador ja registado");
                }

                // Preparar uma nova versão das identidades
                Map<String, PublicKey> atualizadas =
                        new HashMap<>(replicas);

                atualizadas.put(id, sessao.chavePublica);

                // Persistir antes de atualizar a memória
                gravarReplicasAtomico(atualizadas);

                replicas.put(id, sessao.chavePublica);

                // Consumir definitivamente o token
                tokens.remove(sessao.token);

                System.out.println(
                        "Replica registada: " + id);

            } else {

                // Confirmar que a identidade continua autorizada
                PublicKey chaveRegistada = replicas.get(id);

                if (chaveRegistada == null
                        || !chaveRegistada.equals(
                                sessao.chavePublica)) {

                    throw new IllegalArgumentException(
                            "Identidade revogada ou alterada");
                }
            }

            // Limpar os dados temporários de autenticação
            sessao.token = null;
            sessao.primeiroRegisto = false;

            // Concluir a autenticação
            sessao.estado = EstadoLigacao.AUTENTICADA;

            System.out.println(
                    "Replica autenticada: " + id);

            // Confirmar a autenticação à réplica
            conn.send("OK");
        }
    }


    // =========================================================
    // SUBSCRIÇÃO DE TÓPICOS
    // =========================================================

    // Processar a subscrição de um tópico
    private void tratarSub(
            WebSocket conn,
            Sessao sessao,
            String[] partes) {

        synchronized (lock) {

            validarSessaoAutenticada(conn, sessao);

            // Validar o formato da mensagem
            if (partes.length != 2) {

                throw new IllegalArgumentException(
                        "Formato SUB invalido");
            }

            String topico = partes[1];

            // Verificar as permissões da réplica
            boolean permitido =
                    topico.equals(Wire.topicoReplica(sessao.id))
                    || topico.equals(Wire.TOPICO_CTL);

            if (!permitido) {

                throw new IllegalArgumentException(
                        "Subscricao de topico nao autorizada");
            }

            // Adicionar a ligação aos subscritores do tópico
            subscricoes.computeIfAbsent(
                    topico,
                    chave -> new HashSet<>()
            ).add(conn);

            System.out.println(
                    "SUB " + sessao.id + " -> " + topico);
        }
    }


    // =========================================================
    // PUBLICAÇÃO DE MENSAGENS
    // =========================================================

    // Processar uma publicação enviada por uma réplica
    private void tratarPub(
            WebSocket conn,
            Sessao sessao,
            String[] partes) {

        String idAutenticado;
        String mensagem;

        synchronized (lock) {

            validarSessaoAutenticada(conn, sessao);

            // Validar o formato da publicação
            if (partes.length != 3 || partes[2].isBlank()) {

                throw new IllegalArgumentException(
                        "Formato PUB invalido");
            }

            String topico = partes[1];

            // As réplicas apenas podem publicar em tpf-lider
            if (!Wire.TOPICO_LIDER.equals(topico)) {

                throw new IllegalArgumentException(
                        "Publicacao em topico nao autorizado");
            }

            // Utilizar o identificador da sessão autenticada
            idAutenticado = sessao.id;
            mensagem = partes[2];
        }

        // Entregar a mensagem diretamente ao líder
        // Fora do lock para evitar bloqueios mútuos
        receptorLider.accept(idAutenticado, mensagem);
    }

    // Publicar uma mensagem do líder num tópico
    public void publish(String topico, String mensagem) {

        synchronized (lock) {

            // Obter os subscritores do tópico
            Set<WebSocket> subscritores =
                    subscricoes.get(topico);

            // Se não existirem subscritores, terminar
            if (subscritores == null
                    || subscritores.isEmpty()) {

                return;
            }

            // Percorrer uma cópia dos subscritores
            for (WebSocket conn
                    : new HashSet<>(subscritores)) {

                Sessao sessao = sessoes.get(conn);

                // Confirmar que a ligação continua válida
                if (sessao == null
                        || sessao.estado
                                != EstadoLigacao.AUTENTICADA
                        || !conn.isOpen()) {

                    continue;
                }

                // Confirmar que a identidade continua autorizada
                PublicKey chaveRegistada =
                        replicas.get(sessao.id);

                if (chaveRegistada == null
                        || !chaveRegistada.equals(
                                sessao.chavePublica)) {

                    continue;
                }

                // Enviar a mensagem ao subscritor
                try {

                    conn.send(
                            "PUB;" + topico + ";" + mensagem);

                } catch (WebsocketNotConnectedException e) {

                    System.err.println(
                            "ERRO Publicacao: replica desligada "
                                    + sessao.id);

                    removerSessao(conn);
                }
            }
        }
    }


    // =========================================================
    // REVOGAÇÃO DE IDENTIDADES
    // =========================================================

    // E2-04: identidades registadas (replicas.txt). As revogadas já foram retiradas.
    public Set<String> replicasRegistadas() {
        synchronized (lock) {
            return Set.copyOf(replicas.keySet());
        }
    }

    // Revogar a identidade de uma réplica
    public boolean removerReplica(String id)
            throws IOException {

        List<WebSocket> ligacoesRemovidas =
                new ArrayList<>();

        synchronized (lock) {

            // Confirmar que a réplica está registada
            if (!replicas.containsKey(id)) {
                return false;
            }

            // Preparar uma nova versão das identidades
            Map<String, PublicKey> atualizadas =
                    new HashMap<>(replicas);

            atualizadas.remove(id);

            // Persistir antes de atualizar a memória
            gravarReplicasAtomico(atualizadas);

            // Remover a identidade em memória
            replicas.remove(id);

            // Identificar todas as ligações da réplica
            for (Map.Entry<WebSocket, Sessao> entrada
                    : sessoes.entrySet()) {

                if (id.equals(entrada.getValue().id)) {

                    ligacoesRemovidas.add(entrada.getKey());
                }
            }

            // Remover sessões e respetivas subscrições
            for (WebSocket conn : ligacoesRemovidas) {

                removerSessao(conn);
            }
        }

        // Encerrar as ligações fora do bloco sincronizado
        for (WebSocket conn : ligacoesRemovidas) {

            conn.close(1008, "Identidade revogada");
        }

        System.out.println("Replica removida: " + id);

        return true;
    }


    // =========================================================
    // EVENTOS DO SERVIDOR WEBSOCKET
    // =========================================================

    // Abertura de uma nova ligação
    @Override
    public void onOpen(
            WebSocket conn,
            ClientHandshake handshake) {

        synchronized (lock) {

            sessoes.put(conn, new Sessao());
        }
    }

    // Encerramento de uma ligação
    @Override
    public void onClose(
            WebSocket conn,
            int code,
            String reason,
            boolean remote) {

        removerSessao(conn);
    }

    // Processar mensagens de texto
    @Override
    public void onMessage(
            WebSocket conn,
            String mensagem) {

        try {

            Sessao sessao;

            synchronized (lock) {

                sessao = sessoes.get(conn);

                validarSessao(conn, sessao);
            }

            // Validar a mensagem recebida
            if (mensagem == null || mensagem.isBlank()) {

                throw new IllegalArgumentException(
                        "Mensagem vazia");
            }

            // Identificar o tipo de mensagem
            String tipo = mensagem.split(";", 2)[0];

            switch (tipo) {

                case "OLA" -> tratarOla(
                        conn,
                        sessao,
                        mensagem.split(";", -1));

                case "PROVA" -> verificarProva(
                        conn,
                        sessao,
                        mensagem.split(";", -1));

                case "SUB" -> tratarSub(
                        conn,
                        sessao,
                        mensagem.split(";", -1));

                case "PUB" -> tratarPub(
                        conn,
                        sessao,
                        mensagem.split(";", 3));

                default -> throw new IllegalArgumentException(
                        "Tipo de mensagem desconhecido");
            }

        } catch (IllegalArgumentException |
                 GeneralSecurityException e) {

            System.err.println(
                    "ERRO PubSubHub: pedido invalido ("
                            + e.getClass().getSimpleName() + ")");

            rejeitar(
                    conn,
                    1008,
                    "Pedido nao autorizado");

        } catch (IOException e) {

            System.err.println(
                    "ERRO PubSubHub: falha de persistencia");

            rejeitar(
                    conn,
                    1011,
                    "Erro interno do servidor");

        } catch (RuntimeException e) {

            System.err.println(
                    "ERRO PubSubHub: "
                            + e.getClass().getSimpleName());

            rejeitar(
                    conn,
                    1011,
                    "Erro interno do servidor");
        }
    }

    // Rejeitar mensagens WebSocket binárias
    @Override
    public void onMessage(
            WebSocket conn,
            ByteBuffer mensagem) {

        System.err.println(
                "ERRO PubSubHub: mensagem binaria nao permitida");

        rejeitar(
                conn,
                1003,
                "Apenas mensagens de texto permitidas");
    }

    // Tratamento de erros do servidor
    @Override
    public void onError(
            WebSocket conn,
            Exception ex) {

        System.err.println(
                "ERRO PubSubHub: "
                        + ex.getClass().getSimpleName());
    }

    // Arranque do servidor
    @Override
    public void onStart() {

        System.out.println(
                "PubSubHub iniciado no porto " + getPort());
    }
}
