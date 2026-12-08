package tpf;

import java.io.IOException;
import java.security.GeneralSecurityException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * E2-04 - Recuperação a partir das réplicas.
 *
 * A recuperação parcial NÃO lê selados/ nem registos.log: os bytes vêm só das réplicas, por
 * FETCH. Uma réplica pode devolver bytes alterados; por isso o hash é verificado ANTES de
 * decifrar e, a seguir, ChunkCrypto.open verifica a versão da chave, o aad e a tag GCM.
 */
public final class Recovery {

    /** O que a recuperação precisa do líder (implementado pelo LeaderBot). */
    public interface Fonte {

        /** FETCH a uma réplica, à espera de DATA até timeoutMs. */
        Optional<Wire.Data> fetch(String replica, String chunkId, long timeoutMs);

        void evento(String tipo, String detalhe);
    }

    /** Intervalo de LSN [de, ate]. */
    public record Intervalo(long de, long ate) {
        @Override
        public String toString() {
            return de == ate ? String.valueOf(de) : de + "-" + ate;
        }
    }

    /**
     * @param registos   registos recuperados, só do intervalo pedido, ordenados por LSN
     * @param emFalta    LSN de chunks que existem no catálogo mas sem nenhuma cópia válida
     * @param naoCobertos LSN do intervalo que não estão em nenhum chunk do catálogo
     *                   (ainda não selados, ou inexistentes)
     */
    public record Resultado(List<Registo> registos, List<Intervalo> emFalta,
            List<Intervalo> naoCobertos) {
    }

    /** Chunk obtido e validado: os bytes (como vieram da réplica) e os registos decifrados. */
    public record ChunkObtido(Wire.Data dados, List<Registo> registos) {
    }

    private final Catalogo catalogo;
    private final Registry registry;
    private final Map<String, HeartbeatMonitor> monitores;
    private final byte[] masterKey;
    private final Fonte fonte;

    public Recovery(Catalogo catalogo, Registry registry, Map<String, HeartbeatMonitor> monitores,
            byte[] masterKey, Fonte fonte) {
        this.catalogo = catalogo;
        this.registry = registry;
        this.monitores = monitores;
        this.masterKey = masterKey;
        this.fonte = fonte;
    }

    // ------------------------------------------------------------------
    // Recuperação parcial
    // ------------------------------------------------------------------

    public Resultado recuperar(long lsnDe, long lsnAte) {
        if (lsnDe <= 0 || lsnAte < lsnDe) {
            throw new IllegalArgumentException("Intervalo de LSN invalido");
        }
        List<Registo> registos = new ArrayList<>();
        List<Intervalo> emFalta = new ArrayList<>();

        // 1. Chunks que cobrem [lsnDe, lsnAte] (ordenados por LSN inicial).
        List<Catalogo.ChunkInfo> chunks = catalogo.chunksEntre(lsnDe, lsnAte);

        for (Catalogo.ChunkInfo info : chunks) {
            // 2. Pedir o chunk às réplicas, pela ordem do tempo de resposta.
            Optional<ChunkObtido> obtido = pedirChunk(info.chunkId());
            if (obtido.isEmpty()) {
                // 4. Nenhuma cópia válida.
                Intervalo falta = new Intervalo(Math.max(lsnDe, info.lsnInicial()),
                        Math.min(lsnAte, info.lsnFinal()));
                fonte.evento("ERRO", "sem copia valida de " + info.chunkId() + " (LSN " + falta + ")");
                emFalta.add(falta);
                continue;
            }
            // 3. Filtrar o intervalo.
            for (Registo r : obtido.get().registos()) {
                if (r.lsn() >= lsnDe && r.lsn() <= lsnAte) {
                    registos.add(r);
                }
            }
        }

        // 3. Devolver ordenado por LSN.
        registos.sort(Comparator.comparingLong(Registo::lsn));
        return new Resultado(List.copyOf(registos), List.copyOf(emFalta),
                naoCobertos(lsnDe, lsnAte, chunks));
    }

    /**
     * Obtém e valida um chunk a partir das réplicas que o têm (não MORTA), pela ordem de
     * ordenar(). Hash errado ou falha de autenticação: INTEGRIDADE e réplica seguinte.
     * Sem resposta: réplica seguinte, sem INTEGRIDADE.
     */
    public Optional<ChunkObtido> pedirChunk(String chunkId) {
        for (String replica : ordenar(catalogo.copias(chunkId))) {
            Optional<Wire.Data> resposta = fonte.fetch(replica, chunkId, Wire.ACK_TIMEOUT_MS);
            if (resposta.isEmpty()) {
                continue;                                       // sem resposta
            }
            Wire.Data d = resposta.get();

            // Hash ANTES de decifrar (a réplica não é de confiança).
            if (!Reconciler.sha256Hex(d.dados()).equals(chunkId)) {
                fonte.evento("INTEGRIDADE", chunkId + ";" + replica);
                continue;
            }
            try {
                byte[] claro = ChunkCrypto.open(new Sealed(chunkId, d.versaoChave(), d.salt(),
                        d.nonce(), d.dados()), masterKey);       // versão da chave, aad, tag GCM
                return Optional.of(new ChunkObtido(d, Chunk.desserializar(claro)));
            } catch (GeneralSecurityException | RuntimeException | IOException e) {
                // Ex.: salt ou nonce alterados no .hdr -> a tag GCM falha.
                fonte.evento("INTEGRIDADE", chunkId + ";" + replica);
            }
        }
        return Optional.empty();
    }

    /**
     * Ordem de pedido, como diz a Issue: réplicas não MORTA, pelo tempo de resposta dos
     * últimos heartbeats (HeartbeatMonitor.atrasoMedioMs).
     * VIVA antes de SUSPEITA; dentro de cada grupo, com medição pelo atraso, depois sem
     * medição; em empate, pelo identificador (ordem determinística, testes reproduzíveis).
     */
    List<String> ordenar(Set<String> replicas) {
        record Candidata(String id, int grupo, long atraso) {
        }
        List<Candidata> lista = new ArrayList<>();
        for (String id : replicas) {
            Optional<Registry.ReplicaInfo> info = registry.obter(id);
            if (info.isEmpty() || info.get().estado() == Registry.Estado.MORTA) {
                continue;
            }
            int grupo = info.get().estado() == Registry.Estado.VIVA ? 0 : 1;
            HeartbeatMonitor m = monitores.get(id);
            long atraso = m == null ? -1 : m.atrasoMedioMs();
            lista.add(new Candidata(id, grupo, atraso < 0 ? Long.MAX_VALUE : atraso));
        }
        lista.sort(Comparator.comparingInt(Candidata::grupo)
                .thenComparingLong(Candidata::atraso)
                .thenComparing(Candidata::id));
        return lista.stream().map(Candidata::id).toList();
    }

    // ------------------------------------------------------------------
    // Recuperação total
    // ------------------------------------------------------------------

    /** Manifesto devolvido por uma réplica em resposta a MANIFESTO?. */
    public record ManifestoRecebido(String replica, Wire.Manifesto manifesto) {
    }

    /** O que a recuperação total precisa do líder, além do FETCH. */
    public interface Total extends Fonte {

        /** Publica MANIFESTO? em tpf-ctl e devolve, por ordem de chegada, o que chegou em esperaMs. */
        List<ManifestoRecebido> recolherManifestos(long esperaMs);

        /** Alguma réplica anunciou chunks (num INVENTARIO ignorado durante a recolha)? */
        boolean replicasComDados();

        /** Réplicas registadas em replicas.txt (as revogadas já não estão lá). */
        int replicasConhecidas();

        /** Réplicas registadas que já responderam (INVENTARIO ou MANIFESTO) desde o arranque. */
        int replicasQueResponderam();

        /** O catálogo já foi reconstruído: os INVENTARIO passam a ser aplicados. */
        void catalogoReconstruido();

        /** Publica INVENTARIO? em tpf-ctl. */
        void pedirInventarios();

        /** Guarda o chunk validado em selados/ e gera os desafios de posse. */
        void guardarChunk(ChunkObtido chunk);

        /** Reescreve registos.log de forma atómica e retoma a numeração a seguir a ultimoLsn. */
        void reescreverRegistos(List<Registo> registos, long ultimoLsn);

        void esperar(long ms);
    }

    public record ResultadoTotal(long versaoManifesto, int fatorReplicacao, long lsnDe, long lsnAte,
            int nRegistos, List<Intervalo> emFalta, long ultimoLsn) {
    }

    /**
     * Executada no arranque quando master.key existe mas catalogo.txt não (Issue, secção 7).
     * Enquanto corre, o LeaderBot está em RECUPERANDO: o reconciliador não corre, os
     * INVENTARIO são ignorados até o catálogo estar reconstruído (senão o onInventario
     * apagaria tudo o que as réplicas têm) e os comandos de escrita estão bloqueados.
     */
    public ResultadoTotal recuperarTudo(Total t) {
        // 2-3. Recolher manifestos e escolher a versão mais alta que autentica.
        byte[] texto = null;
        while (true) {
            List<ManifestoRecebido> recebidos = t.recolherManifestos(Wire.ESPERA_MANIFESTO_MS);
            texto = escolherManifesto(recebidos);
            if (texto != null) {
                break;
            }
            if (t.replicasComDados()) {
                // Há réplicas com dados mas nenhum manifesto válido chegou: NÃO avançar com um
                // catálogo vazio (os INVENTARIO seguintes apagariam tudo). Tentar de novo.
                t.evento("ERRO", "nenhum manifesto valido recebido; nova tentativa");
                continue;
            }
            // Decisão do Tiago (incidente do ensaio 11a): "ninguém respondeu" não é o mesmo que
            // "o sistema não tinha dados". Só se conclui catálogo vazio quando uma MAIORIA das
            // réplicas registadas já respondeu sem manifesto e sem chunks. Sem réplicas
            // registadas, nenhuma pode ter dados.
            int conhecidas = t.replicasConhecidas();
            int responderam = t.replicasQueResponderam();
            int maioria = conhecidas / 2 + 1;
            if (conhecidas == 0 || responderam >= maioria) {
                t.evento("RECUPERACAO", "nenhum manifesto e nenhuma replica com dados ("
                        + responderam + "/" + conhecidas + " responderam): catalogo vazio");
                break;
            }
            t.evento("RECUPERACAO", "sem manifesto: responderam " + responderam + "/" + conhecidas
                    + " replicas, maioria " + maioria + "; a aguardar");
        }

        // 4. Reconstruir o catálogo e incorporar o que mudou depois dessa versão.
        long versao = 0;
        int r = catalogo.fatorReplicacao();
        if (texto != null) {
            Catalogo.Cabecalho cab = catalogo.deManifesto(texto);
            versao = cab.versao();
            r = cab.fatorReplicacao();
            if (r != Wire.R) {
                t.evento("AVISO", "R do manifesto (" + r + ") difere de -Dtpf.R (" + Wire.R
                        + "); usado o do manifesto");
            }
        }
        t.catalogoReconstruido();
        t.pedirInventarios();
        t.esperar(Wire.ACK_TIMEOUT_MS);

        // 5. Obter todos os chunks do catálogo a partir das réplicas.
        List<Registo> registos = new ArrayList<>();
        List<Intervalo> emFalta = new ArrayList<>();
        long ultimoLsn = 0;
        List<Catalogo.ChunkInfo> chunks = new ArrayList<>(catalogo.listar());
        chunks.sort(Comparator.comparingLong(Catalogo.ChunkInfo::lsnInicial));
        for (Catalogo.ChunkInfo info : chunks) {
            ultimoLsn = Math.max(ultimoLsn, info.lsnFinal());
            Optional<ChunkObtido> obtido = pedirChunk(info.chunkId());
            if (obtido.isEmpty()) {
                Intervalo falta = new Intervalo(info.lsnInicial(), info.lsnFinal());
                t.evento("ERRO", "sem copia valida de " + info.chunkId() + " (LSN " + falta + ")");
                emFalta.add(falta);
                continue;
            }
            t.guardarChunk(obtido.get());
            registos.addAll(obtido.get().registos());
        }

        // 6. Reescrever registos.log e retomar a seguir ao último LSN do catálogo (não se
        // reutilizam LSN de chunks que existem, mesmo que nenhuma cópia tenha sido válida).
        registos.sort(Comparator.comparingLong(Registo::lsn));
        t.reescreverRegistos(List.copyOf(registos), ultimoLsn);

        // 7. RECUPERADO;<lsnDe>;<lsnAte>;<nRegistos>
        long lsnDe = registos.isEmpty() ? 0 : registos.get(0).lsn();
        long lsnAte = registos.isEmpty() ? 0 : registos.get(registos.size() - 1).lsn();
        t.evento("RECUPERADO", lsnDe + ";" + lsnAte + ";" + registos.size());
        return new ResultadoTotal(versao, r, lsnDe, lsnAte, registos.size(), List.copyOf(emFalta),
                ultimoLsn);
    }

    /**
     * Abre cada manifesto com a master key (hash antes de decifrar, tag GCM, versão interna)
     * e escolhe a versão autenticada mais alta. Antigos, adulterados e forjados são ignorados.
     * Com a Falha 5 ativa, aceita o primeiro que autentica (mesmo que seja antigo).
     * @return o texto em claro escolhido, ou null se nenhum autentica
     */
    byte[] escolherManifesto(List<ManifestoRecebido> recebidos) {
        byte[] melhor = null;
        long versaoMelhor = -1;
        String origem = null;
        for (ManifestoRecebido m : recebidos) {
            byte[] texto;
            try {
                texto = Catalogo.abrirManifesto(m.manifesto(), masterKey);
            } catch (GeneralSecurityException | RuntimeException e) {
                fonte.evento("MANIFESTO-REJEITADO", m.replica() + " v" + m.manifesto().versao()
                        + " " + e.getClass().getSimpleName());
                continue;
            }
            long v = Catalogo.cabecalho(texto).versao();
            if (Falhas.ativa(5)) {
                fonte.evento("MANIFESTO-ESCOLHIDO", "v" + v + " de " + m.replica() + " (FALHA 5: o primeiro)");
                return texto;
            }
            if (v > versaoMelhor) {
                if (origem != null) {
                    fonte.evento("MANIFESTO-IGNORADO", "v" + versaoMelhor + " de " + origem + " (antigo)");
                }
                melhor = texto;
                versaoMelhor = v;
                origem = m.replica();
            } else {
                fonte.evento("MANIFESTO-IGNORADO", "v" + v + " de " + m.replica()
                        + (v == versaoMelhor ? " (repetido)" : " (antigo)"));
            }
        }
        if (melhor != null) {
            fonte.evento("MANIFESTO-ESCOLHIDO", "v" + versaoMelhor + " de " + origem);
        }
        return melhor;
    }

    /** Partes de [de, ate] que nenhum chunk do catálogo cobre. */
    private static List<Intervalo> naoCobertos(long de, long ate, List<Catalogo.ChunkInfo> chunks) {
        List<Intervalo> buracos = new ArrayList<>();
        long proximo = de;
        for (Catalogo.ChunkInfo c : chunks) {                    // já ordenados por LSN inicial
            if (c.lsnInicial() > proximo) {
                buracos.add(new Intervalo(proximo, Math.min(ate, c.lsnInicial() - 1)));
            }
            proximo = Math.max(proximo, c.lsnFinal() + 1);
            if (proximo > ate) {
                break;
            }
        }
        if (proximo <= ate) {
            buracos.add(new Intervalo(proximo, ate));
        }
        return buracos;
    }
}
