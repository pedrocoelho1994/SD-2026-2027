package tpf;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class HeartbeatMonitorTest {

    private static final long INICIO = 100000L;

    @Test
    void estadoInicialViva() {

        HeartbeatMonitor monitor =
                new HeartbeatMonitor(INICIO);

        assertEquals(
                HeartbeatMonitor.Estado.VIVA,
                monitor.getEstado());

        assertTrue(monitor.estaViva());
        assertFalse(monitor.estaSuspeita());
        assertFalse(monitor.estaMorta());

        assertEquals(
                INICIO,
                monitor.getUltimoHeartbeat());
    }

    @Test
    void manterEstadoVivaAntesDoLimite() {

        HeartbeatMonitor monitor =
                new HeartbeatMonitor(INICIO);

        assertEquals(
                HeartbeatMonitor.Estado.VIVA,
                monitor.atualizarEstado(
                        INICIO + Wire.SUSPEITA_MS - 1));
    }

    @Test
    void transitarParaSuspeita() {

        HeartbeatMonitor monitor =
                new HeartbeatMonitor(INICIO);

        assertEquals(
                HeartbeatMonitor.Estado.SUSPEITA,
                monitor.atualizarEstado(
                        INICIO + Wire.SUSPEITA_MS));

        assertTrue(monitor.estaSuspeita());
        assertFalse(monitor.estaViva());
        assertFalse(monitor.estaMorta());
    }

    @Test
    void manterEstadoSuspeitaAntesDeMorta() {

        HeartbeatMonitor monitor =
                new HeartbeatMonitor(INICIO);

        assertEquals(
                HeartbeatMonitor.Estado.SUSPEITA,
                monitor.atualizarEstado(
                        INICIO + Wire.MORTA_MS - 1));
    }

    @Test
    void transitarParaMorta() {

        HeartbeatMonitor monitor =
                new HeartbeatMonitor(INICIO);

        monitor.atualizarEstado(
                INICIO + Wire.SUSPEITA_MS);

        assertEquals(
                HeartbeatMonitor.Estado.MORTA,
                monitor.atualizarEstado(
                        INICIO + Wire.MORTA_MS));

        assertTrue(monitor.estaMorta());
        assertFalse(monitor.estaViva());
        assertFalse(monitor.estaSuspeita());
    }

    @Test
    void recuperarDeSuspeitaParaViva() {

        HeartbeatMonitor monitor =
                new HeartbeatMonitor(INICIO);

        long agora = INICIO + Wire.SUSPEITA_MS;

        monitor.atualizarEstado(agora);

        assertTrue(monitor.estaSuspeita());

        monitor.onHeartbeat(agora);

        assertTrue(monitor.estaViva());

        assertEquals(
                agora,
                monitor.getUltimoHeartbeat());
    }

    @Test
    void recuperarDeMortaParaViva() {

        HeartbeatMonitor monitor =
                new HeartbeatMonitor(INICIO);

        long agora = INICIO + Wire.MORTA_MS;

        monitor.atualizarEstado(agora);

        assertTrue(monitor.estaMorta());

        monitor.onHeartbeat(agora);

        assertTrue(monitor.estaViva());

        assertEquals(
                agora,
                monitor.getUltimoHeartbeat());
    }

    @Test
    void atualizarInstanteDoUltimoHeartbeat() {

        HeartbeatMonitor monitor =
                new HeartbeatMonitor(INICIO);

        long novoHeartbeat =
                INICIO + Wire.PERIODO_HB_MS;

        monitor.onHeartbeat(novoHeartbeat);

        assertEquals(
                novoHeartbeat,
                monitor.getUltimoHeartbeat());

        assertEquals(
                HeartbeatMonitor.Estado.VIVA,
                monitor.atualizarEstado(
                        novoHeartbeat
                                + Wire.SUSPEITA_MS - 1));

        assertEquals(
                HeartbeatMonitor.Estado.SUSPEITA,
                monitor.atualizarEstado(
                        novoHeartbeat
                                + Wire.SUSPEITA_MS));
    }

    @Test
    void calcularTempoSemHeartbeat() {

        HeartbeatMonitor monitor =
                new HeartbeatMonitor(INICIO);

        assertEquals(
                0L,
                monitor.tempoSemHeartbeat(INICIO));

        assertEquals(
                2000L,
                monitor.tempoSemHeartbeat(
                        INICIO + 2000L));

        monitor.onHeartbeat(INICIO + 2000L);

        assertEquals(
                1000L,
                monitor.tempoSemHeartbeat(
                        INICIO + 3000L));
    }

    @Test
    void impedirTempoNegativo() {

        HeartbeatMonitor monitor =
                new HeartbeatMonitor(INICIO);

        assertEquals(
                0L,
                monitor.tempoSemHeartbeat(
                        INICIO - 1000L));

        assertEquals(
                HeartbeatMonitor.Estado.VIVA,
                monitor.atualizarEstado(
                        INICIO - 1000L));
    }
}