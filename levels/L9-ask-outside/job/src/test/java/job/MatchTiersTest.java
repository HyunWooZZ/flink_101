package job;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import studio.GameEvent;
import studio.testkit.MiniJob;

class MatchTiersTest {
    private HttpServer service;
    private final AtomicInteger calls = new AtomicInteger();
    private volatile int failEvery = 0;

    @BeforeEach
    void startService() throws Exception {
        service = HttpServer.create(new InetSocketAddress("localhost", 0), 0);
        service.setExecutor(Executors.newCachedThreadPool());
        service.createContext("/players/", x -> {
            int n = calls.incrementAndGet();
            sleep(50);
            byte[] body = "{\"tier\":\"gold\"}".getBytes(StandardCharsets.UTF_8);
            x.sendResponseHeaders(failEvery > 0 && n % failEvery == 0 ? 503 : 200, body.length);
            x.getResponseBody().write(body);
            x.close();
        });
        service.start();
    }

    @AfterEach
    void stopService() {
        service.stop(0);
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private List<MatchTiers.MatchTier> run(int matches) throws Exception {
        List<GameEvent> events = new ArrayList<>();
        for (int i = 0; i < matches; i++) {
            events.add(GameEvent.match("e" + i, GameEvent.MATCH_END, "p" + i, 1000, "m" + i));
        }
        String url = "http://localhost:" + service.getAddress().getPort();
        return MiniJob.run(events, e -> MatchTiers.build(e, url));
    }

    @Test
    void doesNotWaitForOneAfterTheOther() throws Exception {
        long start = System.nanoTime();
        List<MatchTiers.MatchTier> out = run(400); // 20 s one by one, 10 s in two tasks
        long seconds = (System.nanoTime() - start) / 1_000_000_000;
        assertEquals(400, out.size());
        assertEquals("gold", out.get(0).tier);
        assertTrue(seconds < 8, "took " + seconds + " s");
    }

    @Test
    void asksAgainWhenARequestFails() throws Exception {
        failEvery = 4;
        assertEquals(40, run(40).stream().map(m -> m.eventId).distinct().count());
    }
}
