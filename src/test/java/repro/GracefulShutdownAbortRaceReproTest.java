/*
 * Deterministic-window reproduction of the infinite poll in
 * org.springframework.boot.reactor.netty.GracefulShutdown#abort()
 * (spring-boot-reactor-netty 4.1.1; identical code in 3.5.x under
 * spring-boot/web/embedded/netty/GracefulShutdown.java; unchanged in current
 * spring-boot main as of 2026-09-24).
 *
 * The bug (see README.md):
 *
 *   void abort() {
 *       Thread shutdownThread = this.shutdownThread;   // captured ONCE
 *       if (shutdownThread != null) {
 *           while (!this.shuttingDown) {                // polls the OTHER field
 *               sleep(50);
 *           }
 *           shutdownThread.interrupt();
 *       }
 *   }
 *
 * doShutdown()'s finally resets BOTH fields (shutdownThread = null,
 * shuttingDown = false). If abort()'s caller reads this.shutdownThread while the
 * netty-shutdown thread exists but has not yet made its first write visible
 * (shuttingDown = true), and the thread then completes entirely — including the
 * finally reset — within the caller's first sleep(50), every subsequent poll of
 * this.shuttingDown observes false forever: abort() never returns.
 *
 * This is exactly the production teardown interleaving:
 *   WebServerGracefulShutdownLifecycle.stop(callback)  -> shutDownGracefully()
 *   ... lifecycle processor proceeds through lower phases ...
 *   WebServerStartStopLifecycle.stop()                  -> NettyWebServer.stop() -> abort()
 * with a near-idle server whose disposeNow completes inside the 50 ms window
 * ("Graceful shutdown complete" in the observed logs).
 *
 * Repro strategy: the trigger window is scheduler-dependent (thread start until
 * the first volatile write becomes visible), so the test loops the exact
 * production sequence under CPU contention and fails fast the moment abort()
 * fails to return. On a single core (Linux: `taskset -c 0 mvn test`) the
 * interleaving is close to deterministic; under contention spinners it triggers
 * within seconds on multi-core machines as well.
 */

package repro;

import java.lang.reflect.Constructor;
import java.lang.reflect.Method;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import reactor.netty.DisposableServer;
import reactor.netty.http.server.HttpServer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;

class GracefulShutdownAbortRaceReproTest {

    /**
     * Iterations for the fake-server loop. The unpatched 4.1.1 class hangs within the
     * first single-digit iterations (observed: iteration 4); 2000 iterations give a
     * 500x detection margin while keeping the runtime under a minute (each iteration
     * is dominated by the 2s watchdog only when it hangs — otherwise ~40ms).
     */
    private static final int FAKE_ITERATIONS = 2_000;

    /** Iterations for the real-netty-server loop (each binds a real server). */
    private static final int REAL_ITERATIONS = 500;

    /** Per-iteration watchdog: abort() must return within this. */
    private static final long ABORT_WATCHDOG_MILLIS = 2_000;

    private static final long TEST_TIMEOUT_SECONDS = 120;

    private static ExecutorService abortExecutor;
    private static ExecutorService contentionExecutors;

    /** Shared class under test: org.springframework.boot.reactor.netty.GracefulShutdown. */
    private static final Class<?> GRACEFUL_SHUTDOWN_CLASS = loadGracefulShutdown();

    private static Class<?> loadGracefulShutdown() {
        try {
            return Class.forName("org.springframework.boot.reactor.netty.GracefulShutdown");
        }
        catch (ClassNotFoundException ex) {
            throw new IllegalStateException(
                    "spring-boot-reactor-netty is not on the test classpath", ex);
        }
    }

    @BeforeAll
    static void startContention() {
        // Daemon spinners competing for CPU: they delay the netty-shutdown
        // thread's first write relative to the caller's abort() read+poll,
        // widening the race window from nanoseconds to a reliably hit range.
        contentionExecutors = Executors.newFixedThreadPool(6, runnable -> {
            Thread thread = new Thread(runnable);
            thread.setDaemon(true);
            return thread;
        });
        for (int i = 0; i < 6; i++) {
            contentionExecutors.submit(() -> {
                AtomicLong sink = new AtomicLong();
                while (!Thread.currentThread().isInterrupted()) {
                    sink.incrementAndGet();
                }
                return sink.get();
            });
        }
        abortExecutor = Executors.newCachedThreadPool(runnable -> {
            Thread thread = new Thread(runnable);
            thread.setDaemon(true);
            return thread;
        });
    }

    @AfterAll
    static void stopExecutors() {
        if (contentionExecutors != null) {
            contentionExecutors.shutdownNow();
        }
        if (abortExecutor != null) {
            abortExecutor.shutdownNow();
        }
    }

    /**
     * Drives the EXACT production teardown sequence against the real
     * 4.1.1 GracefulShutdown class: shutDownGracefully() (graceful lifecycle
     * phase), immediately followed by abort() (start/stop lifecycle phase via
     * NettyWebServer.stop()). The graceful shutdown completes instantly
     * (idle/fake server), i.e. entirely inside abort()'s first sleep(50)
     * window — the hang preconditions. Fails as soon as one iteration hangs.
     */
    @Test
    @Timeout(value = TEST_TIMEOUT_SECONDS, unit = TimeUnit.SECONDS)
    void abortNeverReturnsWhenGracefulShutdownCompletesInsideCaptureWindow() throws Exception {
        for (int iteration = 1; iteration <= FAKE_ITERATIONS; iteration++) {
            Object gracefulShutdown = newGracefulShutdown(() -> fakeServer());

            // Graceful lifecycle phase: starts the netty-shutdown thread.
            invoke(gracefulShutdown, "shutDownGracefully", noOpCallback());

            // Start/stop lifecycle phase: NettyWebServer.stop() -> abort().
            // Watchdog-guarded: the unpatched class hangs here on the racy
            // iterations and the watchdog converts it into a test failure.
            Future<?> abort = abortExecutor.submit(
                    () -> invoke(gracefulShutdown, "abort"));
            try {
                abort.get(ABORT_WATCHDOG_MILLIS, TimeUnit.MILLISECONDS);
            }
            catch (Exception watchdog) {
                fail("abort() did not return within %d ms in iteration %d of %d. "
                        + "The netty-shutdown thread completed (finally reset both fields) "
                        + "inside abort()'s capture/sleep window, so abort() polls "
                        + "shuttingDown forever. This is the production hang observed "
                        + "during Spring context teardown (see README.md).",
                        ABORT_WATCHDOG_MILLIS, iteration, FAKE_ITERATIONS);
            }
        }
    }

    /**
     * Same sequence with a REAL bound reactor-netty server instead of a fake:
     * proves the race is not an artifact of the DisposableServer stub. Binds a
     * fresh idle server per iteration (disposeNow completes in the
     * millisecond range on an idle server, i.e. inside abort()'s window).
     */
    @Test
    @Timeout(value = TEST_TIMEOUT_SECONDS, unit = TimeUnit.SECONDS)
    void raceAlsoTriggersAgainstARealBoundNettyServer() throws Exception {
        for (int iteration = 1; iteration <= REAL_ITERATIONS; iteration++) {
            DisposableServer server = HttpServer.create()
                    .host("localhost")
                    .port(0)
                    .bindNow();
            Object gracefulShutdown = newGracefulShutdown(() -> server);

            invoke(gracefulShutdown, "shutDownGracefully", noOpCallback());

            Future<?> abort = abortExecutor.submit(
                    () -> invoke(gracefulShutdown, "abort"));
            try {
                abort.get(ABORT_WATCHDOG_MILLIS, TimeUnit.MILLISECONDS);
            }
            catch (Exception watchdog) {
                server.disposeNow();
                fail("abort() did not return within %d ms in real-server iteration %d of %d "
                        + "(see README.md for the mechanism).",
                        ABORT_WATCHDOG_MILLIS, iteration, REAL_ITERATIONS);
            }
            server.disposeNow();
        }
    }

    /**
     * Sanity control: when no graceful shutdown was ever started, abort() is a
     * no-op and returns immediately. Documents the only states in which
     * abort() is guaranteed not to hang.
     */
    @Test
    void abortIsANoOpWhenNoShutdownWasStarted() throws Exception {
        Object gracefulShutdown = newGracefulShutdown(GracefulShutdownAbortRaceReproTest::fakeServer);
        long start = System.nanoTime();
        invoke(gracefulShutdown, "abort");
        assertThat(Duration.ofNanos(System.nanoTime() - start))
                .as("abort() without a started shutdown returns immediately")
                .isLessThan(Duration.ofSeconds(5));
    }

    private static Object newGracefulShutdown(Supplier<DisposableServer> supplier) throws Exception {
        Constructor<?> constructor = GRACEFUL_SHUTDOWN_CLASS.getDeclaredConstructor(Supplier.class);
        constructor.setAccessible(true);
        return constructor.newInstance(supplier);
    }

    private static Object invoke(Object target, String methodName, Object... args) {
        try {
            Method method = GRACEFUL_SHUTDOWN_CLASS.getDeclaredMethod(methodName,
                    parameterTypesFor(methodName));
            method.setAccessible(true);
            return method.invoke(target, args);
        }
        catch (Exception ex) {
            throw new IllegalStateException("failed to invoke " + methodName, ex);
        }
    }

    private static Class<?>[] parameterTypesFor(String methodName) {
        return switch (methodName) {
            case "shutDownGracefully" -> new Class<?>[] {
                    classForName("org.springframework.boot.web.server.GracefulShutdownCallback") };
            case "abort" -> new Class<?>[0];
            default -> throw new IllegalArgumentException(methodName);
        };
    }

    private static Class<?> classForName(String name) {
        try {
            return Class.forName(name);
        }
        catch (ClassNotFoundException ex) {
            throw new IllegalStateException("required class not on test classpath: " + name, ex);
        }
    }

    private static Object noOpCallback() throws Exception {
        Class<?> callbackClass = Class.forName("org.springframework.boot.web.server.GracefulShutdownCallback");
        return java.lang.reflect.Proxy.newProxyInstance(
                callbackClass.getClassLoader(), new Class<?>[] { callbackClass },
                (proxy, method, args) -> null);
    }

    /**
     * Idle-server stand-in: disposeNow completes instantly, exactly like the
     * near-idle production server whose graceful shutdown finished inside
     * abort()'s sleep window ("Graceful shutdown complete" in the observed
     * logs). The race under test does not involve netty internals — it lives
     * entirely in GracefulShutdown's field/poll logic.
     */
    private static DisposableServer fakeServer() {
        return (DisposableServer) java.lang.reflect.Proxy.newProxyInstance(
                DisposableServer.class.getClassLoader(), new Class<?>[] { DisposableServer.class },
                (proxy, method, args) -> switch (method.getName()) {
                    case "disposeNow" -> null; // instant completion of the graceful shutdown
                    case "toString" -> "FakeIdleDisposableServer";
                    default -> null;
                });
    }
}
