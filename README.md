# Deterministic Repro: `GracefulShutdown.abort()` infinite poll (spring-boot-reactor-netty 4.1.1)

This is a standalone, repo-independent reproduction of the hang observed in
`DirectDialRoutingConcurrencyIT` during the Spring Boot 4.1.1 / Java 25 upgrade
(WKS-164). It is intended as the attachment for a spring-boot GitHub issue.

## Bug summary

`org.springframework.boot.reactor.netty.GracefulShutdown` (4.1.1) can hang forever in
`abort()`:

```java
void abort() {
    Thread shutdownThread = this.shutdownThread;      // captured ONCE
    if (shutdownThread != null) {
        while (!this.shuttingDown) {                   // polls the OTHER field
            sleep(50);
        }
        shutdownThread.interrupt();
    }
}
```

`doShutdown()`'s `finally` resets **both** fields (`shutdownThread = null`,
`shuttingDown = false`). If `abort()` reads `this.shutdownThread` while the
`netty-shutdown` thread is still alive, but the thread completes (including the
`finally` reset) before `abort()` enters its poll loop, `shuttingDown` is already
`false` and stays `false` forever: `abort()` polls eternally and the calling thread
(test-framework teardown thread / JVM shutdown) never returns.

In-context call chain (verified against the 4.1.1 sources):

1. `WebServerGracefulShutdownLifecycle.stop(Runnable)` (SmartLifecycle,
   `GRACEFUL_SHUTDOWN_PHASE`) calls `webServer.shutDownGracefully(callback)` —
   this starts the `netty-shutdown` thread and returns immediately.
2. The lifecycle processor moves on to lower phases and eventually
   `WebServerStartStopLifecycle.stop()` (phase `START_STOP_LIFECYCLE_PHASE`) calls
   `webServer.stop()`.
3. `NettyWebServer.stop()` calls `gracefulShutdown.abort()` while the
   `netty-shutdown` thread may still be running.

The window is tiny but real; it closed only by luck in most runs. The exact same
`abort()` code already existed in Spring Boot 3.5.x
(`spring-boot` module, `web/embedded/netty/GracefulShutdown.java`) — the module move
to `spring-boot-reactor-netty` did not change the logic.

## Why it triggers reliably

The trigger window (thread start until the first volatile write becomes visible
to the aborting thread) is scheduler-dependent and cannot be closed from the
outside with latches: every latch position would sit *before* `abort()`'s
single field read or after its first poll, so orchestrating the exact
interleaving deterministically is not possible against the unmodified class.

The repro therefore loops the exact production teardown sequence —

1. `shutDownGracefully(callback)` (graceful lifecycle phase): starts the
   `netty-shutdown` thread and returns immediately.
2. `abort()` (start/stop lifecycle phase via `NettyWebServer.stop()`), guarded
   by a per-iteration 2s watchdog that converts the infinite poll into a
   fail-fast assertion.

— under CPU contention (6 spinner daemon threads widen the scheduler window
from nanoseconds to a reliably hit range). On the unpatched 4.1.1 artifact the
fake-server loop hangs within the first single-digit iterations (observed:
iteration 4); the real-netty-server loop (a fresh `HttpServer.create()
.bindNow()` per iteration) hangs at iteration 8. On a single core (Linux:
`taskset -c 0 mvn test`) the interleaving is close to deterministic; the
contention spinners make it trigger within seconds on multi-core machines.

The suite is `GracefulShutdownAbortRaceReproTest`; it fails (watchdog timeout)
against the unpatched class and passes against a patched one (see `PATCH.md`
for the proposed upstream fix and its verification).

## Layout

- `pom.xml` — minimal Spring Boot 4.1.1 test project (no application code).
- `src/test/java/repro/GracefulShutdownAbortRaceReproTest.java` — the repro:
  fake-server loop (2000 iterations) and real-netty-server loop (500
  iterations) with CPU-contention spinners and a 2s per-iteration watchdog,
  plus a sanity control (abort() is a no-op when no shutdown was started).
  Runtime: ~2 minutes.
- `PATCH.md` — proposed upstream fix + how to verify the repro against it.

## Run

```bash
mvn test
```

Expected result on unpatched 4.1.1: both race tests fail after the per-iteration
watchdog with "abort() did not return within 2000 ms in iteration N". On the
patched class (see PATCH.md): BUILD SUCCESS.
