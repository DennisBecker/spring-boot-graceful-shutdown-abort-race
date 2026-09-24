# Proposed upstream fix

## Root cause

`org.springframework.boot.reactor.netty.GracefulShutdown`:

```java
void abort() {
    Thread shutdownThread = this.shutdownThread;   // (a) captured ONCE, before the check
    if (shutdownThread != null) {
        while (!this.shuttingDown) {               // (b) polls a DIFFERENT field
            sleep(50);
        }
        shutdownThread.interrupt();
    }
}
```

`doShutdown()`'s `finally` resets **both** fields:

```java
finally {
    this.shutdownThread = null;
    this.shuttingDown = false;
}
```

If the caller reads `this.shutdownThread` while the `netty-shutdown` thread is
alive, but the thread completes — including the `finally` reset — before the
caller's first `while (!this.shuttingDown)` evaluation, the loop condition
observes `false` forever and `abort()` never returns. The caller (web server
stop during Spring context teardown) hangs.

## Fix: re-read the thread reference inside the loop

Polling the very field that `doShutdown()` nulls out removes the stale capture
entirely: once the shutdown thread has completed, `this.shutdownThread` is
`null`, the loop exits, and the (harmless) `interrupt()` on a finished thread is
skipped. While the shutdown is still in progress, `shuttingDown == true` and the
loop exits exactly as before, so the abort semantics are unchanged.

```diff
 void abort() {
-    Thread shutdownThread = this.shutdownThread;
-    if (shutdownThread != null) {
-        while (!this.shuttingDown) {
-            sleep(50);
-        }
-        shutdownThread.interrupt();
+    Thread shutdownThread;
+    while ((shutdownThread = this.shutdownThread) != null) {
+        if (this.shuttingDown) {
+            shutdownThread.interrupt();
+            break;
+        }
+        sleep(50);
     }
 }
```

Equivalent minimal variant (smallest possible diff, same semantics):

```diff
 void abort() {
-    Thread shutdownThread = this.shutdownThread;
-    if (shutdownThread != null) {
-        while (!this.shuttingDown) {
-            sleep(50);
-        }
-        shutdownThread.interrupt();
+    while (true) {
+        Thread shutdownThread = this.shutdownThread;
+        if (shutdownThread == null) {
+            return;
+        }
+        if (this.shuttingDown) {
+            shutdownThread.interrupt();
+            return;
+        }
+        sleep(50);
     }
 }
```

Variant 1 (the first diff above) was verified against the deterministic repro in
this directory: `GracefulShutdownAbortRaceReproTest` fails against the unpatched
4.1.1 class (watchdog timeout in fake-loop iteration 4 / real-server iteration 8)
and passes with variant 1 compiled into the artifact (3/3 tests, no hang in any
of the 2000 + 500 iterations).

## Verification of the fix against the repro

```bash
# 1. Unpatched 4.1.1: repro test fails (abort() watchdog timeout)
./mvnw test

# 2. Patch spring-boot-reactor-netty 4.1.1 locally with either variant above,
#    install it into the local repository (or use a test-jar overlay), then:
./mvnw test -Dspring-boot.version=4.1.1-patched

# Expected: BUILD SUCCESS (no watchdog timeout in any iteration)
```

## Scope note for the issue

The same `abort()` structure (capture-once, poll-other-field) exists unchanged
in the pre-4.0 location `spring-boot/web/embedded/netty/GracefulShutdown.java`
(verified byte-identical logic in 3.5.16), so the bug is not a 4.x regression —
it is a long-standing race that this project only started hitting
deterministically because Spring Boot 4.x contexts (with `@DirtiesContext` test
teardown and `server.shutdown=graceful` default) exercise the
`shutDownGracefully()` -> `abort()` sequence dozens of times per test suite.
