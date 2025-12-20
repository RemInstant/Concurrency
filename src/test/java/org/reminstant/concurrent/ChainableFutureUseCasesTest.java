package org.reminstant.concurrent;

import org.junit.jupiter.api.Test;
import org.reminstant.concurrent.functions.ThrowingRunnable;
import org.reminstant.concurrent.functions.ThrowingSupplier;

import java.time.Duration;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.assertj.core.api.Assertions.assertThat;

class ChainableFutureUseCasesTest {

  @Test
  void testNonCooperativeCancellationWithoutEndAwaiter() throws InterruptedException, TimeoutException {
    // SETUP
    Integer res = null;
    Exception exception = null;
    AtomicBoolean startFlag = new AtomicBoolean(false);
    AtomicBoolean endFlag = new AtomicBoolean(false);
    AtomicBoolean checkFlag = new AtomicBoolean(false);

    ThrowingSupplier<Integer> supplier = () -> {
      startFlag.set(true);
      int q = 1;
      for (int i = 0; i < 10_000_000; ++i) {
        q ^= i;
      }
      checkFlag.set(true);
      endFlag.set(true);
      return q;
    };

    ThrowingRunnable startAwaiter = getBooleanAwaiter(startFlag);

    // EXECUTION
    ChainableFuture<Integer> f = ChainableFuture.supplyStronglyAsync(supplier);

    ChainableFuture.runWeaklyAsync(startAwaiter).waitCompletion(20, TimeUnit.SECONDS);
    f.cancel(true);
    try {
      res = f.get(1, TimeUnit.MINUTES);
    } catch (Exception ex) {
      exception = ex;
    }

    // ASSERTION
    assertThat(f.isDone())
        .isTrue();
    assertThat(f.state())
        .isEqualTo(Future.State.CANCELLED);
    assertThat(res)
        .isNull();
    assertThat(exception)
        .isNotNull()
        .isOfAnyClassIn(ExecutionException.class);
    assertThat(exception.getCause())
        .isNotNull()
        .isOfAnyClassIn(CancellationException.class);
    assertThat(checkFlag.get())
        .isFalse(); // False value, it's okay
  }

  @Test
  void testNonCooperativeCancellationWithEndAwaiter() throws InterruptedException, TimeoutException {
    // SETUP
    Integer res = null;
    Exception exception = null;
    AtomicBoolean startFlag = new AtomicBoolean(false);
    AtomicBoolean endFlag = new AtomicBoolean(false);
    AtomicBoolean checkFlag = new AtomicBoolean(false);

    ThrowingSupplier<Integer> supplier = () -> {
      startFlag.set(true);
      int q = 1;
      for (int i = 0; i < 10_000_000; ++i) {
        q ^= i;
      }
      checkFlag.set(true);
      endFlag.set(true);
      return q;
    };

    ThrowingRunnable startAwaiter = getBooleanAwaiter(startFlag);
    ThrowingRunnable endAwaiter = getBooleanAwaiter(endFlag);

    // EXECUTION
    ChainableFuture<Integer> f = ChainableFuture.supplyStronglyAsync(supplier);

    ChainableFuture.runStronglyAsync(startAwaiter).waitCompletion(20, TimeUnit.SECONDS);
    f.cancel(true);
    ChainableFuture.runStronglyAsync(endAwaiter).waitCompletion(20, TimeUnit.SECONDS);
    uncheckedSleep(Duration.ofMillis(500));
    try {
      res = f.get(1, TimeUnit.MINUTES);
    } catch (Exception ex) {
      exception = ex;
    }

    // ASSERTION
    assertThat(f.isDone())
        .isTrue();
    assertThat(f.state())
        .isEqualTo(Future.State.CANCELLED); // state isn't changed
    assertThat(res)
        .isNull();
    assertThat(exception)
        .isNotNull()
        .isOfAnyClassIn(ExecutionException.class);
    assertThat(exception.getCause())
        .isNotNull()
        .isOfAnyClassIn(CancellationException.class);
    assertThat(checkFlag.get())
        .isTrue(); // TRUE VALUE! even after cancellation
  }

  @Test
  void testCooperativeCancellationWithEndAwaiter() throws InterruptedException, TimeoutException {
    // SETUP
    Integer res = null;
    Exception exception = null;
    AtomicBoolean startFlag = new AtomicBoolean(false);
    AtomicBoolean endFlag = new AtomicBoolean(false);
    AtomicBoolean checkFlag = new AtomicBoolean(false);

    ThrowingSupplier<Integer> supplier = () -> {
      startFlag.set(true);
      int q = 1;
      for (int i = 0; i < 10_000_000; ++i) {
        if (Thread.interrupted()) {
          Thread.currentThread().interrupt();
          endFlag.set(true);
          return 0;
        }
        q ^= i;
      }
      checkFlag.set(true);
      endFlag.set(true);
      return q;
    };

    ThrowingRunnable startAwaiter = getBooleanAwaiter(startFlag);
    ThrowingRunnable endAwaiter = getBooleanAwaiter(endFlag);

    // EXECUTION
    ChainableFuture<Integer> f = ChainableFuture.supplyStronglyAsync(supplier);

    ChainableFuture.runStronglyAsync(startAwaiter).waitCompletion(20, TimeUnit.SECONDS);
    f.cancel(true);
    ChainableFuture.runStronglyAsync(endAwaiter).waitCompletion(20, TimeUnit.SECONDS);
    uncheckedSleep(Duration.ofMillis(500));
    try {
      res = f.get(1, TimeUnit.MINUTES);
    } catch (Exception ex) {
      exception = ex;
    }

    // ASSERTION
    assertThat(f.isDone())
        .isTrue();
    assertThat(f.state())
        .isEqualTo(Future.State.CANCELLED);
    assertThat(res)
        .isNull();
    assertThat(exception)
        .isNotNull()
        .isOfAnyClassIn(ExecutionException.class);
    assertThat(exception.getCause())
        .isNotNull()
        .isOfAnyClassIn(CancellationException.class);
    assertThat(checkFlag.get())
        .isFalse(); // False value, it's okay
  }

  @Test
  void testResourceClosingAfterCancellation() throws InterruptedException, TimeoutException {
    // SETUP
    AtomicBoolean resource = new AtomicBoolean(false); // false means closed
    AtomicBoolean startFlag = new AtomicBoolean(false);
    AtomicBoolean endFlag = new AtomicBoolean(false);

    ThrowingSupplier<Integer> supplier = () -> {
      startFlag.set(true);
      resource.set(true);
      while (!Thread.interrupted());
      Thread.currentThread().interrupt();
      resource.set(false);
      endFlag.set(true);
      return 1;
    };

    ThrowingRunnable startAwaiter = getBooleanAwaiter(startFlag);
    ThrowingRunnable endAwaiter = getBooleanAwaiter(endFlag);

    // EXECUTION
    ChainableFuture<Integer> f = ChainableFuture.supplyStronglyAsync(supplier);

    ChainableFuture.runStronglyAsync(startAwaiter).waitCompletion(20, TimeUnit.SECONDS);
    f.cancel(true);
    ChainableFuture.runWeaklyAsync(endAwaiter).waitCompletion(20, TimeUnit.SECONDS);

    // ASSERTION
    assertThat(f.isDone())
        .isTrue();
    assertThat(f.state())
        .isEqualTo(Future.State.CANCELLED);
    assertThat(resource.get())
        .isFalse();
  }


  private ThrowingRunnable getBooleanAwaiter(AtomicBoolean bool) {
    return () -> {
      while (!bool.get()) {
        uncheckedSleep(Duration.ofMillis(5));
      }
    };
  }

  private void uncheckedSleep(Duration duration) {
    try {
      Thread.sleep(duration); // NOSONAR
    } catch (InterruptedException e) {
      throw new RuntimeException();
    }
  }
}
