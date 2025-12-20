package org.reminstant.concurrent;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.reminstant.concurrent.functions.ThrowingFunction;
import org.reminstant.concurrent.functions.ThrowingSupplier;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.*;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;

class ChainableFutureTest {

  private Integer startValue;
  private Integer traceValue;
  private Throwable handlerTraceException;

  private RuntimeException runtimeException;
  private ThrowingSupplier<Integer> slowSupplier;
  private ThrowingSupplier<Integer> fastSupplier;
  private ThrowingSupplier<Integer> throwSupplier;
  private ThrowingFunction<Integer, Integer> slowIncrement;
  private ThrowingFunction<Integer, Integer> fastIncrement;
  private ThrowingFunction<Integer, Integer> throwIncrement;
  private ThrowingFunction<Throwable, Integer> handler;
  private Function<Integer, Future<Integer>> slowAsyncIncrement;
  private Function<Integer, Future<Integer>> fastAsyncIncrement;
  private Function<Integer, Future<Integer>> throwAsyncIncrement;

  @BeforeEach
  void init() {
    startValue = 5;
    runtimeException = new RuntimeException();

    slowSupplier = () -> {
      uncheckedSleep(Duration.ofSeconds(2));
      traceValue = startValue;
      return startValue;
    };
    fastSupplier = () -> {
      uncheckedSleep(Duration.ofMillis(200));
      traceValue = startValue;
      return startValue;
    };
    throwSupplier = () -> {
      throw runtimeException;
    };

    slowIncrement = val -> {
      uncheckedSleep(Duration.ofSeconds(2));
      traceValue = val + 1;
      return val + 1;
    };
    fastIncrement = val -> {
      uncheckedSleep(Duration.ofMillis(200));
      traceValue = val + 1;
      return val + 1;
    };
    throwIncrement = ex -> {
      throw runtimeException;
    };

    handler = ex -> {
      handlerTraceException = ex;
      return null;
    };

    slowAsyncIncrement = x -> ChainableFuture.supplyStronglyAsync(() -> slowIncrement.apply(x));
    fastAsyncIncrement = x -> ChainableFuture.supplyStronglyAsync(() -> fastIncrement.apply(x));
    throwAsyncIncrement = x -> ChainableFuture.supplyStronglyAsync(() -> throwIncrement.apply(x));
  }

  @BeforeEach
  void clearTraceValues() {
    traceValue = null;
    handlerTraceException = null;
  }

  @Test
  void testRunSuccess() throws ExecutionException, InterruptedException, TimeoutException {
    // EXECUTION
    ChainableFuture<Integer> f = ChainableFuture.supplyStronglyAsync(fastSupplier);

    int res = f.get(1, TimeUnit.MINUTES);

    // ASSERTION
    assertThat(f.isDone())
        .isTrue();
    assertThat(f.state()).isEqualTo(Future.State.SUCCESS);
    assertThat(res).isEqualTo(startValue);
  }

  @Test
  void testRunExecution() {
    // EXECUTION
    ChainableFuture<Integer> f = ChainableFuture.supplyStronglyAsync(slowSupplier);

    // ASSERTION
    assertThat(f.isDone())
        .isFalse();
    assertThat(f.state())
        .isEqualTo(Future.State.RUNNING);
    assertThat(traceValue)
        .isNull();
  }

  @Test
  void testRunFailure() {
    // EXECUTION
    Throwable exception = null;
    ChainableFuture<Integer> f = ChainableFuture.supplyStronglyAsync(throwSupplier);

    try {
      f.get(1, TimeUnit.MINUTES);
    } catch (Exception ex) {
      exception = ex;
    }

    // ASSERTION
    assertThat(f.isDone())
        .isTrue();
    assertThat(f.state())
        .isEqualTo(Future.State.FAILED);
    assertThat(traceValue)
        .isNull();
    assertThat(exception)
        .isNotNull()
        .isOfAnyClassIn(ExecutionException.class);
    assertThat(exception.getCause())
        .isNotNull()
        .isOfAnyClassIn(RuntimeException.class);
  }

  @Test
  void testRunCancellation() {
    // EXECUTION
    Throwable exception = null;
    ChainableFuture<Integer> f = ChainableFuture.supplyStronglyAsync(slowSupplier);

    f.cancel(true);
    try {
      f.get(1, TimeUnit.MINUTES);
    } catch (Exception ex) {
      exception = ex;
    }

    // ASSERTION
    assertThat(f.isDone())
        .isTrue();
    assertThat(f.state())
        .isEqualTo(Future.State.CANCELLED);
    assertThat(traceValue)
        .isNull();
    assertThat(exception)
        .isNotNull()
        .isOfAnyClassIn(ExecutionException.class);
    assertThat(exception.getCause())
        .isNotNull()
        .isOfAnyClassIn(CancellationException.class);
  }

  @Test
  void testApplySuccess() throws ExecutionException, InterruptedException, TimeoutException {
    // EXECUTION
    ChainableFuture<Integer> f = ChainableFuture
        .supplyStronglyAsync(fastSupplier)
        .thenStronglyMapAsync(fastIncrement)
        .thenStronglyMapAsync(fastIncrement)
        .thenStronglyMapAsync(fastIncrement)
        .thenStronglyMapAsync(fastIncrement);

    int res = f.get(1, TimeUnit.MINUTES);

    // ASSERTION
    assertThat(f.isDone())
        .isTrue();
    assertThat(f.state())
        .isEqualTo(Future.State.SUCCESS);
    assertThat(res)
        .isEqualTo(startValue + 4);
  }

  @Test
  void testApplyExecution() {
    // EXECUTION
    ChainableFuture<Integer> f = ChainableFuture
        .supplyStronglyAsync(slowSupplier)
        .thenStronglyMapAsync(slowIncrement);

    // ASSERTION
    assertThat(f.isDone())
        .isFalse();
    assertThat(f.state())
        .isEqualTo(Future.State.RUNNING);
    assertThat(traceValue)
        .isNull();
  }

  @Test
  void testApplyFailure() {
    // EXECUTION
    ChainableFuture<Integer> f = ChainableFuture
        .supplyStronglyAsync(fastSupplier)
        .thenStronglyMapAsync(fastIncrement)
        .thenStronglyMapAsync(throwIncrement);

    uncheckedWaitForTaskCompletion(f);

    // ASSERTION
    assertThat(f.isDone())
        .isTrue();
    assertThat(f.state())
        .isEqualTo(Future.State.FAILED);
    assertThat(traceValue)
        .isEqualTo(startValue + 1);
  }

  @Test
  void testApplyHeadCancellation() {
    // EXECUTION
    ChainableFuture<Integer> head = ChainableFuture.supplyStronglyAsync(slowSupplier);
    ChainableFuture<Integer> tail = head.thenStronglyMapAsync(slowIncrement);

    head.cancel(true);
    uncheckedWaitForTaskCompletion(head, tail);

    // ASSERTION
    assertThat(head.isDone())
        .isTrue();
    assertThat(tail.isDone())
        .isTrue();
    assertThat(head.state())
        .isEqualTo(Future.State.CANCELLED);
    assertThat(tail.state())
        .isEqualTo(Future.State.FAILED);
    assertThat(traceValue)
        .isNull();
  }

  @Test
  void testApplyHeadCancellationAfterHeadDone() {
    // EXECUTION
    ChainableFuture<Integer> head = ChainableFuture.supplyStronglyAsync(fastSupplier);
    ChainableFuture<Integer> tail = head.thenStronglyMapAsync(fastIncrement);

    uncheckedWaitForTaskCompletion(head);
    head.cancel(true);
    uncheckedWaitForTaskCompletion(tail);

    // ASSERTION
    assertThat(head.isDone())
        .isTrue();
    assertThat(tail.isDone())
        .isTrue();
    assertThat(head.state())
        .isEqualTo(Future.State.SUCCESS);
    assertThat(tail.state())
        .isEqualTo(Future.State.SUCCESS); // cancellation does not propagate downstream
    assertThat(traceValue)
        .isEqualTo(startValue + 1);
  }

  @Test
  void testApplyTailCancellationWithStrongHead() {
    // EXECUTION
    ChainableFuture<Integer> head = ChainableFuture.supplyStronglyAsync(fastSupplier);
    ChainableFuture<Integer> tail = head.thenStronglyMapAsync(slowIncrement);

    tail.cancel(true);
    uncheckedWaitForTaskCompletion(head, tail);

    // ASSERTION
    assertThat(head.isDone())
        .isTrue();
    assertThat(tail.isDone())
        .isTrue();
    assertThat(head.state())
        .isEqualTo(Future.State.SUCCESS);
    assertThat(tail.state())
        .isEqualTo(Future.State.CANCELLED);
    assertThat(traceValue)
        .isEqualTo(startValue);
  }

  @Test
  void testApplyTailCancellationWithWeakHead() {
    // EXECUTION
    ChainableFuture<Integer> head = ChainableFuture.supplyWeaklyAsync(slowSupplier);
    ChainableFuture<Integer> tail = head.thenStronglyMapAsync(slowIncrement);

    tail.cancel(true);
    uncheckedWaitForTaskCompletion(head, tail);

    // ASSERTION
    assertThat(head.isDone())
        .isTrue();
    assertThat(tail.isDone())
        .isTrue();
    assertThat(head.state())
        .isEqualTo(Future.State.CANCELLED);
    assertThat(tail.state())
        .isEqualTo(Future.State.CANCELLED);
    assertThat(traceValue)
        .isNull();
  }

  @Test
  void testApplyPartialChildrenCancellationWithWeakHead() {
    // EXECUTION
    ChainableFuture<Integer> head = ChainableFuture.supplyWeaklyAsync(slowSupplier);
    ChainableFuture<Integer> child1 = head.thenStronglyMapAsync(slowIncrement);
    ChainableFuture<Integer> child2 = head.thenStronglyMapAsync(slowIncrement);
    ChainableFuture<Integer> child3 = head.thenStronglyMapAsync(fastIncrement);

    child1.cancel(true);
    child2.cancel(true);
    uncheckedWaitForTaskCompletion(head, child1, child2, child3);

    // ASSERTION
    assertThat(head.isDone())
        .isTrue();
    assertThat(child1.isDone())
        .isTrue();
    assertThat(child2.isDone())
        .isTrue();
    assertThat(child3.isDone())
        .isTrue();
    assertThat(head.state())
        .isEqualTo(Future.State.SUCCESS);
    assertThat(child1.state())
        .isEqualTo(Future.State.CANCELLED);
    assertThat(child2.state())
        .isEqualTo(Future.State.CANCELLED);
    assertThat(child3.state())
        .isEqualTo(Future.State.SUCCESS);
    assertThat(traceValue)
        .isEqualTo(startValue + 1);
  }

  @Test
  void testApplyOverallChildrenCancellationWithWeakHead() {
    // EXECUTION
    ChainableFuture<Integer> head = ChainableFuture.supplyWeaklyAsync(slowSupplier);
    ChainableFuture<Integer> child1 = head.thenStronglyMapAsync(slowIncrement);
    ChainableFuture<Integer> child2 = head.thenStronglyMapAsync(slowIncrement);
    ChainableFuture<Integer> child3 = head.thenStronglyMapAsync(slowIncrement);

    child1.cancel(true);
    child2.cancel(true);
    child3.cancel(true);
    uncheckedWaitForTaskCompletion(head, child1, child2, child3);

    // ASSERTION
    assertThat(head.isDone())
        .isTrue();
    assertThat(child1.isDone())
        .isTrue();
    assertThat(child2.isDone())
        .isTrue();
    assertThat(child3.isDone())
        .isTrue();
    assertThat(head.state())
        .isEqualTo(Future.State.CANCELLED);
    assertThat(child1.state())
        .isEqualTo(Future.State.CANCELLED);
    assertThat(child2.state())
        .isEqualTo(Future.State.CANCELLED);
    assertThat(child3.state())
        .isEqualTo(Future.State.CANCELLED);
    assertThat(traceValue)
        .isNull();
  }


  @Test
  void testHandleSuccess() {
    // EXECUTION
    ChainableFuture<Integer> f = ChainableFuture
        .supplyStronglyAsync(fastSupplier)
        .thenStronglyHandleAsync(handler);

    uncheckedWaitForTaskCompletion(f);

    // ASSERTION
    assertThat(f.isDone())
        .isTrue();
    assertThat(f.state())
        .isEqualTo(Future.State.SUCCESS);
    assertThat(handlerTraceException)
        .isNull();
  }

  @Test
  void testHandleExecution() {
    // EXECUTION
    ChainableFuture<Integer> f = ChainableFuture
        .supplyStronglyAsync(slowSupplier)
        .thenStronglyHandleAsync(handler);

    // ASSERTION
    assertThat(f.isDone())
        .isFalse();
    assertThat(f.state())
        .isEqualTo(Future.State.RUNNING);
    assertThat(handlerTraceException)
        .isNull();
  }

  @Test
  void testHandleFailure() {
    // EXECUTION
    ChainableFuture<Integer> f = ChainableFuture
        .supplyStronglyAsync(throwSupplier)
        .thenStronglyHandleAsync(handler);

    uncheckedWaitForTaskCompletion(f);

    // ASSERTION
    assertThat(f.isDone())
        .isTrue();
    assertThat(f.state())
        .isEqualTo(Future.State.SUCCESS); // Proper handling of failed task means success
    assertThat(handlerTraceException)
        .isNotNull()
        .isEqualTo(runtimeException); // Handles inner exception to previous chain link
  }

  @Test
  void testHandleHeadCancellation() {
    // EXECUTION
    ChainableFuture<Integer> head = ChainableFuture.supplyStronglyAsync(slowSupplier);
    ChainableFuture<Integer> tail = head.thenStronglyHandleAsync(handler);

    head.cancel(true);
    uncheckedWaitForTaskCompletion(head, tail);

    // ASSERTION
    assertThat(head.isDone())
        .isTrue();
    assertThat(tail.isDone())
        .isTrue();
    assertThat(head.state())
        .isEqualTo(Future.State.CANCELLED);
    assertThat(tail.state())
        .isEqualTo(Future.State.SUCCESS);
    assertThat(handlerTraceException)
        .isNotNull()
        .isOfAnyClassIn(CancellationException.class);
  }

  @Test
  void testHandleHeadCancellationAfterHeadDone() {
    // EXECUTION
    ChainableFuture<Integer> head = ChainableFuture.supplyStronglyAsync(fastSupplier);
    ChainableFuture<Integer> tail = head.thenStronglyHandleAsync(handler);

    uncheckedWaitForTaskCompletion(head);
    head.cancel(true);
    uncheckedWaitForTaskCompletion(tail);

    // ASSERTION
    assertThat(head.isDone())
        .isTrue();
    assertThat(tail.isDone())
        .isTrue();
    assertThat(head.state())
        .isEqualTo(Future.State.SUCCESS);
    assertThat(tail.state())
        .isEqualTo(Future.State.SUCCESS); // cancellation does not propagate downstream
    assertThat(handlerTraceException)
        .isNull();
  }

  @Test
  void testHandleTailCancellationWithStrongHead() {
    // EXECUTION
    ChainableFuture<Integer> head = ChainableFuture.supplyStronglyAsync(fastSupplier);
    ChainableFuture<Integer> tail = head.thenStronglyHandleAsync(handler);

    tail.cancel(true);
    uncheckedWaitForTaskCompletion(head, tail);

    // ASSERTION
    assertThat(head.isDone())
        .isTrue();
    assertThat(tail.isDone())
        .isTrue();
    assertThat(head.state())
        .isEqualTo(Future.State.SUCCESS);
    assertThat(tail.state())
        .isEqualTo(Future.State.CANCELLED);
    assertThat(handlerTraceException)
        .isNull();
  }

  @Test
  void testHandleTailCancellationWithWeakHead() {
    // EXECUTION
    ChainableFuture<Integer> head = ChainableFuture.supplyWeaklyAsync(fastSupplier);
    ChainableFuture<Integer> tail = head.thenStronglyHandleAsync(handler);

    tail.cancel(true);
    uncheckedWaitForTaskCompletion(head, tail);

    // ASSERTION
    assertThat(head.isDone())
        .isTrue();
    assertThat(tail.isDone())
        .isTrue();
    assertThat(head.state())
        .isEqualTo(Future.State.CANCELLED);
    assertThat(tail.state())
        .isEqualTo(Future.State.CANCELLED);
    assertThat(handlerTraceException)
        .isNull();
  }

  @Test
  void testHandlePartialChildrenCancellationWithWeakHead() {
    // EXECUTION
    ChainableFuture<Integer> head = ChainableFuture.supplyWeaklyAsync(slowSupplier);
    ChainableFuture<Integer> child1 = head.thenStronglyHandleAsync(handler);
    ChainableFuture<Integer> child2 = head.thenStronglyHandleAsync(handler);
    ChainableFuture<Integer> child3 = head.thenStronglyHandleAsync(handler);

    child1.cancel(true);
    child2.cancel(true);
    uncheckedWaitForTaskCompletion(head, child1, child2, child3);

    // ASSERTION
    assertThat(head.isDone())
        .isTrue();
    assertThat(child1.isDone())
        .isTrue();
    assertThat(child2.isDone())
        .isTrue();
    assertThat(child3.isDone())
        .isTrue();
    assertThat(head.state())
        .isEqualTo(Future.State.SUCCESS);
    assertThat(child1.state())
        .isEqualTo(Future.State.CANCELLED);
    assertThat(child2.state())
        .isEqualTo(Future.State.CANCELLED);
    assertThat(child3.state())
        .isEqualTo(Future.State.SUCCESS);
  }

  @Test
  void testHandleOverallChildrenCancellationWithWeakHead() {
    // EXECUTION
    ChainableFuture<Integer> head = ChainableFuture.supplyWeaklyAsync(slowSupplier);
    ChainableFuture<Integer> child1 = head.thenStronglyHandleAsync(handler);
    ChainableFuture<Integer> child2 = head.thenStronglyHandleAsync(handler);
    ChainableFuture<Integer> child3 = head.thenStronglyHandleAsync(handler);

    child1.cancel(true);
    child2.cancel(true);
    child3.cancel(true);
    uncheckedWaitForTaskCompletion(head, child1, child2, child3);

    // ASSERTION
    assertThat(head.isDone())
        .isTrue();
    assertThat(child1.isDone())
        .isTrue();
    assertThat(child2.isDone())
        .isTrue();
    assertThat(child3.isDone())
        .isTrue();
    assertThat(head.state())
        .isEqualTo(Future.State.CANCELLED);
    assertThat(child1.state())
        .isEqualTo(Future.State.CANCELLED);
    assertThat(child2.state())
        .isEqualTo(Future.State.CANCELLED);
    assertThat(child3.state())
        .isEqualTo(Future.State.CANCELLED);
  }

  @Test
  void testHandleTransitivityAfterHeadFailure() {
    // EXECUTION
    ChainableFuture<Integer> head = ChainableFuture.supplyStronglyAsync(throwSupplier);
    ChainableFuture<Integer> tail = head
        .thenStronglyMapAsync(fastIncrement)
        .thenStronglyHandleAsync(handler);

    uncheckedWaitForTaskCompletion(head, tail);

    // ASSERTION
    assertThat(head.isDone())
        .isTrue();
    assertThat(tail.isDone())
        .isTrue();
    assertThat(head.state())
        .isEqualTo(Future.State.FAILED);
    assertThat(tail.state())
        .isEqualTo(Future.State.SUCCESS);

    Throwable exception1 = handlerTraceException;
    assertThat(exception1)
        .isNotNull()
        .isOfAnyClassIn(ChainExecutionException.class)
        .hasMessage(ChainExecutionException.FAILURE_TEMPLATE.formatted(runtimeException));

    Throwable exception2 = exception1.getCause();
    assertThat(exception2)
        .isNotNull()
        .isOfAnyClassIn(RuntimeException.class);
  }

  @Test
  void testHandleTransitivityAfterHeadCancellation() {
    // EXECUTION
    ChainableFuture<Integer> head = ChainableFuture.supplyStronglyAsync(slowSupplier);
    ChainableFuture<Integer> tail = head
        .thenStronglyMapAsync(fastIncrement)
        .thenStronglyHandleAsync(handler);

    head.cancel(true);
    uncheckedWaitForTaskCompletion(head, tail);

    // ASSERTION
    assertThat(head.isDone())
        .isTrue();
    assertThat(tail.isDone())
        .isTrue();
    assertThat(head.state())
        .isEqualTo(Future.State.CANCELLED);
    assertThat(tail.state())
        .isEqualTo(Future.State.SUCCESS);

    Throwable exception1 = handlerTraceException;
    assertThat(exception1)
        .isNotNull()
        .isOfAnyClassIn(ChainExecutionException.class)
        .hasMessage(ChainExecutionException.CANCELLATION);

    Throwable exception2 = exception1.getCause();
    assertThat(exception2)
        .isNotNull()
        .isOfAnyClassIn(CancellationException.class);
  }

  @Test
  void testHandleLongTransitivityAfterHeadFailed() {
    // EXECUTION
    ChainableFuture<Integer> head = ChainableFuture.supplyStronglyAsync(throwSupplier);
    ChainableFuture<Integer> tail = head
        .thenStronglyMapAsync(fastIncrement)
        .thenStronglyMapAsync(fastIncrement)
        .thenStronglyMapAsync(fastIncrement)
        .thenStronglyHandleAsync(handler);

    uncheckedWaitForTaskCompletion(head, tail);

    // ASSERTION
    assertThat(head.isDone())
        .isTrue();
    assertThat(tail.isDone())
        .isTrue();
    assertThat(head.state())
        .isEqualTo(Future.State.FAILED);
    assertThat(tail.state())
        .isEqualTo(Future.State.SUCCESS);

    Throwable exception1 = handlerTraceException;
    assertThat(exception1)
        .isNotNull()
        .isOfAnyClassIn(ChainExecutionException.class)
        .hasMessage(ChainExecutionException.PARENT_FAILURE);

    Throwable exception2 = exception1.getCause();
    assertThat(exception2)
        .isNotNull()
        .isOfAnyClassIn(ChainExecutionException.class)
        .hasMessage(ChainExecutionException.PARENT_FAILURE);

    Throwable exception3 = exception2.getCause();
    assertThat(exception3)
        .isNotNull()
        .isOfAnyClassIn(ChainExecutionException.class)
        .hasMessage(ChainExecutionException.FAILURE_TEMPLATE.formatted(runtimeException));

    Throwable exception4 = exception3.getCause();
    assertThat(exception4)
        .isNotNull()
        .isOfAnyClassIn(RuntimeException.class);
  }

  @Test
  void testHandleLongTransitivityAfterHeadCancellation() {
    // EXECUTION
    ChainableFuture<Integer> head = ChainableFuture.supplyStronglyAsync(slowSupplier);
    ChainableFuture<Integer> tail = head
        .thenStronglyMapAsync(fastIncrement)
        .thenStronglyMapAsync(fastIncrement)
        .thenStronglyMapAsync(fastIncrement)
        .thenStronglyHandleAsync(handler);

    head.cancel(true);
    uncheckedWaitForTaskCompletion(head, tail);

    // ASSERTION
    assertThat(head.isDone())
        .isTrue();
    assertThat(tail.isDone())
        .isTrue();
    assertThat(head.state())
        .isEqualTo(Future.State.CANCELLED);
    assertThat(tail.state())
        .isEqualTo(Future.State.SUCCESS);

    Throwable exception1 = handlerTraceException;
    assertThat(exception1)
        .isNotNull()
        .isOfAnyClassIn(ChainExecutionException.class)
        .hasMessage(ChainExecutionException.PARENT_FAILURE);

    Throwable exception2 = exception1.getCause();
    assertThat(exception2)
        .isNotNull()
        .isOfAnyClassIn(ChainExecutionException.class)
        .hasMessage(ChainExecutionException.PARENT_FAILURE);

    Throwable exception3 = exception2.getCause();
    assertThat(exception3)
        .isNotNull()
        .isOfAnyClassIn(ChainExecutionException.class)
        .hasMessage(ChainExecutionException.CANCELLATION);

    Throwable exception4 = exception3.getCause();
    assertThat(exception4)
        .isNotNull()
        .isOfAnyClassIn(CancellationException.class);
  }


  @Test
  void testComposeSuccess() throws ExecutionException, InterruptedException, TimeoutException {
    // EXECUTION
    ChainableFuture<Integer> f = ChainableFuture
        .supplyStronglyAsync(fastSupplier)
        .thenStronglyComposeAsync(fastAsyncIncrement)
        .thenStronglyComposeAsync(fastAsyncIncrement)
        .thenStronglyComposeAsync(fastAsyncIncrement)
        .thenStronglyComposeAsync(fastAsyncIncrement);

    int res = f.get(1, TimeUnit.MINUTES);

    // ASSERTION
    assertThat(f.isDone())
        .isTrue();
    assertThat(f.state())
        .isEqualTo(Future.State.SUCCESS);
    assertThat(res)
        .isEqualTo(startValue + 4);
  }

  @Test
  void testComposeExecution() {
    // EXECUTION
    ChainableFuture<Integer> f = ChainableFuture
        .supplyStronglyAsync(slowSupplier)
        .thenStronglyComposeAsync(slowAsyncIncrement);

    // ASSERTION
    assertThat(f.isDone())
        .isFalse();
    assertThat(f.state())
        .isEqualTo(Future.State.RUNNING);
    assertThat(traceValue)
        .isNull();
  }

  @Test
  void testComposeFailure() {
    // EXECUTION
    ChainableFuture<Integer> f = ChainableFuture
        .supplyStronglyAsync(fastSupplier)
        .thenStronglyComposeAsync(fastAsyncIncrement)
        .thenStronglyComposeAsync(throwAsyncIncrement);

    uncheckedWaitForTaskCompletion(f);

    // ASSERTION
    assertThat(f.isDone())
        .isTrue();
    assertThat(f.state())
        .isEqualTo(Future.State.FAILED);
    assertThat(traceValue)
        .isEqualTo(startValue + 1);
  }

  @Test
  void testComposeHeadCancellation() {
    // EXECUTION
    ChainableFuture<Integer> head = ChainableFuture.supplyStronglyAsync(slowSupplier);
    ChainableFuture<Integer> tail = head.thenStronglyComposeAsync(slowAsyncIncrement);

    head.cancel(true);
    uncheckedWaitForTaskCompletion(head, tail);

    // ASSERTION
    assertThat(head.isDone())
        .isTrue();
    assertThat(tail.isDone())
        .isTrue();
    assertThat(head.state())
        .isEqualTo(Future.State.CANCELLED);
    assertThat(tail.state())
        .isEqualTo(Future.State.FAILED);
    assertThat(traceValue)
        .isNull();
  }

  @Test
  void testComposeHeadCancellationAfterHeadDone() {
    // EXECUTION
    ChainableFuture<Integer> head = ChainableFuture.supplyStronglyAsync(fastSupplier);
    ChainableFuture<Integer> tail = head.thenStronglyComposeAsync(fastAsyncIncrement);

    uncheckedWaitForTaskCompletion(head);
    head.cancel(true);
    uncheckedWaitForTaskCompletion(tail);

    // ASSERTION
    assertThat(head.isDone())
        .isTrue();
    assertThat(tail.isDone())
        .isTrue();
    assertThat(head.state())
        .isEqualTo(Future.State.SUCCESS);
    assertThat(tail.state())
        .isEqualTo(Future.State.SUCCESS); // cancellation does not propagate downstream
    assertThat(traceValue)
        .isEqualTo(startValue + 1);
  }

  @Test
  void testComposeTailCancellationWithStrongHead() {
    // EXECUTION
    ChainableFuture<Integer> head = ChainableFuture.supplyStronglyAsync(fastSupplier);
    ChainableFuture<Integer> tail = head.thenStronglyComposeAsync(slowAsyncIncrement);

    tail.cancel(true);
    uncheckedWaitForTaskCompletion(head, tail);

    // ASSERTION
    assertThat(head.isDone())
        .isTrue();
    assertThat(tail.isDone())
        .isTrue();
    assertThat(head.state())
        .isEqualTo(Future.State.SUCCESS);
    assertThat(tail.state())
        .isEqualTo(Future.State.CANCELLED);
    assertThat(traceValue)
        .isEqualTo(startValue);
  }

  @Test
  void testComposeTailCancellationWithWeakHead() {
    // EXECUTION
    ChainableFuture<Integer> head = ChainableFuture.supplyWeaklyAsync(slowSupplier);
    ChainableFuture<Integer> tail = head.thenStronglyComposeAsync(slowAsyncIncrement);

    tail.cancel(true);
    uncheckedWaitForTaskCompletion(head, tail);

    // ASSERTION
    assertThat(head.isDone())
        .isTrue();
    assertThat(tail.isDone())
        .isTrue();
    assertThat(head.state())
        .isEqualTo(Future.State.CANCELLED);
    assertThat(tail.state())
        .isEqualTo(Future.State.CANCELLED);
    assertThat(traceValue)
        .isNull();
  }

  @Test
  void testComposePartialChildrenCancellationWithWeakHead() {
    // EXECUTION
    ChainableFuture<Integer> head = ChainableFuture.supplyWeaklyAsync(slowSupplier);
    ChainableFuture<Integer> child1 = head.thenStronglyComposeAsync(slowAsyncIncrement);
    ChainableFuture<Integer> child2 = head.thenStronglyComposeAsync(slowAsyncIncrement);
    ChainableFuture<Integer> child3 = head.thenStronglyComposeAsync(fastAsyncIncrement);

    child1.cancel(true);
    child2.cancel(true);
    uncheckedWaitForTaskCompletion(head, child1, child2, child3);

    // ASSERTION
    assertThat(head.isDone())
        .isTrue();
    assertThat(child1.isDone())
        .isTrue();
    assertThat(child2.isDone())
        .isTrue();
    assertThat(child3.isDone())
        .isTrue();
    assertThat(head.state())
        .isEqualTo(Future.State.SUCCESS);
    assertThat(child1.state())
        .isEqualTo(Future.State.CANCELLED);
    assertThat(child2.state())
        .isEqualTo(Future.State.CANCELLED);
    assertThat(child3.state())
        .isEqualTo(Future.State.SUCCESS);
    assertThat(traceValue)
        .isEqualTo(startValue + 1);
  }

  @Test
  void testComposeOverallChildrenCancellationWithWeakHead() {
    // EXECUTION
    ChainableFuture<Integer> head = ChainableFuture.supplyWeaklyAsync(slowSupplier);
    ChainableFuture<Integer> child1 = head.thenStronglyComposeAsync(slowAsyncIncrement);
    ChainableFuture<Integer> child2 = head.thenStronglyComposeAsync(slowAsyncIncrement);
    ChainableFuture<Integer> child3 = head.thenStronglyComposeAsync(slowAsyncIncrement);

    child1.cancel(true);
    child2.cancel(true);
    child3.cancel(true);
    uncheckedWaitForTaskCompletion(head, child1, child2, child3);

    // ASSERTION
    assertThat(head.isDone())
        .isTrue();
    assertThat(child1.isDone())
        .isTrue();
    assertThat(child2.isDone())
        .isTrue();
    assertThat(child3.isDone())
        .isTrue();
    assertThat(head.state())
        .isEqualTo(Future.State.CANCELLED);
    assertThat(child1.state())
        .isEqualTo(Future.State.CANCELLED);
    assertThat(child2.state())
        .isEqualTo(Future.State.CANCELLED);
    assertThat(child3.state())
        .isEqualTo(Future.State.CANCELLED);
    assertThat(traceValue)
        .isNull();
  }


  @Test
  void testAwaitAllSuccess() {
    // EXECUTION
    ChainableFuture<Integer> parent1 = ChainableFuture.supplyStronglyAsync(fastSupplier);
    ChainableFuture<Integer> parent2 = ChainableFuture.supplyStronglyAsync(fastSupplier);
    ChainableFuture<Integer> parent3 = ChainableFuture.supplyStronglyAsync(fastSupplier);
    ChainableFuture<Void> collector = ChainableFuture.awaitAllStronglyAsync(List.of(parent1, parent2, parent3));

    uncheckedWaitForTaskCompletion(collector);

    // ASSERTION
    assertThat(parent1.isDone())
        .isTrue();
    assertThat(parent2.isDone())
        .isTrue();
    assertThat(parent3.isDone())
        .isTrue();
    assertThat(collector.isDone())
        .isTrue();
    assertThat(collector.state())
        .isEqualTo(Future.State.SUCCESS);
    assertThat(traceValue)
        .isEqualTo(startValue);
  }

  @Test
  void testAwaitAllExecution() {
    // EXECUTION
    ChainableFuture<Integer> parent1 = ChainableFuture.supplyStronglyAsync(slowSupplier);
    ChainableFuture<Integer> parent2 = ChainableFuture.supplyStronglyAsync(slowSupplier);
    ChainableFuture<Integer> parent3 = ChainableFuture.supplyStronglyAsync(slowSupplier);
    ChainableFuture<Void> collector = ChainableFuture.awaitAllStronglyAsync(List.of(parent1, parent2, parent3));

    // ASSERTION
    assertThat(parent1.isDone())
        .isFalse();
    assertThat(parent2.isDone())
        .isFalse();
    assertThat(parent3.isDone())
        .isFalse();
    assertThat(collector.isDone())
        .isFalse();
    assertThat(collector.state())
        .isEqualTo(Future.State.RUNNING);
    assertThat(traceValue)
        .isNull();
  }

  @Test
  void testAwaitAllFailure() {
    // EXECUTION
    ChainableFuture<Integer> parent1 = ChainableFuture.supplyStronglyAsync(slowSupplier);
    ChainableFuture<Integer> parent2 = ChainableFuture.supplyStronglyAsync(slowSupplier);
    ChainableFuture<Integer> parent3 = ChainableFuture.supplyStronglyAsync(throwSupplier);
    ChainableFuture<Void> collector = ChainableFuture.awaitAllStronglyAsync(List.of(parent1, parent2, parent3));

    uncheckedWaitForTaskCompletion(collector);

    // ASSERTION
    assertThat(parent1.isDone())
        .isTrue();
    assertThat(parent2.isDone())
        .isTrue();
    assertThat(parent3.isDone())
        .isTrue();
    assertThat(collector.isDone())
        .isTrue();
    assertThat(parent1.state())
        .isEqualTo(Future.State.SUCCESS);
    assertThat(parent2.state())
        .isEqualTo(Future.State.SUCCESS);
    assertThat(parent3.state())
        .isEqualTo(Future.State.FAILED);
    assertThat(collector.state())
        .isEqualTo(Future.State.SUCCESS);
    assertThat(traceValue)
        .isEqualTo(startValue);
  }

  @Test
  void testAwaitAllPartialParentCancellation() {
    // EXECUTION
    ChainableFuture<Integer> parent1 = ChainableFuture.supplyStronglyAsync(slowSupplier);
    ChainableFuture<Integer> parent2 = ChainableFuture.supplyStronglyAsync(slowSupplier);
    ChainableFuture<Integer> parent3 = ChainableFuture.supplyStronglyAsync(slowSupplier);
    ChainableFuture<Void> collector = ChainableFuture.awaitAllStronglyAsync(List.of(parent1, parent2, parent3));

    parent1.cancel(true);
    parent2.cancel(true);
    uncheckedWaitForTaskCompletion(collector);

    // ASSERTION
    assertThat(parent1.isDone())
        .isTrue();
    assertThat(parent2.isDone())
        .isTrue();
    assertThat(parent3.isDone())
        .isTrue();
    assertThat(collector.isDone())
        .isTrue();
    assertThat(parent1.state())
        .isEqualTo(Future.State.CANCELLED);
    assertThat(parent2.state())
        .isEqualTo(Future.State.CANCELLED);
    assertThat(parent3.state())
        .isEqualTo(Future.State.SUCCESS);
    assertThat(collector.state())
        .isEqualTo(Future.State.SUCCESS);
    assertThat(traceValue)
        .isEqualTo(startValue);
  }

  @Test
  void testAwaitAllOverallParentCancellation() {
    // EXECUTION
    ChainableFuture<Integer> parent1 = ChainableFuture.supplyStronglyAsync(slowSupplier);
    ChainableFuture<Integer> parent2 = ChainableFuture.supplyStronglyAsync(slowSupplier);
    ChainableFuture<Integer> parent3 = ChainableFuture.supplyStronglyAsync(slowSupplier);
    ChainableFuture<Void> collector = ChainableFuture.awaitAllStronglyAsync(List.of(parent1, parent2, parent3));

    parent1.cancel(true);
    parent2.cancel(true);
    parent3.cancel(true);
    uncheckedWaitForTaskCompletion(collector);

    // ASSERTION
    assertThat(parent1.isDone())
        .isTrue();
    assertThat(parent2.isDone())
        .isTrue();
    assertThat(parent3.isDone())
        .isTrue();
    assertThat(collector.isDone())
        .isTrue();
    assertThat(parent1.state())
        .isEqualTo(Future.State.CANCELLED);
    assertThat(parent2.state())
        .isEqualTo(Future.State.CANCELLED);
    assertThat(parent3.state())
        .isEqualTo(Future.State.CANCELLED);
    assertThat(collector.state())
        .isEqualTo(Future.State.SUCCESS);
    assertThat(traceValue)
        .isNull();
  }

  @Test
  void testAwaitAllCancellationWithStrongParents() {
    // EXECUTION
    ChainableFuture<Integer> parent1 = ChainableFuture.supplyStronglyAsync(slowSupplier);
    ChainableFuture<Integer> parent2 = ChainableFuture.supplyStronglyAsync(slowSupplier);
    ChainableFuture<Integer> parent3 = ChainableFuture.supplyStronglyAsync(slowSupplier);
    ChainableFuture<Void> collector = ChainableFuture.awaitAllStronglyAsync(List.of(parent1, parent2, parent3));

    collector.cancel(true);
    uncheckedWaitForTaskCompletion(collector);

    // ASSERTION
    assertThat(parent1.isDone())
        .isFalse();
    assertThat(parent2.isDone())
        .isFalse();
    assertThat(parent3.isDone())
        .isFalse();
    assertThat(collector.isDone())
        .isTrue();
    assertThat(parent1.state())
        .isEqualTo(Future.State.RUNNING);
    assertThat(parent2.state())
        .isEqualTo(Future.State.RUNNING);
    assertThat(parent3.state())
        .isEqualTo(Future.State.RUNNING);
    assertThat(collector.state())
        .isEqualTo(Future.State.CANCELLED);
    assertThat(traceValue)
        .isNull();
  }

  @Test
  void testAwaitAllCancellationWithWeakParents() {
    // EXECUTION
    ChainableFuture<Integer> parent1 = ChainableFuture.supplyWeaklyAsync(slowSupplier);
    ChainableFuture<Integer> parent2 = ChainableFuture.supplyWeaklyAsync(slowSupplier);
    ChainableFuture<Integer> parent3 = ChainableFuture.supplyWeaklyAsync(slowSupplier);
    ChainableFuture<Void> collector = ChainableFuture.awaitAllStronglyAsync(List.of(parent1, parent2, parent3));

    collector.cancel(true);
    uncheckedWaitForTaskCompletion(collector);

    // ASSERTION
    assertThat(parent1.isDone())
        .isTrue();
    assertThat(parent2.isDone())
        .isTrue();
    assertThat(parent3.isDone())
        .isTrue();
    assertThat(collector.isDone())
        .isTrue();
    assertThat(parent1.state())
        .isEqualTo(Future.State.CANCELLED);
    assertThat(parent2.state())
        .isEqualTo(Future.State.CANCELLED);
    assertThat(parent3.state())
        .isEqualTo(Future.State.CANCELLED);
    assertThat(collector.state())
        .isEqualTo(Future.State.CANCELLED);
    assertThat(traceValue)
        .isNull();
  }



//  @Test
//  void testCollectSuccess() throws ExecutionException, InterruptedException, TimeoutException {
//    // EXECUTION
//    ChainableFuture<Integer> parent1 = ChainableFuture.runStronglyAsync(slowSupplier);
//    ChainableFuture<Integer> parent2 = ChainableFuture.runStronglyAsync(slowSupplier);
//    ChainableFuture<Integer> parent3 = ChainableFuture.runStronglyAsync(slowSupplier);
//    ChainableFuture<List<Integer>> collector = ChainableFuture
//        .collectStronglyAsync(List.of(parent1, parent2, parent3));
//
//    List<Integer> res = collector.get(1, TimeUnit.MINUTES);
//
//    // ASSERTION
//    assertThat(collector.isDone())
//        .isTrue();
//    assertThat(collector.state())
//        .isEqualTo(Future.State.SUCCESS);
//    Assert.assertEquals(res, List.of(startValue, startValue, startValue));
//  }
//
//  @Test
//  void testCollectExecution() {
//    // EXECUTION
//    ChainableFuture<Integer> parent1 = ChainableFuture.runStronglyAsync(slowSupplier);
//    ChainableFuture<Integer> parent2 = ChainableFuture.runStronglyAsync(slowSupplier);
//    ChainableFuture<Integer> parent3 = ChainableFuture.runStronglyAsync(slowSupplier);
//    ChainableFuture<List<Integer>> collector = ChainableFuture
//        .collectStronglyAsync(List.of(parent1, parent2, parent3));
//
//    // ASSERTION
//    assertThat(collector.isDone())
//        .isFalse();
//    assertThat(collector.state())
//        .isEqualTo(Future.State.RUNNING);
//  }
//
//  @Test
//  void testCollectFailure() {
//    // EXECUTION
//    ChainableFuture<Integer> parent1 = ChainableFuture.runStronglyAsync(slowSupplier);
//    ChainableFuture<Integer> parent2 = ChainableFuture.runStronglyAsync(slowSupplier);
//    ChainableFuture<Integer> parent3 = ChainableFuture.runStronglyAsync(throwSupplier);
//    ChainableFuture<List<Integer>> collector = ChainableFuture
//        .collectStronglyAsync(List.of(parent1, parent2, parent3));
//
//    uncheckedWaitForTaskCompletion(collector);
//
//    // ASSERTION
//    assertThat(collector.isDone())
//        .isTrue();
//    Assert.assertEquals(collector.state(), Future.State.FAILED);
//    assertThat(traceValue)
//        .isEqualTo(startValue);
//  }
//
//  @Test
//  void testCollectHeadCancellation() {
//    // EXECUTION
//    ChainableFuture<Integer> head = ChainableFuture.runStronglyAsync(slowSupplier);
//    ChainableFuture<Integer> tail = head.thenStronglyMapAsync(slowIncrement);
//
//    head.cancel(true);
//    uncheckedWaitForTaskCompletion(head, tail);
//
//    // ASSERTION
//    assertThat(head.isDone())
//        .isTrue();
//    assertThat(tail.isDone())
//        .isTrue();
//    assertThat(head.state())
//        .isEqualTo(Future.State.CANCELLED);
//    assertThat(tail.state())
//        .isEqualTo(Future.State.FAILED);
//    assertThat(traceValue)
//        .isNull();
//  }



  private void uncheckedSleep(Duration duration) {
    try {
      Thread.sleep(duration); // NOSONAR
    } catch (InterruptedException e) {
      throw new RuntimeException();
    }
  }

  private void uncheckedWaitForTaskCompletion(ChainableFuture<?>...futures) {
    for (var future : futures) {
      try {
        future.waitCompletion(1, TimeUnit.MINUTES);
      } catch (Throwable ignored) { } // NOSONAR
    }
  }
}
