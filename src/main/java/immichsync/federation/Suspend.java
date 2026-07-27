package immichsync.federation;

import kotlin.coroutines.Continuation;
import kotlin.coroutines.EmptyCoroutineContext;
import kotlin.jvm.functions.Function2;
import kotlinx.coroutines.BuildersKt;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Runs a Kotlin {@code suspend} function to completion on the calling thread.
 *
 * <p>This exists in Java rather than Scala only because {@code runBlocking}'s signature is
 * {@code Function2<? super CoroutineScope, ? super Continuation<? super T>, ?>}, and Scala 3
 * cannot be persuaded that any concrete function type conforms to that nest of wildcards.
 * Java erases the whole question away.
 *
 * <p>Why {@code runBlocking} at all: UniFFI's async support polls the Rust future and
 * suspends between polls until the Rust waker resumes it, so a real coroutine event loop has
 * to be present. A hand-rolled Continuation accepts the first poll and then silently stalls.
 */
public final class Suspend {

  /** A call to a generated suspend method, e.g. {@code endpoint::connect}. */
  @FunctionalInterface
  public interface Call<T> {
    Object invoke(Continuation<T> continuation);
  }

  private Suspend() {}

  @SuppressWarnings({"unchecked", "rawtypes"})
  public static <T> T blocking(Call<T> call) throws InterruptedException {
    return (T)
        BuildersKt.runBlocking(
            EmptyCoroutineContext.INSTANCE,
            (Function2) (scope, continuation) -> call.invoke((Continuation<T>) continuation));
  }

  private static final ConcurrentHashMap<String, Method> METHODS = new ConcurrentHashMap<>();

  /**
   * Calls a suspend method whose JVM name no language can spell.
   *
   * <p>Kotlin mangles any method taking an inline value class - here {@code UInt} - into names
   * like {@code readToEnd-qim9Vi0}. A hyphen is not a legal Java or Scala identifier, and
   * Scala 3 rewrites even a backticked one to {@code readToEnd$minusqim9Vi0}, which does not
   * exist. So these are reached reflectively, with the lookup cached.
   *
   * @param args arguments before the trailing Continuation, which is appended here
   */
  @SuppressWarnings("unchecked")
  public static <T> T blockingMangled(Object receiver, String methodName, Object... args)
      throws InterruptedException {
    Method method =
        METHODS.computeIfAbsent(
            receiver.getClass().getName() + "#" + methodName + "/" + args.length,
            key -> {
              for (Method candidate : receiver.getClass().getMethods()) {
                if (candidate.getName().equals(methodName)
                    && candidate.getParameterCount() == args.length + 1) {
                  return candidate;
                }
              }
              throw new NoSuchMethodError(
                  methodName + " taking " + args.length + " args on " + receiver.getClass());
            });

    Object[] full = new Object[args.length + 1];
    System.arraycopy(args, 0, full, 0, args.length);
    return blocking(
        continuation -> {
          full[args.length] = continuation;
          try {
            return method.invoke(receiver, full);
          } catch (IllegalAccessException e) {
            throw new IllegalStateException(e);
          } catch (InvocationTargetException e) {
            Throwable cause = e.getCause();
            if (cause instanceof RuntimeException runtime) throw runtime;
            if (cause instanceof Error error) throw error;
            throw new IllegalStateException(cause);
          }
        });
  }
}
