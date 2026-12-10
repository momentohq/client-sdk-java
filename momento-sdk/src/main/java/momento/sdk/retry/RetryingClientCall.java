package momento.sdk.retry;

import com.google.common.base.Preconditions;
import io.grpc.ClientCall;
import io.grpc.Metadata;
import javax.annotation.Nullable;

/**
 * A custom implementation of {@link ClientCall} that handles retrying unary (single request, single
 * response) and streaming call operations. This class is used by the RetryClientInterceptor to
 * manage retry logic for failed gRPC calls.
 *
 * <p>The {@code RetryingClientCall} wraps an original {@link ClientCall} and intercepts the methods
 * related to starting, sending messages, and handling the response. If the original call encounters
 * an error, the interceptor schedules a retry attempt based on the configured retry strategy and
 * eligibility rules.
 *
 * <p>Each instance of {@code RetryingClientCall} maintains its own state, including the request
 * message, response listener, headers, and other properties specific to the call. When a retry is
 * needed, a new instance of this class is created with the original request details, and the retry
 * attempt is initiated.
 */
public class RetryingClientCall<ReqT, RespT> extends ClientCall<ReqT, RespT> {

  // The caller (grpc's ClientCalls) drives start/request/sendMessage/halfClose on its own thread,
  // while retry() runs on the retry executor. If an attempt fails fast, a retry can begin before
  // the caller has finished, so every access to the call state is guarded by this lock, and
  // retry() replays only the steps the caller has already taken. Steps the caller takes later go
  // to the new delegate directly, so each attempt sees each step exactly once.
  private final Object lock = new Object();

  private ClientCall<ReqT, RespT> delegate;
  private Listener<RespT> responseListener;
  private Metadata headers;
  private ReqT message;
  private int numMessages;
  private boolean compressionEnabled;
  private boolean compressionSet;
  private boolean halfClosed;

  /**
   * Constructs a new instance of {@code RetryingClientCall} with the provided delegate.
   *
   * @param delegate The original {@link ClientCall} to be wrapped and managed by this retrying
   *     call.
   */
  public RetryingClientCall(final ClientCall<ReqT, RespT> delegate) {
    this.delegate = delegate;
  }

  @Override
  public void start(Listener<RespT> responseListener, Metadata headers) {
    Preconditions.checkNotNull(responseListener, "responseListener cannot be null");
    Preconditions.checkNotNull(headers, "Headers cannot be null");
    synchronized (lock) {
      this.responseListener = responseListener;
      this.headers = headers;
      this.delegate.start(responseListener, headers);
    }
  }

  @Override
  public void request(int numMessages) {
    synchronized (lock) {
      this.numMessages += numMessages;
      this.delegate.request(numMessages);
    }
  }

  @Override
  public void cancel(@Nullable String message, @Nullable Throwable cause) {
    synchronized (lock) {
      this.delegate.cancel(message, cause);
    }
  }

  @Override
  public void halfClose() {
    synchronized (lock) {
      this.halfClosed = true;
      this.delegate.halfClose();
    }
  }

  @Override
  public void setMessageCompression(boolean enabled) {
    synchronized (lock) {
      this.compressionEnabled = enabled;
      this.compressionSet = true;
      this.delegate.setMessageCompression(enabled);
    }
  }

  @Override
  public void sendMessage(ReqT message) {
    synchronized (lock) {
      Preconditions.checkState(this.message == null, "Expecting only one message to be sent");
      this.message = message;
      this.delegate.sendMessage(message);
    }
  }

  @Override
  public boolean isReady() {
    synchronized (lock) {
      return delegate.isReady();
    }
  }

  /**
   * This method is called by the RetryClientInterceptor's listener if there was an error in the
   * original request. It is responsible for scheduling a retry attempt with the same request
   * details as the original call.
   *
   * <p>Only the steps the caller has already taken are replayed on the new delegate. If the caller
   * has not yet sent its message or half-closed, it will do so on the new delegate itself.
   *
   * @param delegate The new {@link ClientCall} instance to be used for the retry attempt.
   */
  public void retry(ClientCall<ReqT, RespT> delegate) {
    synchronized (lock) {
      this.delegate = delegate;
      try {
        this.delegate.start(responseListener, headers);
        if (compressionSet) {
          this.delegate.setMessageCompression(compressionEnabled);
        }
        if (numMessages > 0) {
          this.delegate.request(numMessages);
        }
        if (message != null) {
          this.delegate.sendMessage(message);
        }
        if (halfClosed) {
          this.delegate.halfClose();
        }
      } catch (Throwable t) {
        // we try to cancel the request on any errors
        this.delegate.cancel(t.getMessage(), t);
      }
    }
  }
}
