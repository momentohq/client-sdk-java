package momento.sdk.retry;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

import io.grpc.ClientCall;
import io.grpc.Metadata;
import io.grpc.Status;
import java.util.ArrayList;
import java.util.List;
import javax.annotation.Nullable;
import org.junit.jupiter.api.Test;

class RetryingClientCallTest {

  /** Records calls and enforces the same half-close rules as grpc's ClientCallImpl. */
  private static final class RecordingCall extends ClientCall<String, String> {
    final List<String> events = new ArrayList<>();
    private boolean halfClosed = false;

    @Override
    public void start(Listener<String> responseListener, Metadata headers) {
      events.add("start");
    }

    @Override
    public void request(int numMessages) {
      events.add("request:" + numMessages);
    }

    @Override
    public void cancel(@Nullable String message, @Nullable Throwable cause) {
      events.add("cancel");
    }

    @Override
    public void halfClose() {
      if (halfClosed) {
        throw new IllegalStateException("call already half-closed");
      }
      halfClosed = true;
      events.add("halfClose");
    }

    @Override
    public void sendMessage(String message) {
      if (halfClosed) {
        throw new IllegalStateException("call was half-closed");
      }
      events.add("sendMessage:" + message);
    }
  }

  private static final ClientCall.Listener<String> NOOP_LISTENER =
      new ClientCall.Listener<String>() {
        @Override
        public void onClose(Status status, Metadata trailers) {}
      };

  @Test
  public void retryBeforeCallerHalfClosesDoesNotHalfCloseTwice() {
    final RecordingCall first = new RecordingCall();
    final RecordingCall second = new RecordingCall();
    final RetryingClientCall<String, String> call = new RetryingClientCall<>(first);

    call.start(NOOP_LISTENER, new Metadata());
    call.request(2);
    call.sendMessage("hello");
    // The first attempt failed fast and the retry ran before the caller reached halfClose().
    call.retry(second);

    assertThatCode(call::halfClose).doesNotThrowAnyException();
    assertThat(second.events)
        .containsExactly("start", "request:2", "sendMessage:hello", "halfClose");
  }

  @Test
  public void retryBeforeCallerSendsMessageSendsItExactlyOnce() {
    final RecordingCall first = new RecordingCall();
    final RecordingCall second = new RecordingCall();
    final RetryingClientCall<String, String> call = new RetryingClientCall<>(first);

    call.start(NOOP_LISTENER, new Metadata());
    call.request(1);
    call.retry(second);
    call.sendMessage("hello");
    call.halfClose();

    assertThat(second.events)
        .containsExactly("start", "request:1", "sendMessage:hello", "halfClose");
  }

  @Test
  public void retryAfterCallerFinishesReplaysWholeCall() {
    final RecordingCall first = new RecordingCall();
    final RecordingCall second = new RecordingCall();
    final RetryingClientCall<String, String> call = new RetryingClientCall<>(first);

    call.start(NOOP_LISTENER, new Metadata());
    call.request(1);
    call.sendMessage("hello");
    call.halfClose();
    call.retry(second);

    assertThat(first.events)
        .containsExactly("start", "request:1", "sendMessage:hello", "halfClose");
    assertThat(second.events)
        .containsExactly("start", "request:1", "sendMessage:hello", "halfClose");
  }
}
