package ch.admin.bit.jeap.messaging.transactionaloutbox.outbox;

import ch.admin.bit.jeap.messaging.kafka.contract.ContractsValidator;
import ch.admin.bit.jeap.messaging.kafka.contract.NoContractException;
import ch.admin.bit.jeap.messaging.kafka.properties.KafkaProperties;
import ch.admin.bit.jeap.messaging.model.MessageType;
import ch.admin.bit.jeap.messaging.transactionaloutbox.config.TransactionalOutboxConfigurationProperties;
import ch.admin.bit.jeap.messaging.transactionaloutbox.outbox.testsupport.StringMessage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.InOrder;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.test.context.junit.jupiter.SpringExtension;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import ch.admin.bit.jeap.messaging.transactionaloutbox.headers.OutboxMessageHeadersRepository;

import java.time.Duration;
import java.time.ZonedDateTime;
import java.util.List;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

@ExtendWith({SpringExtension.class, MockitoExtension.class})
class TransactionalOutboxTest {

    @Mock
    MessageSerializer serializer;
    @Mock
    DeferredMessageRepository deferredMessageRepository;
    @Mock
    FailedMessageRepository failedMessageRepository;
    @Mock
    AfterCommitMessageSender afterCommitMessageSender;
    @Mock
    ContractsValidator contractsValidator;
    @Mock
    OutboxTracing outboxTracing;
    @Mock
    DeferredMessage deferredMessage;
    @Mock
    AfterCommitMessageCallbackInvoker afterCommitMessageCallbackInvoker;

    OutboxMessageHeadersRepository headersRepository = mock(OutboxMessageHeadersRepository.class);
    TransactionalOutboxConfigurationProperties config = new TransactionalOutboxConfigurationProperties();

    TransactionalOutbox transactionalOutbox;

    @BeforeEach
    void setUp() {
        lenient().doReturn(true).when(deferredMessageRepository).isJoinedToTransaction();
        transactionalOutbox = new TransactionalOutbox(KafkaProperties.DEFAULT_CLUSTER, serializer,
                deferredMessageRepository, failedMessageRepository, afterCommitMessageSender,
                contractsValidator, Optional.empty(), outboxTracing, afterCommitMessageCallbackInvoker, headersRepository, config);
    }

    @Test
    void testSend_WhenContractValidationFails_ThenTransactionalOutboxExceptionThrown() {
        Mockito.doThrow(NoContractException.class).when(contractsValidator).ensurePublisherContract(any(MessageType.class), anyString());
        final StringMessage testMessage = StringMessage.from("test-message");

        assertThatThrownBy(() -> transactionalOutbox.sendMessage(testMessage, "topic")).isInstanceOf(TransactionalOutboxException.class);
        assertThatThrownBy(() -> transactionalOutbox.sendMessageScheduled(testMessage, "topic")).isInstanceOf(TransactionalOutboxException.class);
        assertThatThrownBy(() -> transactionalOutbox.sendMessage(testMessage, "key", "topic")).isInstanceOf(TransactionalOutboxException.class);
        assertThatThrownBy(() -> transactionalOutbox.sendMessageScheduled(testMessage, "key", "topic")).isInstanceOf(TransactionalOutboxException.class);
        verifyNoInteractions(afterCommitMessageCallbackInvoker);
    }

    @Test
    void testSend_WhenSentImmediately_ThenMessageRegisteredForOnSendCallbacksAfterTransactionCommit() {
        final StringMessage testMessage = StringMessage.from("test-message");
        doReturn(new byte[0]).when(serializer).serializeMessage(any(), any());
        doReturn(deferredMessage).when(deferredMessageRepository).save(any());

        transactionalOutbox.sendMessage(testMessage, "topic");

        InOrder inOrder = inOrder(deferredMessageRepository, afterCommitMessageCallbackInvoker);
        inOrder.verify(deferredMessageRepository).save(any());
        inOrder.verify(afterCommitMessageCallbackInvoker).invokeOnSendCallbacksAfterTransactionCommit(testMessage, "topic");
        verifyNoMoreInteractions(afterCommitMessageCallbackInvoker);
        verify(afterCommitMessageSender).sendImmediatelyAfterTransactionCommit(deferredMessage);
    }

    @Test
    void testSend_WhenSentScheduled_ThenMessageRegisteredForOnSendCallbacksAfterTransactionCommit() {
        final StringMessage testMessage = StringMessage.from("test-message");
        doReturn(new byte[0]).when(serializer).serializeMessage(any(), any());
        doReturn(deferredMessage).when(deferredMessageRepository).save(any());

        transactionalOutbox.sendMessageScheduled(testMessage, "topic");

        InOrder inOrder = inOrder(deferredMessageRepository, afterCommitMessageCallbackInvoker);
        inOrder.verify(deferredMessageRepository).save(any());
        inOrder.verify(afterCommitMessageCallbackInvoker).invokeOnSendCallbacksAfterTransactionCommit(testMessage, "topic");
        verifyNoMoreInteractions(afterCommitMessageCallbackInvoker);
        verifyNoInteractions(afterCommitMessageSender);
    }

    @Test
    void testSend_WhenSentImmediately_ThenSavedWithProvisionalScheduleAfterForTenMessages() {
        config.setMessageSendImmediatelyMaxBlockTime(Duration.ofSeconds(2));
        config.setMessageSendImmediatelyTimeout(Duration.ofSeconds(4));
        final Duration provisionalRelayDelay = Duration.ofSeconds(60);
        doReturn(new byte[0]).when(serializer).serializeMessage(any(), any());
        doReturn(deferredMessage).when(deferredMessageRepository).save(any());

        final ZonedDateTime beforeSend = ZonedDateTime.now();
        transactionalOutbox.sendMessage(StringMessage.from("test-message"), "topic");
        final ZonedDateTime afterSend = ZonedDateTime.now();

        assertThat(captureSavedMessage().getScheduleAfter())
                .isBetween(beforeSend.plus(provisionalRelayDelay), afterSend.plus(provisionalRelayDelay));
    }

    @Test
    void testSend_WhenSentScheduled_ThenSavedWithoutScheduleAfter() {
        doReturn(new byte[0]).when(serializer).serializeMessage(any(), any());
        doReturn(deferredMessage).when(deferredMessageRepository).save(any());

        transactionalOutbox.sendMessageScheduled(StringMessage.from("test-message"), "topic");

        assertThat(captureSavedMessage().getScheduleAfter()).isNull();
    }

    private DeferredMessage captureSavedMessage() {
        ArgumentCaptor<DeferredMessage> savedMessage = ArgumentCaptor.forClass(DeferredMessage.class);
        verify(deferredMessageRepository).save(savedMessage.capture());
        return savedMessage.getValue();
    }

    @Test
    void rejectsFrameworkManagedHeaders() {
        for (String name : List.of("jeap-sign", "jeap-cert", "jeap-sign-key", "traceparent", "tracestate", "b3", "X-B3-TraceId", "jeap_encrypted_value")) {
            var headers = new RecordHeaders().add(name, new byte[]{1});
            assertThatThrownBy(() -> transactionalOutbox.sendMessage(StringMessage.from("test"), null, "topic", headers))
                    .isInstanceOf(IllegalArgumentException.class).hasMessageContaining("managed by the framework");
        }
        verifyNoInteractions(deferredMessageRepository, serializer, afterCommitMessageSender, afterCommitMessageCallbackInvoker);
    }

    @Test
    void messageWithHeadersIsRejectedBeforeItIsSavedWithoutActiveTransaction() {
        var message = StringMessage.from("test");
        doReturn(false).when(deferredMessageRepository).isJoinedToTransaction();
        doReturn(new byte[0]).when(serializer).serializeMessage(any(), any());
        var headers = new RecordHeaders().add("custom", new byte[]{1});

        assertThatThrownBy(() -> transactionalOutbox.sendMessage(message, null, "topic", headers))
                .isInstanceOf(TransactionalOutboxException.class).hasMessageContaining("has not been stored in the outbox");

        verify(deferredMessageRepository, never()).save(any());
        verifyNoInteractions(headersRepository, afterCommitMessageSender, afterCommitMessageCallbackInvoker);
    }

    @Test
    void encryptedMessageIsRejectedBeforeItIsSavedWithoutActiveTransaction() {
        var message = StringMessage.from("test");
        doReturn(false).when(deferredMessageRepository).isJoinedToTransaction();
        doReturn(true).when(serializer).isEncryptionRequired(message);
        doAnswer(invocation -> {
            invocation.<Headers>getArgument(2).add("jeap_encrypted_value", new byte[]{1});
            return new byte[]{1};
        }).when(serializer).serializeMessage(eq(message), eq("topic"), any(Headers.class));

        assertThatThrownBy(() -> transactionalOutbox.sendMessage(message, "topic"))
                .isInstanceOf(TransactionalOutboxException.class).hasMessageContaining("has not been stored in the outbox");

        verify(deferredMessageRepository, never()).save(any());
        verifyNoInteractions(headersRepository, afterCommitMessageSender, afterCommitMessageCallbackInvoker);
    }

    @Test
    void emptyHeadersAreNotStored() {
        var message = StringMessage.from("test");
        doReturn(new byte[0]).when(serializer).serializeMessage(any(), any());
        doReturn(deferredMessage).when(deferredMessageRepository).save(any());

        transactionalOutbox.sendMessage(message, null, "topic", new RecordHeaders());

        verify(deferredMessageRepository).save(any());
        verify(afterCommitMessageSender).sendImmediatelyAfterTransactionCommit(deferredMessage);
    }

    @Test
    void encryptedMessageIsSerializedWithHeadersAndTheHeadersAreStored() {
        var message = StringMessage.from("test");
        byte[] ciphertext = {1, 2, 3};
        byte[] keyBytes = {4};
        doReturn(true).when(serializer).isEncryptionRequired(message);
        doAnswer(invocation -> {
            invocation.<Headers>getArgument(2).add("jeap-sign", new byte[]{9}).add("jeap_encrypted_value", new byte[]{1});
            return ciphertext;
        }).when(serializer).serializeMessage(eq(message), eq("topic"), any(Headers.class));
        doAnswer(invocation -> {
            invocation.<Headers>getArgument(2).add("jeap-sign-key", new byte[]{8});
            return keyBytes;
        }).when(serializer).serializeKey(eq("key"), eq("topic"), any(Headers.class));
        doReturn(deferredMessage).when(deferredMessageRepository).save(any());
        doReturn(42L).when(deferredMessage).getId();

        transactionalOutbox.sendMessage(message, "key", "topic", new RecordHeaders().add("custom", new byte[]{7}));

        var saved = org.mockito.ArgumentCaptor.forClass(DeferredMessage.class);
        verify(deferredMessageRepository).save(saved.capture());
        assertThat(saved.getValue().getMessage()).containsExactly(ciphertext);
        assertThat(saved.getValue().getKey()).containsExactly(keyBytes);
        @SuppressWarnings("unchecked")
        var headers = org.mockito.ArgumentCaptor.forClass(List.class);
        verify(headersRepository).saveHeaders(eq(42L), headers.capture());
        assertThat(((List<Header>) headers.getValue()).stream().map(Header::key))
                .containsExactly("jeap-sign", "jeap_encrypted_value", "jeap-sign-key", "custom");
        verify(serializer, never()).serializeMessage(message, "topic");
    }

    @Test
    void encryptedMessageWithoutKeyStoresOnlyTheValueHeaders() {
        var message = StringMessage.from("test");
        doReturn(true).when(serializer).isEncryptionRequired(message);
        doAnswer(invocation -> {
            invocation.<Headers>getArgument(2).add("jeap_encrypted_value", new byte[]{1});
            return new byte[]{1};
        }).when(serializer).serializeMessage(eq(message), eq("topic"), any(Headers.class));
        doReturn(deferredMessage).when(deferredMessageRepository).save(any());
        doReturn(7L).when(deferredMessage).getId();

        transactionalOutbox.sendMessage(message, "topic");

        @SuppressWarnings("unchecked")
        var headers = org.mockito.ArgumentCaptor.forClass(List.class);
        verify(headersRepository).saveHeaders(eq(7L), headers.capture());
        assertThat(((List<Header>) headers.getValue()).stream().map(Header::key)).containsExactly("jeap_encrypted_value");
        verify(serializer, never()).serializeKey(any(), any(), any());
        verify(serializer, never()).serializeKey(any(), any());
    }

    @Test
    void unencryptedMessageIsSerializedWithoutHeadersAndNothingIsStoredInTheHeaderRepository() {
        var message = StringMessage.from("test");
        doReturn(new byte[]{1}).when(serializer).serializeMessage(message, "topic");
        doReturn(new byte[]{2}).when(serializer).serializeKey("key", "topic");
        doReturn(deferredMessage).when(deferredMessageRepository).save(any());

        transactionalOutbox.sendMessage(message, "key", "topic");

        verify(serializer, never()).serializeMessage(any(), any(), any());
        verify(serializer, never()).serializeKey(any(), any(), any());
        verifyNoInteractions(headersRepository);
    }

    @Test
    void encryptedMessageSerializationFailureStoresNothing() {
        var message = StringMessage.from("test");
        doReturn(true).when(serializer).isEncryptionRequired(message);
        doThrow(new IllegalStateException("encryption failed")).when(serializer).serializeMessage(eq(message), eq("topic"), any(Headers.class));

        assertThatThrownBy(() -> transactionalOutbox.sendMessage(message, "topic")).isInstanceOf(IllegalStateException.class);

        verifyNoInteractions(deferredMessageRepository, headersRepository, afterCommitMessageSender);
    }

    @Test
    void encryptedMessageWithoutEncryptionMarkerFromTheSerializerIsNotStored() {
        var message = StringMessage.from("test");
        doReturn(true).when(serializer).isEncryptionRequired(message);
        doReturn(new byte[]{1}).when(serializer).serializeMessage(eq(message), eq("topic"), any(Headers.class));

        assertThatThrownBy(() -> transactionalOutbox.sendMessage(message, "topic"))
                .isInstanceOf(TransactionalOutboxException.class)
                .hasMessageContaining("jeap_encrypted_value");

        verifyNoInteractions(deferredMessageRepository, headersRepository, afterCommitMessageSender);
    }
}
