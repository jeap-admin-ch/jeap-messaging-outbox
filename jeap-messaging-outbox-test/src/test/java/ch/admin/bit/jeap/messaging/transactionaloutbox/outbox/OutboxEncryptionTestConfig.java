package ch.admin.bit.jeap.messaging.transactionaloutbox.outbox;

import ch.admin.bit.jeap.crypto.api.CryptoServiceProvider;
import ch.admin.bit.jeap.crypto.api.KeyId;
import ch.admin.bit.jeap.crypto.api.KeyIdCryptoService;
import ch.admin.bit.jeap.messaging.contract.v2.Contract;
import ch.admin.bit.jeap.messaging.kafka.contract.ContractsProvider;
import org.springframework.context.annotation.Bean;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Set;

/**
 * Declares the test event as an encrypted message type (producer contract with an encryption key id) and provides a
 * test crypto service for the key.
 * <p>
 * Deliberately not annotated as a configuration: the outbox library component-scans its package, which would pull an annotated
 * class into every integration test of this module. The encryption tests name it in
 * {@code @SpringBootTest(classes = {TestApp.class, OutboxEncryptionTestConfig.class})}, so its beans are registered before the
 * conditions of the auto-configurations are evaluated.
 */
class OutboxEncryptionTestConfig {

    static final byte[] CIPHERTEXT_PREFIX = "ENC:".getBytes(StandardCharsets.UTF_8);

    @Bean
    ContractsProvider contractsProvider() {
        return () -> List.of(Contract.builder()
                .role("producer")
                .messageTypeName("TestEvent")
                .encryptionKeyId("test-key")
                .build());
    }

    @Bean
    KeyIdCryptoService keyIdCryptoService() {
        return new PrefixKeyIdCryptoService();
    }

    @Bean
    CryptoServiceProvider cryptoServiceProvider(KeyIdCryptoService keyIdCryptoService) {
        return new CryptoServiceProvider(List.of(keyIdCryptoService));
    }

    /**
     * Obfuscates the plaintext with a prefix and XOR instead of really encrypting it, which is enough to tell the
     * plaintext from the ciphertext.
     */
    static class PrefixKeyIdCryptoService implements KeyIdCryptoService {

        /** Lets the encryption fail, e.g. like a key without permission. Reset it after the test. */
        static volatile boolean failEncryption = false;

        @Override
        public byte[] encrypt(byte[] plaintext, KeyId keyId) {
            if (failEncryption) {
                throw new IllegalStateException("Simulated failure: no permission on the key");
            }
            byte[] result = new byte[CIPHERTEXT_PREFIX.length + plaintext.length];
            System.arraycopy(CIPHERTEXT_PREFIX, 0, result, 0, CIPHERTEXT_PREFIX.length);
            for (int i = 0; i < plaintext.length; i++) {
                result[CIPHERTEXT_PREFIX.length + i] = (byte) (plaintext[i] ^ 0x5A);
            }
            return result;
        }

        @Override
        public byte[] decrypt(byte[] ciphertext) {
            byte[] result = Arrays.copyOfRange(ciphertext, CIPHERTEXT_PREFIX.length, ciphertext.length);
            for (int i = 0; i < result.length; i++) {
                result[i] ^= 0x5A;
            }
            return result;
        }

        @Override
        public Set<KeyId> configuredKeyIds() {
            return Set.of(KeyId.of("test-key"));
        }

        @Override
        public boolean canDecrypt(byte[] ciphertext) {
            return ciphertext.length >= CIPHERTEXT_PREFIX.length &&
                   Arrays.equals(CIPHERTEXT_PREFIX, Arrays.copyOf(ciphertext, CIPHERTEXT_PREFIX.length));
        }
    }
}
