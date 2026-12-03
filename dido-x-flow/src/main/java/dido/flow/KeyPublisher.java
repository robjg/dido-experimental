package dido.flow;

import java.util.List;

public interface KeyPublisher<K> {

    default QuietlyCloseable subscribeKeys(KeyConsumer<? super K> keyConsumer) {
        return subscribeKeys(keyConsumer, SubscriptionOptions.of().all());
    }

    QuietlyCloseable subscribeKeys(KeyConsumer<? super K> keyConsumer, SubscriptionOptions options);

    static <K> KeyPublisher<K> ofList(List<? extends K> list) {
        //noinspection unchecked
        return of((K[]) list.toArray());
    }

    static <K> KeyPublisher<K> of(K... keys) {
        return (keyConsumer, options) -> {
            if (options.snapshot()) {
                for (K k : keys) {
                    keyConsumer.onKey(k);
                }
                keyConsumer.snapshotComplete();
            }
            return () -> {};
        };
    }
}
