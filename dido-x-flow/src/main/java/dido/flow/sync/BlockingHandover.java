package dido.flow.sync;

import dido.data.*;
import dido.data.partial.PartialData;
import dido.data.schema.SchemaAware;
import dido.data.util.FieldValuesIn;
import dido.flow.KeyedDataConsumer;
import dido.flow.KeyedDataEvent;
import dido.flow.util.KeyedDataEvents;

import java.util.Objects;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingDeque;
import java.util.function.Consumer;

public class BlockingHandover<K> implements Handover<K>, SchemaAware {

    private final Runnable stop;

    private final DataFactoryProvider dataFactoryProvider;
    private final KeyedDataConsumer<K> forwarder;

    private volatile DidoTransform copy;

    private BlockingHandover(BlockingQueue<KeyedDataEvent<K>> queue,
                             Runnable stop,
                             DataFactoryProvider dataFactoryProvider) {
        this.stop = stop;
        this.forwarder = KeyedDataEvents.asKeyedDataConsumer(queue::add);
        this.dataFactoryProvider = dataFactoryProvider;
    }

    public static class Settings {

        private DataFactoryProvider dataFactoryProvider;

        public Settings dataFactoryProvider(DataFactoryProvider dataFactoryProvider) {
            this.dataFactoryProvider = dataFactoryProvider;
            return this;
        }

        public <K> BlockingHandover<K> to(KeyedDataConsumer<K> to) {

            BlockingQueue<KeyedDataEvent<K>> queue = new LinkedBlockingDeque<>();

            Consumer<KeyedDataEvent<K>> eventTo = KeyedDataEvents.fromKeyedDataConsumer(to);

            Thread t = new Thread(() -> {
                while (true) {
                    try {
                        eventTo.accept(queue.take());
                    } catch (InterruptedException e) {
                        return;
                    }
                }
            });
            t.start();

            return new BlockingHandover<>(queue, t::interrupt,
                    Objects.requireNonNullElseGet(this.dataFactoryProvider,
                            DataFactoryProvider::newInstance));
        }
    }

    @Override
    public void setSchema(DataSchema fromSchema) {

        DataFactory dataFactory = dataFactoryProvider.factoryFor(fromSchema);

        FromValues fromValues = FieldValuesIn.withDataFactory(dataFactory);

        this.copy = fromValues.toCopyFunction(fromSchema);

    }

    public static Settings with() {
        return new Settings();
    }


    public static <K> BlockingHandover<K> to(KeyedDataConsumer<K> to) {

        return with().to(to);
    }

    @Override
    public void onData(K key, DidoData data) {

        forwarder.onData(key, copy.apply(data));
    }

    @Override
    public void onPartial(K key, PartialData partial) {

        forwarder.onPartial(key, PartialData.of(copy.apply(partial.getData()), partial.getIndices()));
    }

    @Override
    public void onDelete(K key) {
        forwarder.onDelete(key);
    }

    @Override
    public void close() {
        stop.run();
    }
}
