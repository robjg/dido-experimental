package dido.flow.sync;

import dido.data.DidoData;
import dido.data.partial.PartialData;
import dido.flow.KeyedDataConsumer;
import dido.flow.KeyedDataEvent;
import dido.flow.util.KeyedDataEvents;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingDeque;
import java.util.function.Consumer;

public class BlockingHandover<K> implements Handover<K> {

    private final Runnable stop;

    private final KeyedDataConsumer<K> forwarder;

    public BlockingHandover(BlockingQueue<KeyedDataEvent<K>> queue, Runnable stop) {
        this.stop = stop;
        forwarder = KeyedDataEvents.asKeyedDataConsumer(queue::add);
    }


    public static <K> Handover<K> to(KeyedDataConsumer<K> to) {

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

        return new BlockingHandover<>(queue, t::interrupt);
    }


    @Override
    public void onData(K key, DidoData data) {

        forwarder.onData(key, DidoData.copy(data));
    }

    @Override
    public void onPartial(K key, PartialData partial) {

        forwarder.onPartial(key, PartialData.copy(partial));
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
