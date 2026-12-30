package dido.table.beans;

import dido.data.DataSchema;
import dido.data.DidoData;
import dido.data.partial.PartialData;
import dido.data.schema.SchemaAware;
import dido.flow.DidoSubscription;
import dido.flow.KeyedDataConsumer;
import dido.flow.KeyedDataEvent;
import dido.flow.util.KeyUtil;
import dido.table.internal.DataTableBasic;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 *
 * @param <K>
 */
public class BasicTableService<K extends Comparable<K>>
        implements KeyedDataConsumer<K>, Consumer<Object>, SchemaAware {

    private static final Logger logger = LoggerFactory.getLogger(BasicTableService.class);

    private String name;

    private DataTableBasic<K> table;

    private Function<? super DidoData, ? extends K> keyExtractor;

    private DataSchema schema;

    private Consumer<? super DidoData> to;

    private final Queue<Runnable> closeTasks =  new ConcurrentLinkedQueue<>();

    private KeyedDataConsumer<? super K> dataTo;

    @Override
    public void setSchema(DataSchema schema) {
        initialise(schema);
        this.schema = table.getSchema();
    }

    public DataSchema getSchema() {
        return schema;
    }

    protected void initialise(DataSchema schema) {

        logger.info("Initialising Table Service with schema: {}", schema);

        table = DataTableBasic.forSchema(schema);

        if (keyExtractor == null) {
            keyExtractor = KeyUtil.fromFirstField(schema);
        }

        if (to != null) {

            DidoSubscription subscription = table.subscribeKeyedData(new KeyedDataConsumer<>() {
                @Override
                public void onData(K key, DidoData data) {
                    to.accept(data);
                }

                @Override
                public void onPartial(K key, PartialData partial) {
                    to.accept(partial.getData());
                }

                @Override
                public void onDelete(K key) {
                }
            });
            closeTasks.add(subscription::close);

            if (to instanceof SchemaAware schemaAware) {
                schemaAware.setSchema(subscription.getSchema());
            }
        }

        if (dataTo != null) {

            DidoSubscription subscription = table.subscribeKeyedData(dataTo);
            closeTasks.add(subscription::close);

            if (dataTo instanceof SchemaAware schemaAware) {
                schemaAware.setSchema(subscription.getSchema());
            }
        }
    }


    public void start() {
        // Everything happens when schema set.
        if (schema == null) {
            logger.info("Wait for a schema.");
        }
    }

    public void stop() {
        while (closeTasks.isEmpty()) {
            closeTasks.remove().run();
        }
        // Table won't be destroyed until reset.
    }

    public void reset() {

        table = null;
        schema = null;
    }

    @Override
    public void accept(Object o) {

        if (o instanceof DidoData data) {
            if (keyExtractor == null) {
                initialise(data.getSchema());
            }
            onData(keyExtractor.apply(data), data);
        }
        else if (o instanceof KeyedDataEvent<?>) {

            @SuppressWarnings("unchecked")
            KeyedDataEvent<K> event = (KeyedDataEvent<K>) o;
            switch  (event) {
                case KeyedDataEvent.Complete<K> complete ->
                        onData(complete.getKey(), complete.getData());
                case KeyedDataEvent.Partial<K> partial ->
                        onPartial(partial.getKey(), partial.getPartial());
                case KeyedDataEvent.Delete<K> complete ->
                        onDelete(complete.getKey());
            }
        }
        else {
            throw new IllegalArgumentException("Unsupported data type: " + o.getClass().getName());
        }
    }

    @Override
    public void onData(K key, DidoData data) {
        if (table == null) {
            initialise(data.getSchema());
        }
        table.onData(key, data);
    }

    @Override
    public void onPartial(K key, PartialData partial) {
        if (table == null) {
            throw new IllegalStateException("Table not initialized");
        }

        table.onPartial(key, partial);
    }

    @Override
    public void onDelete(K key) {
        if (table == null) {
            throw new IllegalStateException("Table not initialized");
        }

        table.onDelete(key);
    }

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public DataTableBasic<K> getTable() {
        return table;
    }


    public Function<? super DidoData, ? extends K> getKeyExtractor() {
        return keyExtractor;
    }

    public void setKeyExtractor(Function<? super DidoData, ? extends K> keyExtractor) {
        this.keyExtractor = keyExtractor;
    }

    public Consumer<? super DidoData> getTo() {
        return to;
    }

    public void setTo(Consumer<? super DidoData> to) {
        this.to = to;
    }

    public KeyedDataConsumer<? super K> getDataTo() {
        return dataTo;
    }

    public void setDataTo(KeyedDataConsumer<? super K> dataTo) {
        this.dataTo = dataTo;
    }

    @Override
    public String toString() {
        return name == null ? "BasicTableService" : name;
    }
}
