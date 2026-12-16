package dido.elsewhere.ema;

import dido.data.DataSchema;
import dido.data.DidoData;
import dido.data.FromValues;
import dido.data.immutable.NonBoxedDataFactoryProvider;
import dido.data.partial.PartialData;
import dido.flow.KeyPublisher;
import dido.flow.KeyedDataEvent;
import dido.flow.QuietlyCloseable;
import dido.flow.sync.BlockingHandover;
import dido.flow.sync.Handover;
import dido.table.internal.ConcurrentTableBasic;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Path;
import java.util.LinkedList;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.equalTo;

public class DidoIProviderConsumerTest {

    private static final Logger logger = LoggerFactory.getLogger(DidoIProviderConsumerTest.class);

    public static final DataSchema SCHEMA = DataSchema.builder()
            .addNamed("BID", double.class)
            .addNamed("ASK", double.class)
            .addNamed("BIDSIZE", int.class)
            .addNamed("ASKSIZE", int.class)
            .build();

    Path providerConfigPath = Path.of("src/test/resources/config/EmaConfigIProvider.xml");
    Path consumerConfigPath = Path.of("src/test/resources/config/EmaConfigConsumer.xml");
    Path fieldDictionaryPath = Path.of("src/test/resources/dictionary/RDMTinyDictionary");
    Path enumTypeDictionaryPath = Path.of("src/test/resources/dictionary/enumtype.def");


    @Test
    void provideAndConsume() throws Exception {

        BlockingQueue<KeyedDataEvent<String>> queue = new LinkedBlockingQueue<>();

        ConcurrentTableBasic<String> table = ConcurrentTableBasic
                .create(SCHEMA, new NonBoxedDataFactoryProvider());

        FromValues fromValues = DidoData.withSchema(SCHEMA);

        DidoData d1 = fromValues.of(99.9, 100.1, 80, 90);
        DidoData d2 = fromValues.of(104.9, 105.1, 30, 20);
        DidoData d3 = fromValues.of(79.9, 80.1, 110, 100);

        PartialData p1 = PartialData.of(fromValues.asBuilder()
                .withDouble("BID", 99.8).build(), 1);
        PartialData p2 = PartialData.of(fromValues.asBuilder()
                .withDouble("ASK", 105.2).build(), 2);


        KeyedDataEvent<String> e1 = KeyedDataEvent.complete("IBM.N", d1);
        KeyedDataEvent<String> e2 = KeyedDataEvent.complete("APPL.OQ", d2);
        KeyedDataEvent<String> e3 = KeyedDataEvent.complete("MSFT.OQ", d3);

        KeyedDataEvent<String> e4 = KeyedDataEvent.partial("IBM.N", p1);
        KeyedDataEvent<String> e5 = KeyedDataEvent.partial("APPL.OQ", p2);


        Queue<KeyedDataEvent<String>> expected = new LinkedList<>(List.of(e1, e2, e3, e4, e5));

        int port = freePort();

        CountDownLatch latch1 = new CountDownLatch(1);

        try (AutoCloseable providerClose = DidoOmmIProvider.with()
                .configPath(providerConfigPath)
                .fieldDictionaryPath(fieldDictionaryPath)
                .enumTypeDictionaryPath(enumTypeDictionaryPath)
                .port(port)
                .from(table);

             DidoOmmConsumerConnection consumerConnection = DidoOmmConsumerConnection.with()
                     .host("localhost:" + port)
                     .configPath(consumerConfigPath)
                     .started(latch1::countDown)
                     .start();

             Handover<String> handover = BlockingHandover.to(KeyedDataEvent.asKeyedDataConsumer(queue::add))

        ) {
            latch1.await();

            CountDownLatch latch2 = new CountDownLatch(1);

            DidoOmmConsumerClient marketPriceClient = MarketPriceClient.with()
                    .serviceName("DIRECT_FEED")
                    .schema(SCHEMA)
                    .keyPublisher(table)
                    .started(latch2::countDown)
                    .to(handover);

            try (QuietlyCloseable clientClose = consumerConnection.register(marketPriceClient)) {

                latch2.await();

                logger.info("** Started Test");

                List.of(e1, e2, e3)
                        .forEach(KeyedDataEvent.fromKeyedDataConsumer(table));

                logger.info("** Table Populated");

                for (int i = 0; i < 3; i++) {

                    KeyedDataEvent<String> event = queue.poll(20, TimeUnit.SECONDS);

                    System.out.println(event);

                    assertThat(event, equalTo(expected.remove()));
                }

                List.of(e4, e5)
                        .forEach(KeyedDataEvent.fromKeyedDataConsumer(table));

                logger.info("** Events sent");

                for (int i = 0; i < 2; i++) {

                    KeyedDataEvent<String> event = queue.poll(5, TimeUnit.SECONDS);

                    System.out.println(event);

                    assertThat(event, equalTo(expected.remove()));
                }
            }
        }

    }

    @Test
    void handleDelete() throws Exception {

        BlockingQueue<KeyedDataEvent<String>> queue = new LinkedBlockingQueue<>();

        ConcurrentTableBasic<String> table = ConcurrentTableBasic
                .create(SCHEMA, new NonBoxedDataFactoryProvider());

        FromValues fromValues = DidoData.withSchema(SCHEMA);

        DidoData d1 = fromValues.of(99.9, 100.1, 80, 90);
        DidoData d2 = fromValues.of(104.9, 105.1, 30, 20);
        DidoData d3 = fromValues.of(79.9, 80.1, 110, 100);

        KeyedDataEvent<String> e1 = KeyedDataEvent.complete("IBM.N", d1);
        KeyedDataEvent<String> e2 = KeyedDataEvent.complete("APPL.OQ", d2);
        KeyedDataEvent<String> e3 = KeyedDataEvent.complete("MSFT.OQ", d3);

        KeyedDataEvent<String> e4 = KeyedDataEvent.delete("IBM.N");
        KeyedDataEvent<String> e5 = KeyedDataEvent.delete("APPL.OQ");


        Queue<KeyedDataEvent<String>> expected = new LinkedList<>(List.of(e1, e2, e3, e4, e5));

        int port = freePort();

        CountDownLatch latch1 = new CountDownLatch(1);

        try (AutoCloseable providerClose = DidoOmmIProvider.with()
                .configPath(providerConfigPath)
                .fieldDictionaryPath(fieldDictionaryPath)
                .enumTypeDictionaryPath(enumTypeDictionaryPath)
                .port(port)
                .from(table);

             DidoOmmConsumerConnection consumerConnection = DidoOmmConsumerConnection.with()
                     .host("localhost:" + port)
                     .configPath(consumerConfigPath)
                     .started(latch1::countDown)
                     .start();

             Handover<String> handover = BlockingHandover.to(KeyedDataEvent.asKeyedDataConsumer(queue::add))
        ) {
            latch1.await();

            CountDownLatch latch2 = new CountDownLatch(1);

            DidoOmmConsumerClient marketPriceClient = MarketPriceClient.with()
                    .serviceName("DIRECT_FEED")
                    .schema(SCHEMA)
                    .keyPublisher(KeyPublisher.of("IBM.N", "APPL.OQ", "MSFT.OQ"))
                    .started(latch2::countDown)
                    .to(handover);

            try (QuietlyCloseable clientClose = consumerConnection.register(marketPriceClient)) {

                logger.info("** Started Delete Test");

                List.of(e1, e2, e3)
                        .forEach(KeyedDataEvent.fromKeyedDataConsumer(table));

                logger.info("** Delete, Table Populated");

                latch2.await();

                for (int i = 0; i < 3; i++) {

                    KeyedDataEvent<String> event = queue.poll(20, TimeUnit.SECONDS);

                    logger.info("Client Event before deletes: {}", event);

                    assertThat(event, equalTo(expected.remove()));
                }

                List.of(e4, e5)
                        .forEach(KeyedDataEvent.fromKeyedDataConsumer(table));

                logger.info("** Delete Events sent");

                for (int i = 0; i < 2; i++) {

                    KeyedDataEvent<String> event = queue.poll(20, TimeUnit.SECONDS);

                    logger.info("Client Event after deletes: {}", event);

                    assertThat(event, equalTo(expected.remove()));
                }
            }
        }
    }

    int freePort() throws IOException {
        try (
                ServerSocket socket = new ServerSocket(0);
        ) {
            return socket.getLocalPort();
        }
    }


}

