package dido.elsewhere.ema.chain;

import com.refinitiv.ema.access.EmaFactory;
import com.refinitiv.ema.access.FieldList;
import com.refinitiv.ema.rdm.DataDictionary;
import dido.elsewhere.ema.DidoEmaTestUtil;
import dido.flow.KeyConsumer;
import dido.flow.QuietlyCloseable;
import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsInAnyOrder;

class LegacyChainIndexTest {

    @Test
    void addAndSend() {

        String fieldDictionary = Objects.requireNonNull(
                getClass().getResource("/dictionary/RDMFieldDictionary")).getFile();
        String enumTypeDictionary = Objects.requireNonNull(
                getClass().getResource("/dictionary/enumtype.def")).getFile();

        DataDictionary dictionary = EmaFactory.createDataDictionary();
        dictionary.loadFieldDictionary(fieldDictionary);
        dictionary.loadEnumTypeDictionary(enumTypeDictionary);

        LegacyChainProvider legacyChainProvider = LegacyChainIndexProvider.with()
                .symbolsPerRecord(2)
                .forDictionary(dictionary);

        legacyChainProvider.onKey("APPLE");
        legacyChainProvider.onKey("PEAR");
        legacyChainProvider.onKey("ORANGE");


        LegacyChainConsumer chainConsumer = LegacyChainIndexConsumer
                .forDictionary(dictionary);
        AtomicReference<Consumer<String>> consumerRef = new AtomicReference<>();

        Function<String, FieldList> loadedFieldList =
                chainName -> {
                    FieldList fieldList = EmaFactory.createFieldList();
                    legacyChainProvider.chainFor(chainName, fieldList,
                            callback -> {
                        callback.accept(fieldList);
                                FieldList copy = DidoEmaTestUtil.loadedFieldList(fieldList, dictionary);
                        chainConsumer.onChain(chainName, copy, consumerRef.get());
                            });
                    return DidoEmaTestUtil.loadedFieldList(fieldList, dictionary);
                };

        Set<String> results = new HashSet<>();

        try (QuietlyCloseable closeable = chainConsumer.subscribeKeys(new KeyConsumer<String>() {
            @Override
            public void onKey(String key) {
                results.add(key);
            }

            @Override
            public void onDelete(String key) {
                results.remove(key);
            }
        })) {

            Consumer<String> consumer = chainName ->
                    chainConsumer.onChain(chainName, loadedFieldList.apply(chainName),
                    consumerRef.get());
            consumerRef.set(consumer);

            consumer.accept(chainConsumer.rootChainName());

            assertThat(results, containsInAnyOrder("APPLE", "PEAR", "ORANGE"));

            legacyChainProvider.onDelete("PEAR");

            assertThat(results, containsInAnyOrder("APPLE", "ORANGE"));
        }



    }
}