package dido.elsewhere.ema.chain;

import com.refinitiv.ema.access.FieldList;
import dido.flow.KeyConsumer;

import java.util.function.Consumer;

/**
 * Provides a chain of symbols and key updates.
 */
public interface LegacyChainProvider extends KeyConsumer<String> {

    boolean containsChain(String chainName);

    void chainFor(String chainName,
                     FieldList fieldList,
                     Consumer<Consumer<FieldList>> updateConsumer);

}
