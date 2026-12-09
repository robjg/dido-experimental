package dido.elsewhere.ema.chain;

import com.refinitiv.ema.rdm.DataDictionary;

public interface LegacyChainConsumerConfig {

    LegacyChainConsumer forDictionary(DataDictionary dictionary);
}
