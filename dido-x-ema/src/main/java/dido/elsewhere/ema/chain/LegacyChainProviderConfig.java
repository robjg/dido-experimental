package dido.elsewhere.ema.chain;

import com.refinitiv.ema.rdm.DataDictionary;

public interface LegacyChainProviderConfig {

    LegacyChainProvider forDictionary(DataDictionary dictionary);
}
