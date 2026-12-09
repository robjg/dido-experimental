package dido.elsewhere.ema.beans;

import dido.elsewhere.ema.chain.LegacyChainConsumerConfig;
import dido.elsewhere.ema.chain.LegacyChainIndexConsumer;

import java.util.function.Supplier;

public class IndexConsumerConfigSupplier extends IndexProviderBeanBase
    implements Supplier<LegacyChainConsumerConfig> {

    @Override
    public LegacyChainConsumerConfig get() {

        return LegacyChainIndexConsumer.with()
                .firstIndex(getFirstIndex())
                .chainNameFormat(getChainNameFormat())
                .firstLink(getFirstLink())
                .prevLrName(getPrevLrName())
                .nextLrName(getNextLrName())
                .linkFieldFormat(getLinkFieldFormat())
                .refCountName(getRefCountName());
    }
}
