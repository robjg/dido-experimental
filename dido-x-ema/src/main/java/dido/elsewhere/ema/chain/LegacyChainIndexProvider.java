package dido.elsewhere.ema.chain;

import com.refinitiv.ema.access.EmaFactory;
import com.refinitiv.ema.access.FieldEntry;
import com.refinitiv.ema.access.FieldList;
import com.refinitiv.ema.rdm.DataDictionary;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;


public class LegacyChainIndexProvider
        implements LegacyChainProvider {

    private static final Logger logger = LoggerFactory.getLogger(LegacyChainIndexProvider.class);

    private final LegacyChainIndex helper;

    private final FieldReady prevLrField;

    private final FieldReady nextLrField;

    private final FieldReady refCountField;

    private final int symbolsPerRecord;

    private final List<FieldReady> fieldEntries;

    private final Map<String, ChainRecord> chainRecordsByChain = new HashMap<>();

    private final Map<String, ChainRecord> chainRecordsBySymbol = new HashMap<>();

    private ChainRecord currentChain;

    private int lastIndex;

    private LegacyChainIndexProvider(LegacyChainIndex helper,
                                     FieldReady prevLrField,
                                     FieldReady nextLrField,
                                     FieldReady refCountField,
                                     int symbolsPerRecord,
                                     List<FieldReady> fieldEntries
    ) {
        this.helper = helper;
        this.prevLrField = prevLrField;
        this.nextLrField = nextLrField;
        this.refCountField = refCountField;
        this.symbolsPerRecord = symbolsPerRecord;
        this.fieldEntries = fieldEntries;
        this.lastIndex = helper.firstIndex();
    }

    public static class Settings extends LegacyChainIndex.Settings<Settings>
            implements LegacyChainProviderConfig {

        private int symbolsPerRecord;

        @Override
        Settings self() {
            return this;
        }

        public Settings symbolsPerRecord(int symbolsPerRecord) {
            this.symbolsPerRecord = symbolsPerRecord;
            return self();
        }

        @Override
        public LegacyChainIndexProvider forDictionary(DataDictionary dictionary) {

            LegacyChainIndex helper = LegacyChainIndex.helper(this, dictionary);

            int symbolsPerRecord = this.symbolsPerRecord == 0 ?
                    14 : this.symbolsPerRecord;

            List<FieldReady> fieldEntries = new ArrayList<>();

            for (int i = helper.firstLink(); i <= symbolsPerRecord; i++) {

                fieldEntries.add(fieldReady(helper.linkFieldFid(i)));
            }

            return new LegacyChainIndexProvider(helper,
                    fieldReady(helper.prevLinkFid()),
                    fieldReady(helper.nextLinkFid()),
                    fieldReady(helper.refCountFid()),
                    symbolsPerRecord,
                    fieldEntries);
        }
    }

    public static Settings with() {
        return new Settings();
    }

    public static LegacyChainProvider forDictionary(DataDictionary dictionary) {
        return with().forDictionary(dictionary);
    }

    @Override
    public void onKey(String key) {

        if (this.currentChain == null) {
            currentChain = new ChainRecord(helper.indexChainName(lastIndex++), null);
            logger.debug("Created first chain {}", currentChain.chainName);
        } else if (currentChain.size() == symbolsPerRecord) {
            String nextName = helper.indexChainName(lastIndex++);
            currentChain.setNextLr(nextName);
            currentChain = new ChainRecord(nextName, currentChain.chainName);
            logger.debug("Created new chain {}", currentChain.chainName);
        }
        chainRecordsBySymbol.put(key, currentChain);
        currentChain.addSymbol(key);
    }

    @Override
    public void onDelete(String key) {
        ChainRecord chainRecord = chainRecordsBySymbol.get(key);
        if (chainRecord == null) {
            return;
        }
        chainRecord.removeSymbol(key);
    }

    @Override
    public boolean containsChain(String chainName) {
        return chainRecordsByChain.containsKey(chainName);
    }

    @Override
    public void chainFor(String chainName, FieldList fieldList,
                         Consumer<Consumer<FieldList>> updateConsumer) {
        ChainRecord chainRecord = chainRecordsByChain.get(chainName);
        chainRecord.updateConsumer = updateConsumer;
        chainRecord.toFieldList(fieldList);
    }

    class ChainRecord {

        private final String chainName;

        private final String prevLr;

        private String nextLr;

        private final Map<String, FieldReady> symbolToFid = new HashMap<>();

        private int nextN = 0;

        private Consumer<Consumer<FieldList>> updateConsumer;

        ChainRecord(String chainName, String prevLr) {
            this.chainName = chainName;
            this.prevLr = prevLr;
            chainRecordsByChain.put(chainName, this);
        }

        void addSymbol(String symbol) {
            symbolToFid.put(symbol, fieldEntries.get(nextN++));
            if (updateConsumer != null) {
                updateConsumer.accept(
                        this::toFieldList
                );
            }
        }

        void removeSymbol(String symbol) {
            symbolToFid.remove(symbol);
            if (updateConsumer != null) {
                updateConsumer.accept(
                        this::toFieldList
                );
            }
        }

        void setNextLr(String nextLr) {
            this.nextLr = nextLr;
            if (updateConsumer != null) {
                updateConsumer.accept(
                        this::toFieldList
                );
            }
        }

        void toFieldList(FieldList fieldList) {

            fieldList.clear();
            if (prevLr != null) {
                fieldList.add(prevLrField.ascii(prevLr));
            }
            if (nextLr != null) {
                fieldList.add(nextLrField.ascii(nextLr));
            }

            for (Map.Entry<String, FieldReady> entry : symbolToFid.entrySet()) {

                fieldList.add(entry.getValue().ascii(entry.getKey()));
            }
            fieldList.add(refCountField.integer(symbolToFid.size()));
        }

        int size() {
            return symbolToFid.size();
        }
    }

    /**
     * Wraps a Fid and FieldEntry ready to be populated and sent
     */
    record FieldReady(int fid, FieldEntry fieldEntry) {

        FieldEntry ascii(String ascii) {
            return fieldEntry.ascii(fid, ascii);
        }

        FieldEntry integer(int i) {
            return fieldEntry.intValue(fid, i);
        }
    }

    static FieldReady fieldReady(int fid) {

        return new FieldReady(fid, EmaFactory.createFieldEntry());
    }
}
