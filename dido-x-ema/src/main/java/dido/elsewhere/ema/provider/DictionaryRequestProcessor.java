package dido.elsewhere.ema.provider;

import com.refinitiv.ema.access.*;
import com.refinitiv.ema.rdm.DataDictionary;
import com.refinitiv.ema.rdm.EmaRdm;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashSet;
import java.util.Set;

public class DictionaryRequestProcessor {

    private static final Logger logger = LoggerFactory.getLogger(DictionaryRequestProcessor.class);

    public static final int FRAGMENTATION_SIZE = 96000;

    private final DataDictionary dataDictionary;

    private final RefreshMsg refreshMsg;

    private final Set<Long> handles = new HashSet<>();

    public DictionaryRequestProcessor(DataDictionary dataDictionary, RefreshMsg refreshMsg) {
        this.dataDictionary = dataDictionary;
        this.refreshMsg = refreshMsg;
    }

    public void processRequest(ReqMsg reqMsg, OmmProviderEvent event) {

        long handle = event.handle();

        logger.info("Processing Dictionary Request, handle {}", handle);

        Series series = EmaFactory.createSeries();

        boolean done = false;
        refreshMsg.clear().clearCache(true);

        int currentValue;

        if (reqMsg.name().equals("RWFFld")) {
            currentValue = dataDictionary.minFid();

            while (!done) {
                currentValue = dataDictionary.encodeFieldDictionary(
                        series, currentValue, reqMsg.filter(), FRAGMENTATION_SIZE);

                done = currentValue == dataDictionary.maxFid();

                event.provider().submit(refreshMsg.name(reqMsg.name())
                        .serviceName(reqMsg.serviceName())
                        .domainType(EmaRdm.MMT_DICTIONARY)
                        .filter(reqMsg.filter())
                        .payload(series)
                        .complete(done).
                        solicited(true), handle);

                refreshMsg.clear();
            }
        } else if (reqMsg.name().equals("RWFEnum")) {
            currentValue = 0;

            while (!done) {
                currentValue = dataDictionary.encodeEnumTypeDictionary(
                        series, currentValue, reqMsg.filter(), FRAGMENTATION_SIZE);

                done = currentValue == dataDictionary.enumTables().size();

                event.provider().submit(refreshMsg.name(reqMsg.name())
                        .serviceName(reqMsg.serviceName())
                        .domainType(EmaRdm.MMT_DICTIONARY)
                        .filter(reqMsg.filter())
                        .payload(series)
                        .complete(done).
                        solicited(true), handle);

                refreshMsg.clear();
            }
        }

        handles.add(handle);
    }

    public boolean removeHandle(long handle) {

        if (handles.remove(handle)) {
            logger.info("Dictionary request closed handle {}", handle);
            return true;
        }
        else {
            return false;
        }
    }

}
