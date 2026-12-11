package dido.elsewhere.ema.chain;


import com.refinitiv.ema.access.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;

public class ChainProviderClient {

    private static final Logger logger = LoggerFactory.getLogger(ChainProviderClient.class);

    private final LegacyChainProvider legacyChainProvider;

    private final RefreshMsg refreshMsg;

    private final StatusMsg statusMsg;

    private final UpdateMsg updateMsg;

    private final FieldList fieldList;

    private final Map<String, Set<Long>> chainToHandles = new HashMap<>();

    private final Map<String, UpddateConsumer> updateConsumers = new HashMap<>();

    public ChainProviderClient(LegacyChainProvider legacyChainProvider,
                               RefreshMsg refreshMsg,
                               StatusMsg statusMsg,
                               UpdateMsg updateMsg,
                               FieldList fieldList) {
        this.legacyChainProvider = legacyChainProvider;
        this.refreshMsg = refreshMsg;
        this.statusMsg = statusMsg;
        this.updateMsg = updateMsg;
        this.fieldList = fieldList;
    }

    class UpddateConsumer implements Consumer<Consumer<FieldList>> {

        private final OmmProvider ommProvider;

        private final String chainName;

        UpddateConsumer(OmmProvider ommProvider, String chainName) {
            this.ommProvider = ommProvider;
            this.chainName = chainName;
        }

        @Override
        public void accept(Consumer<FieldList> fieldListConsumer) {
            Set<Long> handles = chainToHandles.get(chainName);
            if (handles == null) {
                return;
            }
            fieldList.clear();
            fieldListConsumer.accept(fieldList);

            updateMsg.clear()
                    .name(chainName)
                    .payload(fieldList);

            for (Long client : handles) {
                try {
                    ommProvider.submit(updateMsg, client);
                } catch (Exception e) {
                    logger.error("Failed to send {} to handle {}", chainName, client, e);
                }
            }
        }
    }

    public boolean maybeProcess(ReqMsg reqMsg, OmmProviderEvent event) {

        String chainName = reqMsg.name();
        if (!legacyChainProvider.containsChain(chainName)) {
            return false;
        }
        OmmProvider ommProvider = event.provider();
        fieldList.clear();
        legacyChainProvider.chainFor(chainName, fieldList,
                updateConsumers.computeIfAbsent(chainName,
                        k -> new UpddateConsumer(ommProvider, k)));
        long handle = event.handle();

        ommProvider.submit(refreshMsg.clear()
                                .name(chainName)
                                .serviceId(reqMsg.serviceId())
                                .solicited(true)
                                .state(OmmState.StreamState.OPEN, OmmState.DataState.OK, OmmState.StatusCode.NONE, "Refresh Completed")
                                .payload(fieldList)
                                .complete(true),
                        handle);

        chainToHandles.computeIfAbsent(chainName, k -> new HashSet<>())
                .add(handle);

        return true;
    }

    public boolean maybeClose(String chainName, long handle) {
        Set<Long> handles = chainToHandles.get(chainName);
        if (handles == null) {
            return false;
        }
        return handles.remove(handle);
    }
}
