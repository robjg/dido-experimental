package dido.elsewhere.ema;

import com.refinitiv.ema.access.*;
import com.refinitiv.ema.rdm.DataDictionary;
import com.refinitiv.ema.rdm.EmaRdm;
import dido.data.DidoData;
import dido.data.partial.PartialData;
import dido.elsewhere.ema.chain.ChainProviderClient;
import dido.elsewhere.ema.chain.LegacyChainProvider;
import dido.elsewhere.ema.chain.LegacyChainProviderConfig;
import dido.elsewhere.ema.provider.DictionaryRequestProcessor;
import dido.elsewhere.ema.provider.DidoToOmm;
import dido.elsewhere.ema.provider.DirectoryRequestProcessor;
import dido.elsewhere.ema.provider.SymbolListProcessor;
import dido.flow.DidoSubscription;
import dido.flow.KeyedDataConsumer;
import dido.flow.QuietlyCloseable;
import dido.table.DataTable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.Path;
import java.util.*;
import java.util.Map;

/**
 * Create an Omm Interactive Provider using the EMA library for providing
 * OMM MarketPrice price data to the Advanced Distribution Hub.
 */
public class DidoOmmIProvider implements OmmProviderClient {

    private static final Logger logger = LoggerFactory.getLogger(DidoOmmIProvider.class);

    /**
     * Login handles
     */
    private final Set<Long> logins = new HashSet<>();

    /**
     * Map symbols to the handles listening.
     */
    private final Map<String, Set<Long>> handles = new HashMap<>();

    private final DictionaryRequestProcessor dictionaryRequestProcessor;

    private final DidoToOmm didoToOmm;

    private final RefreshMsg refreshMsg;

    private final StatusMsg statusMsg;

    private final UpdateMsg updateMsg;

    private final FieldList fieldList;

    private final DataTable<String> dataTable;

    private final DirectoryRequestProcessor directoryRequestProcessor;

    private final SymbolListProcessor symbolListProcessor;

    private final ChainProviderClient legacyChain;

    public DidoOmmIProvider(String serviceName,
                            DataDictionary dataDictionary,
                            DidoToOmm didoToOmm,
                            LegacyChainProvider legacyChain,
                            DataTable<String> dataTable) {
        this.didoToOmm = didoToOmm;
        this.dataTable = dataTable;
        this.refreshMsg = EmaFactory.createRefreshMsg();
        this.statusMsg = EmaFactory.createStatusMsg();
        this.updateMsg = EmaFactory.createUpdateMsg();
        this.fieldList = EmaFactory.createFieldList();
        if (legacyChain == null) {
            this.legacyChain = null;
        } else {
            this.legacyChain = new ChainProviderClient(legacyChain,
                    refreshMsg,
                    statusMsg,
                    updateMsg,
                    fieldList);
        }
        this.dictionaryRequestProcessor = new DictionaryRequestProcessor(
                dataDictionary, refreshMsg);
        this.symbolListProcessor = new SymbolListProcessor(
                "INDEX", serviceName, dataTable, refreshMsg);
        this.directoryRequestProcessor = new DirectoryRequestProcessor(
                serviceName);
    }

    public static class Settings {

        private int port;

        private Path configPath;

        private Path fieldDictionaryPath;

        private Path enumTypeDictionaryPath;

        private String serviceName;

        private LegacyChainProviderConfig legacyChainProviderConfig;

        public Settings port(int port) {
            this.port = port;
            return this;
        }

        public Settings configPath(Path configPath) {
            this.configPath = configPath;
            return this;
        }

        public Settings serviceName(String serviceName) {
            this.serviceName = serviceName;
            return this;
        }

        public Settings fieldDictionaryPath(Path fieldDictionaryPath) {
            this.fieldDictionaryPath = fieldDictionaryPath;
            return this;
        }

        public Settings enumTypeDictionaryPath(Path enumTypeDictionaryPath) {
            this.enumTypeDictionaryPath = enumTypeDictionaryPath;
            return this;
        }

        public Settings legacyChainProviderConfig(LegacyChainProviderConfig legacyChainProviderConfig) {
            this.legacyChainProviderConfig = legacyChainProviderConfig;
            return this;
        }

        public QuietlyCloseable from(DataTable<String> dataTable) {

            List<AutoCloseable> closeTasks = new ArrayList<>();

            String serviceName = Objects.requireNonNullElse(this.serviceName, "DIRECT_FEED");

            Path dictionaryFile = Objects.requireNonNullElse(fieldDictionaryPath,
                    Path.of("./RDMFieldDictionary"));
            Path enumTypeFile = Objects.requireNonNullElse(enumTypeDictionaryPath,
                    Path.of("./enumtype.def"));
            DataDictionary dictionary = EmaFactory.createDataDictionary();
            logger.info("Loading Data Dictionary from {}", dictionaryFile);
            dictionary.loadFieldDictionary(dictionaryFile.toString());
            logger.info("Loading Enum Type Dictionary from {}", enumTypeFile);
            dictionary.loadEnumTypeDictionary(enumTypeFile.toString());

            DidoToOmm didoToOmm = DidoToOmm.forSchema(dataTable.getSchema(), dictionary);

            LegacyChainProvider legacyChainProvider = null;
            if (this.legacyChainProviderConfig != null) {
                legacyChainProvider = this.legacyChainProviderConfig.forDictionary(dictionary);
                closeTasks.add(dataTable.subscribeKeys(legacyChainProvider));
            }


            DidoOmmIProvider appClient = new DidoOmmIProvider(
                    serviceName,
                    dictionary,
                    didoToOmm,
                    legacyChainProvider,
                    dataTable);

            OmmIProviderConfig config;
            if (configPath == null) {
                logger.info("Creating default OmmIProviderConfig");
                config = EmaFactory.createOmmIProviderConfig();
            } else {
                logger.info("Creating OmmIProviderConfig from {}", configPath);
                config = EmaFactory.createOmmIProviderConfig(configPath.toString());
            }

            config = config
                    .adminControlDirectory(OmmIProviderConfig.AdminControl.USER_CONTROL)
                    .adminControlDictionary(OmmIProviderConfig.AdminControl.USER_CONTROL);

            if (port > 0) {
                config = config.port(Integer.toString(port));
                logger.info("Setting port to {}", port);
            }

            OmmProvider provider = EmaFactory.createOmmProvider(config, appClient);

            closeTasks.add(appClient.init(provider));

            logger.info("IProvider for {} initialized", serviceName);

            return () -> {
                logger.info("Cleaning up.");
                closeTasks.forEach(closeTask -> {
                    try {
                        closeTask.close();
                    } catch (Exception e) {
                        logger.warn("Failed closing {}", closeTask, e);
                    }
                });
                provider.uninitialize();
            };
        }
    }

    public static Settings with() {
        return new Settings();
    }

    DidoSubscription init(OmmProvider provider) {
        return dataTable.subscribeKeyedData(new DataForwarder(provider));
    }

    @Override
    public void onReqMsg(ReqMsg reqMsg, OmmProviderEvent event) {
        logger.info("onReqMsg {}, client handle {}, handle {}", reqMsg, event.clientHandle(), event.handle());

        switch (reqMsg.domainType()) {
            case EmaRdm.MMT_LOGIN:
                processLoginRequest(reqMsg, event);
                break;
            case EmaRdm.MMT_MARKET_PRICE:
                processMarketPriceRequest(reqMsg, event);
                break;
            case EmaRdm.MMT_DIRECTORY:
                directoryRequestProcessor.processRequest(reqMsg, event);
                break;
            case EmaRdm.MMT_DICTIONARY:
                dictionaryRequestProcessor.processRequest(reqMsg, event);
                break;
            case EmaRdm.MMT_SYMBOL_LIST:
                symbolListProcessor.processRequest(reqMsg, event);
                break;
            default:
                processInvalidItemRequest(reqMsg, event);
                break;
        }
    }

    @Override
    public void onRefreshMsg(RefreshMsg refreshMsg, OmmProviderEvent event) {
        logger.info("onRefreshMsg {}", refreshMsg);
    }

    @Override
    public void onStatusMsg(StatusMsg statusMsg, OmmProviderEvent event) {
        logger.info("onStatusMsg {}", statusMsg);
    }

    @Override
    public void onGenericMsg(GenericMsg genericMsg, OmmProviderEvent event) {
        logger.info("onGenericMsg {}", genericMsg);
    }

    @Override
    public void onPostMsg(PostMsg postMsg, OmmProviderEvent event) {
        logger.info("onPostMsg {}", postMsg);
    }

    @Override
    public void onReissue(ReqMsg reqMsg, OmmProviderEvent event) {
        switch (reqMsg.domainType()) {
            case EmaRdm.MMT_DICTIONARY:
                dictionaryRequestProcessor.processRequest(reqMsg, event);
                break;
            default:
                processInvalidItemRequest(reqMsg, event);
                break;
        }
    }

    @Override
    public void onClose(ReqMsg reqMsg, OmmProviderEvent event) {
        logger.info("onCloseMsg {}", reqMsg);
        long handle = event.handle();
        if (directoryRequestProcessor.removeHandle(handle)) {
            return;
        }
        if (dictionaryRequestProcessor.removeHandle(handle)) {
            return;
        }
        if (!refreshMsg.hasName()) {
            logger.warn("Closing unknown handle {}", handle);
            return;
        }
        String name = refreshMsg.name();
        if (legacyChain != null && legacyChain.maybeClose(name, handle)) {
            return;
        }
        Set<Long> keyHandles = this.handles.get(name);
        if (keyHandles == null) {
            logger.info("Unknown key {}", name);
            return;
        }
        if (keyHandles.remove(handle)) {
            return;
        } else {
            logger.info("Unknown handle {}", handle);
        }
    }

    @Override
    public void onAllMsg(Msg msg, OmmProviderEvent event) {
    }

    void processLoginRequest(ReqMsg reqMsg, OmmProviderEvent event) {
        long handle = event.handle();
        long clientHandle = event.clientHandle();
        logger.info("processLoginRequest for user {}, client handle {}, handle {}", reqMsg.name(),
                clientHandle, handle);
        if (logins.contains(clientHandle)) {
            event.provider()
                    .submit(statusMsg.clear()
                                    .name(reqMsg.name())
                                    .serviceName(reqMsg.serviceName())
                                    .state(OmmState.StreamState.OPEN,
                                            OmmState.DataState.NO_CHANGE,
                                            OmmState.StatusCode.ERROR,
                                            "Already logged in."),
                            handle);
        } else {
            logins.add(clientHandle);
            event.provider()
                    .submit(refreshMsg.clear()
                                    .domainType(EmaRdm.MMT_LOGIN)
                                    .name(reqMsg.name())
                                    .nameType(EmaRdm.USER_NAME)
                                    .complete(true)
                                    .solicited(true)
                                    .state(OmmState.StreamState.OPEN,
                                            OmmState.DataState.OK,
                                            OmmState.StatusCode.NONE, "Login accepted"),
                            event.handle());
        }
    }


    void processMarketPriceRequest(ReqMsg reqMsg, OmmProviderEvent event) {

        if (!logins.contains(event.clientHandle())) {
            logger.warn("Logins does not contain {}, only {}", event.clientHandle(),
                    logins);
            event.provider()
                    .submit(statusMsg.clear()
                                    .name(reqMsg.name())
                                    .serviceName(reqMsg.serviceName())
                                    .state(OmmState.StreamState.CLOSED,
                                            OmmState.DataState.SUSPECT,
                                            OmmState.StatusCode.NOT_AUTHORIZED,
                                            "No Login"),
                            event.handle());
            return;
        }

        String symbolName = reqMsg.name();

        Set<Long> handleSet = handles.get(symbolName);
        long handle = event.handle();

        // Not sure that this will ever happen as each request appears to get a new handle.
        if (handleSet != null && handleSet.contains(handle)) {
            event.provider()
                    .submit(statusMsg.clear()
                                    .name(reqMsg.name())
                                    .serviceName(reqMsg.serviceName())
                                    .state(OmmState.StreamState.OPEN,
                                            OmmState.DataState.NO_CHANGE,
                                            OmmState.StatusCode.ALREADY_OPEN,
                                            "Already requested."),
                            event.handle());
            return;
        }

        if (legacyChain != null && legacyChain.maybeProcess(reqMsg, event)) {
            return;
        }

        handles.computeIfAbsent(symbolName, k -> new HashSet<>())
                .add(handle);

        DidoData data = dataTable.get(symbolName);

        if (data == null) {
            logger.info("No data with key {}", symbolName);
            return;
        }

        didoToOmm.populate(data, fieldList);

        logger.info("Processing Market Price request {}", reqMsg);

        event.provider()
                .submit(refreshMsg.clear()
                                .name(symbolName)
                                .serviceId(reqMsg.serviceId())
                                .solicited(true)
                                .state(OmmState.StreamState.OPEN, OmmState.DataState.OK, OmmState.StatusCode.NONE, "Refresh Completed")
                                .payload(fieldList)
                                .complete(true),
                        handle);
    }

    void processInvalidItemRequest(ReqMsg reqMsg, OmmProviderEvent event) {
        event.provider()
                .submit(statusMsg.clear()
                                .name(reqMsg.name())
                                .serviceName(reqMsg.serviceName())
                                .state(OmmState.StreamState.CLOSED,
                                        OmmState.DataState.SUSPECT,
                                        OmmState.StatusCode.NOT_FOUND,
                                        "Item not found"),
                        event.handle());
    }


    class DataForwarder implements KeyedDataConsumer<String> {

        private final OmmProvider provider;

        DataForwarder(OmmProvider provider) {
            this.provider = provider;
        }

        @Override
        public void onData(String key, DidoData data) {

            Set<Long> clients = handles.get(key);
            if (clients == null || clients.isEmpty()) {
                return;
            }

            didoToOmm.populate(data, fieldList);

            sendRefresh(key, clients, fieldList);
        }

        @Override
        public void onPartial(String key, PartialData partial) {

            Set<Long> clients = handles.get(key);
            if (clients == null || clients.isEmpty()) {
                return;
            }

            didoToOmm.partial(partial, fieldList);

            sendUpdate(key, clients, fieldList);
        }

        @Override
        public void onDelete(String key) {

            Set<Long> clients = handles.get(key);
            if (clients == null || clients.isEmpty()) {
                return;
            }

            statusMsg.clear()
                    .name(key)
                    .state(OmmState.StreamState.CLOSED,
                            OmmState.DataState.SUSPECT,
                            OmmState.StatusCode.NOT_FOUND,
                            "Item deleted");

            for (long handle : clients) {
                try {
                    provider.submit(statusMsg, handle);
                } catch (Exception e) {
                    logger.error("Failed to delete {}", key, e);
                }
            }
        }

        void sendRefresh(String key, Set<Long> clients, FieldList fieldList) {

            refreshMsg.clear()
                    .name(key)
                    .payload(fieldList)
                    .complete(true);

            for (Long client : clients) {
                try {
                    provider.submit(refreshMsg, client);
                } catch (Exception e) {
                    logger.error("Failed to send {}", key, e);
                }
            }
        }


        void sendUpdate(String key, Set<Long> clients, FieldList fieldList) {

            updateMsg.clear()
                    .name(key)
                    .payload(fieldList);

            for (Long client : clients) {
                try {
                    provider.submit(updateMsg, client);
                } catch (Exception e) {
                    logger.error("Failed to send {} to handle {}", key, client, e);
                }
            }
        }
    }


}
