package dido.elsewhere.ema;

import com.refinitiv.ema.access.EmaFactory;
import com.refinitiv.ema.access.FieldEntry;
import com.refinitiv.ema.access.FieldList;
import com.refinitiv.ema.access.JUnitTestConnect;
import com.refinitiv.ema.rdm.DataDictionary;
import com.refinitiv.eta.codec.Codec;

import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.net.ServerSocket;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

public class DidoEmaTestUtil {

    public static DataDictionary stanadardDictionary() {
        String fieldDictionary = Objects.requireNonNull(
                DidoEmaTestUtil.class.getResource("/dictionary/RDMFieldDictionary")).getFile();
        String enumTypeDictionary = Objects.requireNonNull(
                DidoEmaTestUtil.class.getResource("/dictionary/enumtype.def")).getFile();

        DataDictionary dictionary = EmaFactory.createDataDictionary();
        dictionary.loadFieldDictionary(fieldDictionary);
        dictionary.loadEnumTypeDictionary(enumTypeDictionary);

        return dictionary;
    }

    public static com.refinitiv.eta.codec.DataDictionary etaDictionary() {

        String fieldDictionary = Objects.requireNonNull(
                DidoEmaTestUtil.class.getResource("/dictionary/RDMFieldDictionary")).getFile();
        String enumTypeDictionary = Objects.requireNonNull(
                DidoEmaTestUtil.class.getResource("/dictionary/enumtype.def")).getFile();

        com.refinitiv.eta.transport.Error rsslError = com.refinitiv.eta.transport.TransportFactory.createError();

        com.refinitiv.eta.codec.DataDictionary etaDictionary = com.refinitiv.eta.codec.CodecFactory.createDataDictionary();
        etaDictionary.loadFieldDictionary(fieldDictionary, rsslError);
        etaDictionary.loadEnumTypeDictionary(enumTypeDictionary, rsslError);

        return etaDictionary;
    }

    public static com.refinitiv.eta.codec.DataDictionary etaDictionary(DataDictionary emaDictionary) {

        try {
            Method method = emaDictionary.getClass().getDeclaredMethod("rsslDataDictionary");
            method.setAccessible(true);
            return (com.refinitiv.eta.codec.DataDictionary) method.invoke(emaDictionary);
        } catch (NoSuchMethodException | IllegalAccessException | InvocationTargetException e) {
            throw new RuntimeException(e);
        }
    }

    /**
     * Loads a field list by converting to binary and back. A field list that
     * has been written locally can't be read locally until this is done.
     * @param fieldList The field list.
     * @param dictionary The dictionary.
     * @return The loaded (encoded/decoded) fieldList.
     */
    public static FieldList loadedFieldList(FieldList fieldList, DataDictionary dictionary) {

        FieldList flDec = JUnitTestConnect.createFieldList();
        JUnitTestConnect.setRsslData(flDec,
                Objects.requireNonNull(fieldList, "Null fieldList"),
                Codec.majorVersion(),
                Codec.minorVersion(),
                etaDictionary(dictionary), null);

        return flDec;
    }

    public static List<FieldEntry> fieldEntriesFrom(FieldList fieldList) {

        List<FieldEntry> fieldEntries = new ArrayList<>();
        for (FieldEntry fieldEntry : fieldList) {
            // toArray not supported so must do this.
            //noinspection UseBulkOperation
            fieldEntries.add(fieldEntry);
        }

        return fieldEntries;
    }

    public static List<FieldEntry> loadedFieldEntries(FieldList fieldList, DataDictionary dictionary) {
        return fieldEntriesFrom(loadedFieldList(fieldList, dictionary));
    }

    public static int freePort() throws IOException {
        try (
                ServerSocket socket = new ServerSocket(0);
        ) {
            return socket.getLocalPort();
        }
    }
}
