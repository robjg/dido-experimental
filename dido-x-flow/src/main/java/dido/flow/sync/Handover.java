package dido.flow.sync;

import dido.flow.KeyedDataConsumer;
import dido.flow.QuietlyCloseable;

public interface Handover<K> extends KeyedDataConsumer<K>, QuietlyCloseable {



}
