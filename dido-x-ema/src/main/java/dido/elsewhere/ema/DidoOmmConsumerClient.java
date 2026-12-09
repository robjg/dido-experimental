package dido.elsewhere.ema;

import com.refinitiv.ema.access.OmmConsumer;
import com.refinitiv.ema.rdm.DataDictionary;
import dido.flow.QuietlyCloseable;

/**
 * Something that registers with an {@link DidoOmmConsumer} to receive data
 * from Omm.
 *
 * @see MarketPriceClient
 */
public interface DidoOmmConsumerClient {

    QuietlyCloseable start(DataDictionary dictionary,
                           OmmConsumer consumer);

}
