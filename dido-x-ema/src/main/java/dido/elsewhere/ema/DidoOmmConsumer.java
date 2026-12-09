package dido.elsewhere.ema;

import dido.flow.QuietlyCloseable;

/**
 * Provides a wrapper around an Ema Omm Consumer. Typically, handles the
 * connect and authentication.
 *
 * @see DidoOmmConsumerConnection
 */
public interface DidoOmmConsumer {

    QuietlyCloseable register(DidoOmmConsumerClient client);

}
