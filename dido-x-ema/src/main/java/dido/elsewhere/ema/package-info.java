/**
 * Provides adaptor classes between Dido and the London Stock Exchange Enterprise Message API,
 * which runs on the LSEG Real-Time Distribution System (RTDS).
 * </p>
 * Formally this was Refinitiv Real Time SDK. Before that, the Thompson Reuters Messaging, running
 * on Thompson Reuters Enterprise Platform. Before that, the  Reuters Messaging running
 * on Reuters Messaging Data Service (RMDS).
 *</p>
 * <p>
 * EMA is open source, the code can be found
 * <a href="https://github.com/Refinitiv/Real-Time-SDK/">here</a>.
 * </p>
 * <p>
 * The main entry points as a developer into this code are {@link DidoOmmConsumerConnection}
 * and {@link MarketPriceClient} as a Consumer, and {@link DidoOmmIProvider} as
 * a provider.
 * </p>
 */
package dido.elsewhere.ema;