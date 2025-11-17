import com.ib.client.Contract;
import com.ib.client.EClientSocket;
import com.ib.client.EWrapper;
import com.ib.client.EJavaSignal;
import com.ib.client.Execution;
import com.ib.client.Order;
import com.ib.client.OrderState;
import com.ib.client.ScannerSubscription;
import com.ib.client.TickType;
import com.ib.client.Types;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;

public class IbkrConnector implements EWrapper {
                            public void verifyMessageAPI(String apiData) {}
                        public void verifyCompleted(boolean isSuccessful, String errorText) {}
                    public void verifyAndAuthMessageAPI(String apiData, String xyzChallange) {}
                public void verifyAndAuthCompleted(boolean isSuccessful, String errorText) {}
            public void displayGroupList(int reqId, String groups) {}
        public void displayGroupUpdated(int reqId, String contractInfo) {}
    private EClientSocket clientSocket;
    private EJavaSignal signal;
    private boolean connected = false;
    private String host = "127.0.0.1";
    private int port = 7497;
    private int clientId = 1;
    private BlockingQueue<String> dataQueue = new LinkedBlockingQueue<>();
    private BlockingQueue<String> historicalQueue = new LinkedBlockingQueue<>();

    public IbkrConnector() {
        signal = new EJavaSignal();
        clientSocket = new EClientSocket(this, signal);
    }

    public IbkrConnector(String host, int port, int clientId) {
        this.host = host;
        this.port = port;
        this.clientId = clientId;
        signal = new EJavaSignal();
        clientSocket = new EClientSocket(this, signal);
    }

    public void connect() {
        connect(host, port, clientId);
    }

    public void connect(String host, int port, int clientId) {
        this.host = host;
        this.port = port;
        this.clientId = clientId;
        clientSocket.eConnect(host, port, clientId);
        if (clientSocket.isConnected()) {
            connected = true;
            System.out.println("Connected to IBKR API at " + host + ":" + port);
        } else {
            System.err.println("Failed to connect to IBKR API at " + host + ":" + port);
        }
    }

    public void disconnect() {
        if (connected) {
            clientSocket.eDisconnect();
            connected = false;
            System.out.println("Disconnected from IBKR API");
        }
    }


    // EWrapper methods (custom logic)
    public void tickPrice(int tickerId, int field, double price, com.ib.client.TickAttrib attribs) {
        String data = "TICK_PRICE," + tickerId + "," + field + "," + price + "," + attribs;
        dataQueue.offer(data);
        System.out.println("Live Tick Price: " + data);
    }

    public void tickSize(int tickerId, int field, com.ib.client.Decimal size) {
        String data = "TICK_SIZE," + tickerId + "," + field + "," + size;
        dataQueue.offer(data);
        System.out.println("Live Tick Size: " + data);
    }

    public void accountSummary(int reqId, String account, String tag, String value, String currency) {
        String data = "ACCOUNT_SUMMARY," + reqId + "," + account + "," + tag + "," + value + "," + currency;
        dataQueue.offer(data);
        System.out.println("[DEBUG] accountSummary: " + data);
    }

    public void accountSummaryEnd(int reqId) {
        String data = "ACCOUNT_SUMMARY_END," + reqId;
        dataQueue.offer(data);
        System.out.println("[DEBUG] accountSummaryEnd: " + data);
    }

    public void updateAccountValue(String key, String value, String currency, String accountName) {
        String data = "UPDATE_ACCOUNT_VALUE," + key + "," + value + "," + currency + "," + accountName;
        dataQueue.offer(data);
        System.out.println("[DEBUG] updateAccountValue: " + data);
    }

    public void updatePortfolio(Contract contract, com.ib.client.Decimal position, double marketPrice, double marketValue, double averageCost, double unrealizedPNL, double realizedPNL, String accountName) {
        String data = "UPDATE_PORTFOLIO," + contract + "," + position + "," + marketPrice + "," + marketValue + "," + averageCost + "," + unrealizedPNL + "," + realizedPNL + "," + accountName;
        dataQueue.offer(data);
        System.out.println("[DEBUG] updatePortfolio: " + data);
    }

    public void position(String account, Contract contract, com.ib.client.Decimal pos, double avgCost) {
        String data = "POSITION," + account + "," + contract + "," + pos + "," + avgCost;
        dataQueue.offer(data);
        System.out.println("[DEBUG] position: " + data);
    }

    public void positionEnd() {
        String data = "POSITION_END";
        dataQueue.offer(data);
        System.out.println("[DEBUG] positionEnd: " + data);
    }

    public void accountDownloadEnd(String accountName) {
        String data = "ACCOUNT_DOWNLOAD_END," + accountName;
        dataQueue.offer(data);
        System.out.println("[DEBUG] accountDownloadEnd: " + data);
    }

    public void updateAccountTime(String timeStamp) {
        String data = "UPDATE_ACCOUNT_TIME," + timeStamp;
        dataQueue.offer(data);
        System.out.println("[DEBUG] updateAccountTime: " + data);
    }

    public void tickGeneric(int tickerId, int tickType, double value) {
        String data = "TICK_GENERIC," + tickerId + "," + tickType + "," + value;
        dataQueue.offer(data);
        System.out.println("Live Generic Tick: " + data);
    }

    public void orderStatus(int orderId, String status, com.ib.client.Decimal filled, com.ib.client.Decimal remaining, double avgFillPrice, long permId, int parentId, double lastFillPrice, int clientId, String whyHeld, double mktCapPrice) {
        String data = "ORDER_STATUS," + orderId + "," + status + "," + filled + "," + remaining + "," + avgFillPrice;
        dataQueue.offer(data);
        System.out.println("Order Status: " + data);
    }

    public void managedAccounts(String accountsList) {
        System.out.println("Managed Accounts: " + accountsList);
    }

    public void nextValidId(int orderId) {
        System.out.println("Next Valid Order ID: " + orderId);
    }

    public void error(int id, int errorCode, String errorMsg) {
        System.err.println("IBKR Error: " + id + ", " + errorCode + ", " + errorMsg);
    }

    public void historicalData(int reqId, com.ib.client.Bar bar) {
        String data = "HISTORICAL_DATA," + reqId + "," + bar;
        historicalQueue.offer(data);
        System.out.println("Historical Data: " + data);
    }


    // Only keep this version for custom logic
    public void historicalDataEnd(int reqId, String startDate, String endDate) {
        String data = "HISTORICAL_DATA_END," + reqId + "," + startDate + "," + endDate;
        historicalQueue.offer(data);
        System.out.println("Historical Data End: " + data);
    }

    // Stubs for required EWrapper methods (API compatibility)
    public void execDetailsProtoBuf(com.ib.client.protobuf.ExecutionDetailsProto.ExecutionDetails details) {}
    public void execDetailsEndProtoBuf(com.ib.client.protobuf.ExecutionDetailsEndProto.ExecutionDetailsEnd detailsEnd) {}

    // --- BEGIN: Add all missing EWrapper stubs for API compatibility ---
    // The following stubs are auto-generated for interface compliance. You may implement as needed.
    public void tickOptionComputation(int tickerId, int field, int tickAttrib, double impliedVol, double delta, double optPrice, double pvDividend, double gamma, double vega, double theta, double undPrice) {}
    public void tickString(int tickerId, int tickType, String value) {}
    public void tickEFP(int tickerId, int tickType, double basisPoints, String formattedBasisPoints, double totalDividends, int holdDays, String futureExpiry, double dividendImpact, double dividendsToExpiry) {}
    public void openOrder(int orderId, Contract contract, Order order, OrderState orderState) {}
    public void openOrderEnd() {}
    public void updateMktDepth(int tickerId, int position, int operation, int side, double price, com.ib.client.Decimal size) {}
    public void updateMktDepthL2(int tickerId, int position, String marketMaker, int operation, int side, double price, com.ib.client.Decimal size, boolean isSmartDepth) {}
    public void updateNewsBulletin(int msgId, int msgType, String message, String origExchange) {}
    public void receiveFA(int faDataType, String xml) {}
    public void contractDetails(int reqId, com.ib.client.ContractDetails contractDetails) {}
    public void bondContractDetails(int reqId, com.ib.client.ContractDetails contractDetails) {}
    public void contractDetailsEnd(int reqId) {}
    public void execDetails(int reqId, Contract contract, Execution execution) {}
    public void execDetailsEnd(int reqId) {}
    public void scannerParameters(String xml) {}
    public void scannerData(int reqId, int rank, com.ib.client.ContractDetails contractDetails, String distance, String benchmark, String projection, String legsStr) {}
    public void scannerDataEnd(int reqId) {}
    public void realtimeBar(int reqId, long time, double open, double high, double low, double close, com.ib.client.Decimal volume, com.ib.client.Decimal wap, int count) {}
    public void currentTime(long time) {}
    public void fundamentalData(int reqId, String data) {}
    public void deltaNeutralValidation(int reqId, com.ib.client.DeltaNeutralContract deltaNeutralContract) {}
    public void tickSnapshotEnd(int reqId) {}
    public void marketDataType(int reqId, int marketDataType) {}
    public void commissionAndFeesReport(com.ib.client.CommissionAndFeesReport report) {}
    public void error(Exception e) {}
    public void error(String str) {}
    public void error(int id, long time, int code, String msg, String advancedOrderRejectJson) {}
    public void connectionClosed() {}
    public void connectAck() {}
    public void positionMulti(int reqId, String account, String modelCode, Contract contract, com.ib.client.Decimal pos, double avgCost) {}
    public void positionMultiEnd(int reqId) {}
    public void accountUpdateMulti(int reqId, String account, String modelCode, String key, String value, String currency) {}
    public void accountUpdateMultiEnd(int reqId) {}
    public void securityDefinitionOptionalParameter(int reqId, String exchange, int underlyingConId, String tradingClass, String multiplier, java.util.Set<String> expirations, java.util.Set<Double> strikes) {}
    public void securityDefinitionOptionalParameterEnd(int reqId) {}
    public void softDollarTiers(int reqId, com.ib.client.SoftDollarTier[] tiers) {}
    public void familyCodes(com.ib.client.FamilyCode[] familyCodes) {}
    public void symbolSamples(int reqId, com.ib.client.ContractDescription[] contractDescriptions) {}
    // Removed duplicate historicalDataEnd stub (already implemented above)
    public void mktDepthExchanges(com.ib.client.DepthMktDataDescription[] depthMktDataDescriptions) {}
    public void tickNews(int tickerId, long timeStamp, String providerCode, String articleId, String headline, String extraData) {}
    public void smartComponents(int reqId, java.util.Map<Integer, java.util.Map.Entry<String, Character>> theMap) {}
    public void tickReqParams(int tickerId, double minTick, String bboExchange, int snapshotPermissions) {}
    public void newsProviders(com.ib.client.NewsProvider[] newsProviders) {}
    public void newsArticle(int requestId, int articleType, String articleText) {}
    public void historicalNews(int requestId, String time, String providerCode, String articleId, String headline) {}
    public void historicalNewsEnd(int requestId, boolean hasMore) {}
    public void headTimestamp(int reqId, String headTimestamp) {}
    public void histogramData(int reqId, java.util.List<com.ib.client.HistogramEntry> items) {}
    public void historicalDataUpdate(int reqId, com.ib.client.Bar bar) {}
    public void rerouteMktDataReq(int reqId, int conId, String exchange) {}
    public void rerouteMktDepthReq(int reqId, int conId, String exchange) {}
    public void marketRule(int marketRuleId, com.ib.client.PriceIncrement[] priceIncrements) {}
    public void pnl(int reqId, double dailyPnL, double unrealizedPnL, double realizedPnL) {}
    public void pnlSingle(int reqId, com.ib.client.Decimal pos, double dailyPnL, double unrealizedPnL, double realizedPnL, double value) {}
    public void historicalTicks(int reqId, java.util.List<com.ib.client.HistoricalTick> ticks, boolean done) {}
    public void historicalTicksBidAsk(int reqId, java.util.List<com.ib.client.HistoricalTickBidAsk> ticks, boolean done) {}
    public void historicalTicksLast(int reqId, java.util.List<com.ib.client.HistoricalTickLast> ticks, boolean done) {}
    public void tickByTickAllLast(int reqId, int tickType, long time, double price, com.ib.client.Decimal size, com.ib.client.TickAttribLast attribs, String exchange, String specialConditions) {}
    public void tickByTickBidAsk(int reqId, long time, double bidPrice, double askPrice, com.ib.client.Decimal bidSize, com.ib.client.Decimal askSize, com.ib.client.TickAttribBidAsk attribs) {}
    public void tickByTickMidPoint(int reqId, long time, double midPoint) {}
    public void orderBound(long orderId, int apiClientId, int apiOrderId) {}
    public void completedOrder(Contract contract, Order order, OrderState orderState) {}
    public void completedOrdersEnd() {}
    public void replaceFAEnd(int reqId, String text) {}
    public void wshMetaData(int reqId, String dataJson) {}
    public void wshEventData(int reqId, String dataJson) {}
    public void historicalSchedule(int reqId, String startDateTime, String endDateTime, String timeZone, java.util.List<com.ib.client.HistoricalSession> sessions) {}
    public void userInfo(int reqId, String whiteBrandingId) {}
    public void currentTimeInMillis(long time) {}
    public void orderStatusProtoBuf(com.ib.client.protobuf.OrderStatusProto.OrderStatus orderStatus) {}
    public void openOrderProtoBuf(com.ib.client.protobuf.OpenOrderProto.OpenOrder openOrder) {}
    public void openOrdersEndProtoBuf(com.ib.client.protobuf.OpenOrdersEndProto.OpenOrdersEnd openOrdersEnd) {}
    public void errorProtoBuf(com.ib.client.protobuf.ErrorMessageProto.ErrorMessage errorMessage) {}
    // --- END: Add all missing EWrapper stubs ---

    public boolean isConnected() {
        return connected;
    }

    public void requestMarketData(int reqId, Contract contract) {
        if (connected) {
            clientSocket.reqMktData(reqId, contract, "233,236,258,293,294", false, false, null);
        }
    }

    public void cancelMarketData(int reqId) {
        if (connected) {
            clientSocket.cancelMktData(reqId);
        }
    }

    public void placeOrder(int orderId, Contract contract, Order order) {
        if (connected) {
            clientSocket.placeOrder(orderId, contract, order);
        }
    }

    public void requestHistoricalData(int reqId, Contract contract, String endDateTime,
                                    String durationStr, String barSizeSetting, String whatToShow,
                                    int useRTH, int formatDate) {
        if (connected) {
            clientSocket.reqHistoricalData(reqId, contract, endDateTime, durationStr,
                                         barSizeSetting, whatToShow, useRTH, formatDate, false, null);
        }
    }

    public void cancelHistoricalData(int reqId) {
        if (connected) {
            clientSocket.cancelHistoricalData(reqId);
        }
    }

    public String getNextData() throws InterruptedException {
        return dataQueue.take();
    }

    public boolean hasData() {
        return !dataQueue.isEmpty();
    }

    public String getNextHistoricalData() throws InterruptedException {
        return historicalQueue.take();
    }

    public boolean hasHistoricalData() {
        return !historicalQueue.isEmpty();
    }

    public void setHost(String host) {
        this.host = host;
    }

    public void setPort(int port) {
        this.port = port;
    }

    public void setClientId(int clientId) {
        this.clientId = clientId;
    }
}