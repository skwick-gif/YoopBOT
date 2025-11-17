import jpype
import jpype.imports
import os
import threading
from typing import Optional

_jvm_lock = threading.Lock()
_jvm_started = False


def start_jvm(classpath: Optional[str] = None) -> None:
    """Start the JVM if not already started. Optionally supply classpath to TwsApi.jar."""
    global _jvm_started
    with _jvm_lock:
        if jpype.isJVMStarted():
            _jvm_started = True
            return

        # Build classpath: include TwsApi.jar plus any local ibkr jars if present
        base = os.path.dirname(os.path.dirname(__file__))
        lib_dir = os.path.join(base, "lib")
        ibkr_dir = os.path.join(base, "ibkr")
        cp = []

        if classpath:
            cp.append(classpath)

        # add all jars from data_pipeline/lib
        if os.path.isdir(lib_dir):
            for f in os.listdir(lib_dir):
                if f.lower().endswith('.jar'):
                    cp.append(os.path.join(lib_dir, f))

        # also include any jars in data_pipeline/ibkr
        if os.path.isdir(ibkr_dir):
            for f in os.listdir(ibkr_dir):
                if f.lower().endswith('.jar'):
                    cp.append(os.path.join(ibkr_dir, f))

        # include common local protobuf jars if present on system (helps with TwsApi dependencies)
        common_protobuf_paths = [
            r"C:\TWS API\source\JavaClient\jars\protobuf-java-4.29.3.jar",
            r"C:\Jts\interil\jars\protobuf-java-3.25.6.jar",
        ]
        for p in common_protobuf_paths:
            if os.path.exists(p):
                cp.append(p)

        if cp:
            # remove duplicates while preserving order
            seen = set()
            cp_unique = []
            for p in cp:
                if p not in seen:
                    seen.add(p)
                    cp_unique.append(p)
            jpype.startJVM(classpath=cp_unique)
        else:
            jpype.startJVM()

        _jvm_started = True


def stop_jvm() -> None:
    """Stop the JVM if started."""
    global _jvm_started
    with _jvm_lock:
        if jpype.isJVMStarted():
            try:
                jpype.shutdownJVM()
            except Exception:
                pass
        _jvm_started = False


def get_connector(host: str = "127.0.0.1", port: int = 7497, client_id: int = 1):
    """Return a Python wrapper connector that uses JPype to talk to IBKR API.

    This builds a lightweight Python-side connector that creates a JProxy for
    `com.ib.client.EWrapper` and an `EClientSocket` instance (using
    `com.ib.client.EJavaSignal`) so we can receive callbacks directly into
    Python queues without compiling the local Java connector.
    """
    start_jvm()

    from jpype import JClass, JProxy
    import queue

    class PyIbkrConnector:
        def __init__(self, host, port, client_id):
                self.host = host
                self.port = int(port)
                self.client_id = int(client_id)
                self._historical_q = queue.Queue()
                self._data_q = queue.Queue()

                # callback handlers that push lines into simple queues
                def _call_attr(obj, *names):
                    for name in names:
                        if not name:
                            continue
                        if hasattr(obj, name):
                            attr = getattr(obj, name)
                            try:
                                return attr() if callable(attr) else attr
                            except Exception:
                                continue
                    return None

                def _to_float(val, default=0.0):
                    try:
                        return float(val)
                    except Exception:
                        return default

                def _to_int(val, default=0):
                    try:
                        return int(float(val))
                    except Exception:
                        return default

                def historicalData(*args):
                    if len(args) == 10:
                        reqId, date, open_, high, low, close, volume, count, wap, hasGaps = args
                    elif len(args) == 2:
                        reqId, bar = args
                        date = _call_attr(bar, 'time', 'date') or ''
                        open_ = _to_float(_call_attr(bar, 'open'))
                        high = _to_float(_call_attr(bar, 'high'))
                        low = _to_float(_call_attr(bar, 'low'))
                        close = _to_float(_call_attr(bar, 'close'))
                        volume = _to_int(_call_attr(bar, 'volume'))
                        count = _to_int(_call_attr(bar, 'count', 'barCount'))
                        wap = _to_float(_call_attr(bar, 'WAP', 'wap'))
                        hasGaps = _call_attr(bar, 'hasGaps') or ''
                    else:
                        return

                    line = f"HISTORICAL_DATA,{reqId},{date},{open_},{high},{low},{close},{volume},{count},{wap},{hasGaps}"
                    print(f"[BRIDGE DEBUG] historicalData payload: {line}")
                    self._historical_q.put(line)

                def historicalDataEnd(reqId, startDate, endDate):
                    line = f"HISTORICAL_DATA_END,{reqId},{startDate},{endDate}"
                    self._historical_q.put(line)

                def tickPrice(tickerId, field, price, canAutoExecute):
                    line = f"TICK_PRICE,{tickerId},{field},{price},{canAutoExecute}"
                    self._data_q.put(line)

                def tickSize(tickerId, field, size):
                    line = f"TICK_SIZE,{tickerId},{field},{size}"
                    self._data_q.put(line)


                def _safe_str(val):
                    if val is None:
                        return ''
                    try:
                        return str(val)
                    except Exception:
                        return ''

                def contractDetails_cb(reqId, contractDetails):
                    try:
                        contract = _call_attr(contractDetails, 'contract')
                    except Exception:
                        contract = None

                    def _contract_attr(obj, *names):
                        return _safe_str(_call_attr(obj, *names))

                    fields = {}
                    for key, value in [
                        ('conid', _contract_attr(contract, 'conid', 'm_conId')),
                        ('symbol', _contract_attr(contract, 'symbol', 'm_symbol')),
                        ('secType', _contract_attr(contract, 'secType', 'm_secType')),
                        ('exchange', _contract_attr(contract, 'exchange', 'm_exchange')),
                        ('primaryExch', _contract_attr(contract, 'primaryExch', 'm_primaryExch')),
                        ('currency', _contract_attr(contract, 'currency', 'm_currency')),
                        ('localSymbol', _contract_attr(contract, 'localSymbol', 'm_localSymbol')),
                        ('tradingClass', _contract_attr(contract, 'tradingClass', 'm_tradingClass')),
                        ('lastTradeDateOrContractMonth', _contract_attr(contract, 'lastTradeDateOrContractMonth', 'm_lastTradeDateOrContractMonth')),
                        ('multiplier', _contract_attr(contract, 'multiplier', 'm_multiplier')),
                        ('includeExpired', _contract_attr(contract, 'includeExpired', 'm_includeExpired')),
                    ]:
                        fields[key] = value

                    payload = ";".join(f"{k}={v}" for k, v in fields.items())
                    self._data_q.put(f"CONTRACT_DETAILS,{reqId},{payload}")
                
                def contractDetailsEnd(reqId):
                    self._data_q.put(f"CONTRACT_DETAILS_END,{reqId}")

                # Account/portfolio callbacks
                def accountSummary(reqId, account, tag, value, currency):
                    line = f"ACCOUNT_SUMMARY,{reqId},{account},{tag},{value},{currency}"
                    self._data_q.put(line)

                def accountSummaryEnd(reqId):
                    line = f"ACCOUNT_SUMMARY_END,{reqId}"
                    self._data_q.put(line)

                def updateAccountValue(key, value, currency, accountName):
                    line = f"UPDATE_ACCOUNT_VALUE,{key},{value},{currency},{accountName}"
                    self._data_q.put(line)

                def updatePortfolio(contract, position, marketPrice, marketValue, averageCost, unrealizedPNL, realizedPNL, accountName):
                    line = f"UPDATE_PORTFOLIO,{contract},{position},{marketPrice},{marketValue},{averageCost},{unrealizedPNL},{realizedPNL},{accountName}"
                    self._data_q.put(line)

                def position(account, contract, pos, avgCost):
                    line = f"POSITION,{account},{contract},{pos},{avgCost}"
                    self._data_q.put(line)

                def positionEnd():
                    line = "POSITION_END"
                    self._data_q.put(line)

                def accountDownloadEnd(accountName):
                    line = f"ACCOUNT_DOWNLOAD_END,{accountName}"
                    self._data_q.put(line)

                def updateAccountTime(timeStamp):
                    line = f"UPDATE_ACCOUNT_TIME,{timeStamp}"
                    self._data_q.put(line)

                # minimal wrapper implementation for EWrapper
                method_names = [
                    'tickPrice','tickSize','tickOptionComputation','tickGeneric','tickString','tickEFP',
                    'orderStatus','openOrder','openOrderEnd','updateAccountValue','updatePortfolio',
                    'updateAccountTime','accountDownloadEnd','nextValidId','contractDetails','bondContractDetails',
                    'contractDetailsEnd','execDetails','execDetailsEnd','updateMktDepth','updateMktDepthL2',
                    'updateNewsBulletin','managedAccounts','receiveFA','historicalData','scannerParameters',
                    'scannerData','scannerDataEnd','realtimeBar','currentTime','fundamentalData',
                    'deltaNeutralValidation','tickSnapshotEnd','marketDataType','commissionAndFeesReport','position',
                    'positionEnd','accountSummary','accountSummaryEnd','verifyMessageAPI','verifyCompleted',
                    'verifyAndAuthMessageAPI','verifyAndAuthCompleted','displayGroupList','displayGroupUpdated','error',
                    'connectionClosed','connectAck','positionMulti','positionMultiEnd','accountUpdateMulti','accountUpdateMultiEnd',
                    'securityDefinitionOptionalParameter','securityDefinitionOptionalParameterEnd','softDollarTiers','familyCodes',
                    'symbolSamples','historicalDataEnd','mktDepthExchanges','tickNews','smartComponents','tickReqParams',
                    'newsProviders','newsArticle','historicalNews','historicalNewsEnd','headTimestamp','histogramData',
                    'historicalDataUpdate','rerouteMktDataReq','rerouteMktDepthReq','marketRule','pnl','pnlSingle',
                    'historicalTicks','historicalTicksBidAsk','historicalTicksLast','tickByTickAllLast','tickByTickBidAsk',
                    'tickByTickMidPoint','orderBound','completedOrder','completedOrdersEnd','replaceFAEnd','wshMetaData',
                    'wshEventData','historicalSchedule','userInfo','currentTimeInMillis','orderStatusProtoBuf','openOrderProtoBuf',
                    'openOrdersEndProtoBuf','errorProtoBuf','execDetailsProtoBuf','execDetailsEndProtoBuf'
                ]

                class EWrapperImpl:
                    pass

                ew = EWrapperImpl()
                setattr(ew, 'historicalData', historicalData)
                setattr(ew, 'historicalDataEnd', historicalDataEnd)
                setattr(ew, 'tickPrice', tickPrice)
                setattr(ew, 'tickSize', tickSize)
                setattr(ew, 'contractDetails', contractDetails_cb)
                setattr(ew, 'contractDetailsEnd', contractDetailsEnd)
                # Account/portfolio
                setattr(ew, 'accountSummary', accountSummary)
                setattr(ew, 'accountSummaryEnd', accountSummaryEnd)
                setattr(ew, 'updateAccountValue', updateAccountValue)
                setattr(ew, 'updatePortfolio', updatePortfolio)
                setattr(ew, 'position', position)
                setattr(ew, 'positionEnd', positionEnd)
                setattr(ew, 'accountDownloadEnd', accountDownloadEnd)
                setattr(ew, 'updateAccountTime', updateAccountTime)
                for name in method_names:
                    if not hasattr(ew, name):
                        setattr(ew, name, (lambda *args, _n=name: None))

                # Better error handling: capture error callbacks into data queue for visibility
                def _err_cb(*args):
                    try:
                        msg = f"IB_ERROR:{args}"
                        print(f"[BRIDGE DEBUG] Error callback: {msg}")
                        self._data_q.put(msg)
                    except Exception as e:
                        print(f"[BRIDGE DEBUG] Failed to queue error: {e}")

                setattr(ew, 'error', _err_cb)

                self._proxy = JProxy('com.ib.client.EWrapper', inst=ew)
                EJavaSignal = JClass('com.ib.client.EJavaSignal')
                EClientSocket = JClass('com.ib.client.EClientSocket')
                self._signal = EJavaSignal()
                self._client = EClientSocket(self._proxy, self._signal)
                self._reader = None
                self._reader_thread = None

        def connect(self):
            self._client.eConnect(self.host, self.port, self.client_id)
            self._ensure_reader()

        def disconnect(self):
            try:
                self._client.eDisconnect()
            except Exception:
                pass

        def isConnected(self):
            try:
                return bool(self._client.isConnected())
            except Exception:
                return False

        def requestHistoricalData(self, reqId, contract, endDateTime,
                                   durationStr, barSizeSetting, whatToShow,
                                   useRTH, formatDate, keepUpToDate=False, chartOptions=None):
            if contract is None:
                contract = self._createContract('')
            self._client.reqHistoricalData(int(reqId), contract, endDateTime, durationStr, barSizeSetting, whatToShow, int(useRTH), int(formatDate), bool(keepUpToDate), chartOptions)

        def cancelHistoricalData(self, reqId):
            try:
                self._client.cancelHistoricalData(int(reqId))
            except Exception:
                pass

        def requestMarketData(self, reqId, contract, snapshot=False):
            self._client.reqMktData(int(reqId), contract, '', bool(snapshot), False, None)

        def cancelMarketData(self, reqId):
            try:
                self._client.cancelMktData(int(reqId))
            except Exception:
                pass

        def hasHistoricalData(self):
            return not self._historical_q.empty()

        def getNextHistoricalData(self):
            return self._historical_q.get()

        def hasData(self):
            return not self._data_q.empty()

        def getNextData(self):
            return self._data_q.get()

        def _ensure_reader(self):
            if self._reader_thread and self._reader_thread.is_alive():
                return

            try:
                EReader = JClass('com.ib.client.EReader')
                self._reader = EReader(self._client, self._signal)
            except Exception as exc:
                print(f"[BRIDGE DEBUG] Failed to create EReader: {exc}")
                return

            try:
                self._reader.start()

                def _reader_loop():
                    import time
                    while True:
                        try:
                            self._signal.waitForSignal()
                            self._reader.processMsgs()
                        except Exception:
                            if not self.isConnected():
                                break
                            time.sleep(0.1)

                self._reader_thread = threading.Thread(target=_reader_loop, daemon=True)
                self._reader_thread.start()
            except AttributeError:
                # Older API builds may not expose start(); fall back to manual loop.
                def _reader_loop():
                    import time
                    while True:
                        try:
                            self._reader.processMsgs()
                        except Exception:
                            if not self.isConnected():
                                break
                            time.sleep(0.1)

                self._reader_thread = threading.Thread(target=_reader_loop, daemon=True)
                self._reader_thread.start()
            except Exception as exc:
                print(f"[BRIDGE DEBUG] Failed to start EReader thread: {exc}")

        def _createContract(self, symbol: str):
            Contract = JClass('com.ib.client.Contract')
            c = Contract()
            try:
                setattr(c, 'symbol', symbol)
                setattr(c, 'secType', 'STK')
                setattr(c, 'exchange', 'SMART')
                setattr(c, 'currency', 'USD')
                if hasattr(c, 'primaryExch'):
                    setattr(c, 'primaryExch', 'NASDAQ')
            except Exception:
                try:
                    c.symbol(symbol)
                    c.secType('STK')
                    c.exchange('SMART')
                    c.currency('USD')
                    if hasattr(c, 'primaryExch'):
                        c.primaryExch('NASDAQ')
                except Exception:
                    pass
            return c

    return PyIbkrConnector(host, port, client_id)
