from unittest.mock import Mock, patch

from trading_server.tiger import TigerBroker


def test_tiger_one_second_starts_at_exact_sdk_ticket(tmp_path):
    broker = TigerBroker.__new__(TigerBroker)
    broker.dry_run = False
    broker.ioc_cancel_after_seconds = 1
    broker.ioc_journal = None
    broker.ioc_journal_path = tmp_path / "ioc.sqlite3"
    broker.resolve_account = lambda _: "TEST"
    clock = [10.]
    def advance(seconds):
        clock[0] += seconds
    def submit(command, *, before_submit, on_ticket):
        assert before_submit() is None
        advance(2.5)
        on_ticket(77)
        advance(.15)
        return 77
    broker.place_limit_order = submit
    def details(**kwargs):
        advance(.4)
        return [{"id": 77}, {"id": 76}]
    broker._get_open_orders_for_cancel = details
    writes = []
    broker._trade_client = Mock()
    broker._trade_client.cancel_order.side_effect = lambda **kw: writes.append((clock[0], kw))
    with patch("trading_server.tiger.time.monotonic", lambda: clock[0]), patch("trading_server.tiger.time.sleep", advance):
        broker.place_limit_order_ioc({"symbol":"DEMO", "command_id":"sample"})
    assert writes == [(13.5, {"account":"TEST", "id":77})]


def test_tiger_restart_uses_the_saved_ticket_and_remaining_interval(tmp_path):
    from trading_server.tiger_ioc import TigerIocJournal
    broker = TigerBroker.__new__(TigerBroker)
    broker.dry_run = False
    broker.ioc_journal_path = tmp_path / "ioc.sqlite3"
    ledger = TigerIocJournal(broker.ioc_journal_path)
    cmd = {"command_id":"c", "symbol":"DEMO", "account_id":"UI", "qty_shares":1, "limit_price":"2", "side":"BUY"}
    ledger.reserve("A",cmd)
    ledger.acknowledge("A","c",77,101)
    broker.resolve_account = lambda _: "A"
    broker._get_open_orders_for_cancel = lambda **kwargs: [{"id":77}]
    broker._trade_client = Mock()
    t = [100.6]
    def advance(s):t[0] += s
    with patch("trading_server.tiger.time.time", lambda:t[0]), patch("trading_server.tiger.time.monotonic", lambda:t[0]), patch("trading_server.tiger.time.sleep",advance):
        broker.recover_ioc_deadlines()
        broker.recover_ioc_deadlines()
        assert t == [101]
    broker._trade_client.cancel_order.assert_called_once_with(account="A",id=77)
