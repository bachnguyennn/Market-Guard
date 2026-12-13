import gzip

from marketguard import kumo_replay as replay


def test_quote_packets_keep_original_source_rows_and_interval(tmp_path, monkeypatch):
    path = tmp_path / "quotes.csv.gz"
    start = replay.START_US
    end = start + replay.MINUTES * 60_000_000
    with gzip.open(path, "wt") as output:
        output.write("symbol,local_timestamp,bid_price,ask_price\n")
        for row in [
            f"BTC-USD,{start - 1},99,100",
            f"BTC-USD,{start},99,100",
            f"BTC-USD,{start},101,100",
            f"BTC-USD,{end - 1},98,100",
            f"BTC-USD,{end},99,100",
        ]:
            output.write(row + "\n")
    monkeypatch.setattr(replay, "PACKET_SIZE", 1)
    packets = list(replay.packets(path, "quote"))
    assert [len(packet) for packet in packets] == [1, 1]
    assert [packet[0]["source_row"] for packet in packets] == [2, 4]
