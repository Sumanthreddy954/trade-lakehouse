import pytest

pytest.importorskip("confluent_kafka", reason="needs the Kafka library, but not Kafka itself")

from lakehouse.live import broker, commands, recording  # noqa: E402


def test_a_failed_clean_up_does_not_lose_the_recording(tmp_path, monkeypatch, capsys):
    class Reader:
        def __init__(self, *_): pass
        def __enter__(self): return self
        def __exit__(self, *_): pass
        def ends(self): return {}
        def read_to(self, _): return []

    def refuse(*_):
        raise broker.KafkaUnavailable("no")

    monkeypatch.setattr(broker, "send_all", lambda *_: None)
    monkeypatch.setattr(broker, "Reader", Reader)
    monkeypatch.setattr(broker, "delete_topics", refuse)
    monkeypatch.setattr(recording, "save", lambda *_: (tmp_path / "saved").touch())
    commands.run_record("nowhere")
    assert (tmp_path / "saved").exists()
    assert "could not be deleted" in capsys.readouterr().out
