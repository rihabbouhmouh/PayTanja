"""Run separately with dashboard dependencies installed."""
from unittest.mock import patch

from streamlit.testing.v1 import AppTest

from test_dashboard import add, fixture


def main():
    def fake_poll(state, *_):
        from datetime import datetime, timezone
        if not state.rows():
            add(state, fixture())
            add(state, fixture("montant_anormal", score=0.9, city="Rabat"))
        state.last_poll = datetime.now(timezone.utc)

    with patch("dashboard.live.poll_alerts", fake_poll):
        app = AppTest.from_file("../dashboard/app.py", default_timeout=20).run()
        assert not app.exception, app.exception
        assert app.metric[0].value == "2" and app.metric[1].value == "2"
        assert len(app.dataframe[0].value) == 2
        app.multiselect(key="rule_filter").set_value(["rafale"]).run()
        assert not app.exception and len(app.dataframe[0].value) == 1
        app.slider(key="score_filter").set_value(0.1).run()
        assert not app.exception and not app.dataframe
        app.toggle[0].set_value(False).run()
        assert not app.exception and any("pause" in e.value for e in app.info)
        print("PASS Streamlit dashboard, metrics, filters and pause")
    with patch("dashboard.live.poll_alerts", side_effect=RuntimeError("Kafka unavailable")):
        app = AppTest.from_file("../dashboard/app.py", default_timeout=20).run()
        assert not app.exception and any("Kafka unavailable" in e.value for e in app.error)
        print("PASS Kafka failure displayed without crashing")


if __name__ == "__main__":
    main()
