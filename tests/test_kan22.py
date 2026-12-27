from unittest import TestCase
from unittest.mock import Mock, patch
from fastapi.testclient import TestClient
from api_kan22 import app
from kan22 import Service, consommation, VARIABLES

DONNEES = dict(sensor_id="CAP_001", instant="2026-12-07T01:12:00Z", mesures=[
    dict(timestamp="2026-12-06T23:15:00Z", pm2_5=12., pm10=20.),
    dict(timestamp="2026-12-07T00:30:00Z", pm2_5=16., pm10=22.)])


class Comparaison(TestCase):
    def setUp(self):
        self.r = Mock(nom="essai")
        self.r.version.return_value = "1"
        self.r.charger.return_value.feature_names_in_ = VARIABLES
        self.r.charger.return_value.predict.return_value = [15.]
        self.api = Service(self.r)
        self.flux = Service(self.r)
        self.client = TestClient(app)
        self.addCleanup(self.client.close)
        self.c = Mock()
        self.c.fetchall.return_value = [("CAP_001", m["timestamp"], m["pm2_5"], m["pm10"])
                                        for m in DONNEES["mesures"]]

    def envoyer(self, **modifs):
        with patch("api_kan22.service", return_value=self.api):
            return self.client.post("/predictions/h1", json={**DONNEES, **modifs})

    def lire(self):
        return consommation(self.c, "CAP_001", DONNEES["instant"], self.flux)

    def test_parite(self):
        rep = self.envoyer()
        self.assertEqual(rep.status_code, 200)
        self.assertEqual(rep.json(), self.lire())
        self.assertEqual(rep.json()["timestamp_h1"], "2026-12-07T01:00:00+00:00")

    def test_changement(self):
        self.assertEqual(self.envoyer().json(), self.lire())
        self.r.version.return_value = "2"
        self.r.charger.return_value.predict.return_value = [26.]
        rep = self.envoyer().json()
        self.assertEqual(rep, self.lire())
        self.assertEqual(rep["model_version"], "2")
        self.assertEqual(rep["predicted_pm25_h1"], 26.)
        self.assertEqual(self.r.charger.call_count, 4)

    def test_absence_apres_succes(self):
        self.assertEqual(self.envoyer().json(), self.lire())
        self.r.version.side_effect = LookupError()
        self.assertEqual(self.envoyer().status_code, 503)
        self.assertIsNone(self.lire())

    def test_incompatible(self):
        self.r.charger.return_value.feature_names_in_ = VARIABLES[:4]
        self.assertEqual(self.envoyer().status_code, 503)
        self.assertIsNone(self.lire())

    def test_invalide(self):
        self.assertEqual(self.envoyer(sensor_id="inconnu").status_code, 422)
        self.assertEqual(self.envoyer(instant="2026-12-07T01:00:00").status_code, 422)
        self.assertEqual(self.envoyer(instant="2026-12-07T03:00:00Z").status_code, 422)
        self.assertEqual(self.envoyer(mesures=DONNEES["mesures"]*2).status_code, 422)
        self.r.version.assert_not_called()
