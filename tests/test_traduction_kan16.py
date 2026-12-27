from unittest import TestCase
from traduire_kan16 import traduire


class Traduction(TestCase):
    def test_commentaire(self):
        source = 'x = "CAP_001"  # ' + chr(0x627) + '\r\n'
        attendu = 'x = "CAP_001"  # Agadir\r\n'
        self.assertEqual(traduire(source, "producer/producer.py"), attendu)
        self.assertEqual(traduire(attendu, "producer/producer.py"), attendu)

    def test_chaine(self):
        source = 'x = "# 1. PostgreSQL ' + chr(0x627) + '"'
        self.assertEqual(traduire(source, "spark/consumer_etl.py"), source)
