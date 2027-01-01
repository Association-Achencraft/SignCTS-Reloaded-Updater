import datetime, json, unittest
from unittest import mock

import sncf

GARE = "87212027"
MAINTENANT = datetime.datetime.fromisoformat("2027-01-01T16:58:00+01:00")


def heures(nom, prevu, attendu, voie):
    texte = f"<Aimed{nom}Time>2027-01-01T{prevu}:00+01:00</Aimed{nom}Time>" if prevu else ""
    texte += f"<Expected{nom}Time>2027-01-01T{attendu}:00+01:00</Expected{nom}Time>" if attendu else ""
    return texte + (f"<{nom}PlatformName>{voie}</{nom}PlatformName>" if voie else "")


def trajet(origine="Paris Est", destination="Saverne", categorie="regionalRail", depart=None, arrivee=None,
           annule=False, gare=GARE, balise="EstimatedCall"):
    return (
        f"<EstimatedVehicleJourney><OriginName>{origine}</OriginName><DestinationName>{destination}</DestinationName>"
        f"<ProductCategoryRef>FR:TypeOfProductCategory::{categorie}::</ProductCategoryRef>"
        + ("<Cancellation>true</Cancellation>" if annule else "")
        + f"<EstimatedCalls><{balise}><StopPointRef>FR:ScheduledStopPoint::{gare}</StopPointRef>"
        + (heures("Arrival", *arrivee) if arrivee else "")
        + (heures("Departure", *depart) if depart else "")
        + f"</{balise}></EstimatedCalls></EstimatedVehicleJourney>"
    )


def flux(*trajets):
    return f'<Siri xmlns="http://www.siri.org.uk/siri">{"".join(trajets)}</Siri>'.encode("utf-8")


def panneau(cle, *trajets):
    sens, gare, quai = sncf.lire_cle(cle)
    return sncf.panneau(sncf.lire_flux(flux(*trajets), {gare}), sens, gare, quai, MAINTENANT)


class FauxRedis(dict):
    def keys(self):
        return [k.encode() for k in super().keys()]

    def set(self, cle, valeur, xx=False):
        if not xx or cle in self:
            self[cle] = valeur


class TestCles(unittest.TestCase):
    def test_formats(self):
        self.assertEqual(sncf.lire_cle("SNCF_87212027"), ("depart", GARE, None))
        self.assertEqual(sncf.lire_cle("SNCF_87212027_4"), ("depart", GARE, "4"))
        self.assertEqual(sncf.lire_cle("SNCFA_87212027_2B"), ("arrivee", GARE, "2B"))
        for cle in ("230", "FLUO_LHSEB_230", "SNCF_123", "SNCF_87212027_"):
            self.assertIsNone(sncf.lire_cle(cle))


class TestPanneau(unittest.TestCase):
    def test_retard(self):
        p = panneau("SNCF_87212027", trajet(depart=("16:54", "16:59", "4")))
        self.assertEqual(p, {"type": "train", "sens": "depart", "quai": None, "passages": [{
            "ligne": "TER", "destination": "Saverne", "heure": "01/01/2027 16:59:00",
            "prevu": "01/01/2027 16:54:00", "voie": "4", "supprime": False, "aeroport": False}]})

    def test_annule_garde_heure_prevue(self):
        t = panneau("SNCF_87212027", trajet(depart=("17:14", "17:30", None), annule=True))["passages"][0]
        self.assertTrue(t["supprime"])
        self.assertEqual(t["heure"], "01/01/2027 17:14:00")
        self.assertIsNone(t["voie"])

    def test_annule_sans_heure_ignore(self):
        self.assertEqual(panneau("SNCF_87212027", trajet(annule=True))["passages"], [])

    def test_par_voie_et_changement_de_voie(self):
        avant, apres = trajet(depart=("17:00", "17:00", "4")), trajet(depart=("17:00", "17:00", "8"))
        sans_voie = trajet(depart=("17:05", "17:05", None))
        self.assertEqual(len(panneau("SNCF_87212027_4", avant, sans_voie)["passages"]), 1)
        self.assertEqual(panneau("SNCF_87212027_4", apres, sans_voie)["passages"], [])
        self.assertEqual(len(panneau("SNCF_87212027_8", apres, sans_voie)["passages"]), 1)

    def test_voie_sans_casse(self):
        self.assertEqual(len(panneau("SNCF_87212027_2b", trajet(depart=("17:00", "17:00", "2B")))["passages"]), 1)

    def test_terminus_origine_et_passage(self):
        terminus = trajet(origine="Haguenau", destination="Strasbourg", arrivee=("17:20", "17:20", "4"))
        origine = trajet(origine="Strasbourg", destination="Sélestat", depart=("17:00", "17:00", "8"))
        passage = trajet(destination="Frankfurt am Main Hbf", categorie="highSpeedRail",
                         arrivee=("17:05", "17:10", "2"), depart=("17:11", "17:16", "2"))
        departs = panneau("SNCF_87212027", terminus, origine, passage)["passages"]
        arrivees = panneau("SNCFA_87212027", terminus, origine, passage)["passages"]
        self.assertEqual([t["destination"] for t in departs], ["Sélestat", "Frankfurt am Main Hbf"])
        self.assertEqual([t["destination"] for t in arrivees], ["Paris Est", "Haguenau"])
        self.assertEqual(arrivees[0]["ligne"], "TGV")

    def test_tri_passes_et_limite(self):
        trajets = [trajet(depart=(f"17:{m:02}", f"17:{m:02}", None)) for m in range(20, 0, -1)]
        trajets.append(trajet(depart=("16:50", "16:57", "1")))
        trajets.append(trajet(depart=("16:50", "17:30", "1"), gare="87000000"))
        p = panneau("SNCF_87212027", *trajets)["passages"]
        self.assertEqual(len(p), 10)
        self.assertEqual(p[0]["heure"], "01/01/2027 17:01:00")

    def test_types(self):
        for categorie, attendu in (("highSpeedRail", "TGV"), ("longDistance", "IC"), ("railReplacementCoach", "CAR"),
                                   ("local", "TER"), ("inconnu", "TER")):
            p = panneau("SNCF_87212027", trajet(categorie=categorie, depart=("17:00", "17:00", None)))
            self.assertEqual(p["passages"][0]["ligne"], attendu)

    def test_arret_deja_enregistre(self):
        p = panneau("SNCF_87212027", trajet(depart=("17:00", "17:00", "1"), balise="RecordedCall"))
        self.assertEqual(len(p["passages"]), 1)


class TestViaMolsheim(unittest.TestCase):
    def destination(self, cle, *gares, origine="Strasbourg", destination="Sélestat"):
        arrets = "".join(
            f"<EstimatedCall><StopPointRef>FR:ScheduledStopPoint::{g}</StopPointRef>"
            + heures("Arrival", "17:30", "17:30", None) + heures("Departure", "17:31", "17:31", None)
            + "</EstimatedCall>" for g in gares)
        t = (f"<EstimatedVehicleJourney><OriginName>{origine}</OriginName><DestinationName>{destination}"
             f"</DestinationName><EstimatedCalls>{arrets}</EstimatedCalls></EstimatedVehicleJourney>")
        return panneau(cle, t)["passages"][0]["destination"]

    def test_depart(self):
        self.assertEqual(self.destination("SNCF_87212027", GARE, "87214577", "87214056"), "Sélestat via Molsheim")
        self.assertEqual(self.destination("SNCF_87212027", GARE, "87214056"), "Sélestat")

    def test_molsheim_deja_passe(self):
        self.assertEqual(self.destination("SNCF_87214510", GARE, "87214577", "87214510", "87214056"), "Sélestat")
        self.assertEqual(self.destination("SNCF_87214577", GARE, "87214577", "87214056"), "Sélestat")

    def test_arrivee(self):
        self.assertEqual(self.destination("SNCFA_87212027", "87214056", "87214577", GARE, origine="Sélestat",
                                          destination="Strasbourg"), "Sélestat via Molsheim")
        self.assertEqual(self.destination("SNCFA_87212027", "87214056", GARE, origine="Sélestat",
                                          destination="Strasbourg"), "Sélestat")

    def test_autre_destination(self):
        self.assertEqual(self.destination("SNCF_87212027", GARE, "87214577", destination="Saint-Dié-des-Vosges"),
                         "Saint-Dié-des-Vosges")


class TestAeroport(unittest.TestCase):
    def aeroport(self, cle, *gares, saute=None):
        arrets = "".join(
            f"<EstimatedCall><StopPointRef>FR:ScheduledStopPoint::{g}</StopPointRef>"
            + ("<Cancellation>true</Cancellation>" if g == saute else "")
            + heures("Arrival", "17:30", "17:30", None) + heures("Departure", "17:31", "17:31", None)
            + "</EstimatedCall>" for g in gares)
        t = f"<EstimatedVehicleJourney><EstimatedCalls>{arrets}</EstimatedCalls></EstimatedVehicleJourney>"
        return panneau(cle, t)["passages"][0]["aeroport"]

    def test_depart(self):
        self.assertTrue(self.aeroport("SNCF_87212027", GARE, "87214528", "87214577"))
        self.assertFalse(self.aeroport("SNCF_87212027", "87214528", GARE))

    def test_arrivee(self):
        self.assertTrue(self.aeroport("SNCFA_87212027", "87214577", "87214528", GARE))
        self.assertFalse(self.aeroport("SNCFA_87212027", GARE, "87214528"))

    def test_arret_supprime(self):
        self.assertFalse(self.aeroport("SNCF_87212027", GARE, "87214528", "87214577", saute="87214528"))


class TestActualiser(unittest.TestCase):
    def test_sans_panneau_sncf_pas_de_telechargement(self):
        with mock.patch("sncf.requests.get") as get:
            sncf.actualiser(FauxRedis({"230": "x"}))
        get.assert_not_called()

    def test_ne_touche_pas_a_la_cts(self):
        r = FauxRedis({"230": "x", "SNCF_87212027": "vide"})
        with mock.patch("sncf.requests.get") as get:
            get.return_value.content = flux()
            sncf.actualiser(r)
        self.assertEqual(r["230"], "x")
        self.assertEqual(json.loads(r["SNCF_87212027"])["passages"], [])

    def test_flux_illisible_garde_les_horaires(self):
        r = FauxRedis({"SNCF_87212027": "ancien"})
        with mock.patch("sncf.requests.get") as get, mock.patch("sncf.redis.Redis", return_value=r), \
                mock.patch("sncf.time.sleep", side_effect=KeyboardInterrupt):
            get.return_value.content = b"<Siri"
            with self.assertRaises(KeyboardInterrupt):
                sncf.boucle()
        self.assertEqual(r["SNCF_87212027"], "ancien")


if __name__ == "__main__":
    unittest.main()
