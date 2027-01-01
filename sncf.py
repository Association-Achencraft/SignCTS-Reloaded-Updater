import datetime, io, json, os, re, time
import xml.etree.ElementTree as ET

import redis, requests

FLUX = "https://proxy.transport.data.gouv.fr/resource/sncf-siri-lite-estimated-timetable"
NS = "{http://www.siri.org.uk/siri}"
CLE = re.compile(r"(SNCFA?)_([0-9]{8})(?:_([0-9a-zA-Z]{1,4}))?")
TYPES = {
    "highSpeedRail": "TGV",
    "longDistance": "IC",
    "interregionalRail": "IC",
    "crossCountryRail": "IC",
    "regionalCoach": "CAR",
    "railReplacementCoach": "CAR",
}
NB_TRAINS = 10
MOLSHEIM = "87214577"
AEROPORT = "87214528"


def est_cle_sncf(cle):
    return cle.startswith(("SNCF_", "SNCFA_"))


def lire_cle(cle):
    m = CLE.fullmatch(cle)
    if m is None:
        return None
    return ("arrivee" if m[1] == "SNCFA" else "depart"), m[2], m[3]


def lire_passage(trajet, arret, sens):
    nom = "Arrival" if sens == "arrivee" else "Departure"
    prevu = arret.findtext(f"{NS}Aimed{nom}Time")
    attendu = arret.findtext(f"{NS}Expected{nom}Time") or prevu
    prevu = prevu or attendu
    if prevu is None:
        return None

    supprime = (
        trajet.findtext(f"{NS}Cancellation") == "true"
        or arret.findtext(f"{NS}Cancellation") == "true"
        or arret.findtext(f"{NS}{nom}Status") == "cancelled"
    )
    categorie = (trajet.findtext(f"{NS}ProductCategoryRef") or "").rstrip(":").split(":")[-1]
    return {
        "ligne": TYPES.get(categorie, "TER"),
        "destination": trajet.findtext(f"{NS}{'OriginName' if sens == 'arrivee' else 'DestinationName'}") or "",
        "heure": datetime.datetime.fromisoformat(prevu if supprime else attendu),
        "prevu": datetime.datetime.fromisoformat(prevu),
        "voie": arret.findtext(f"{NS}{nom}PlatformName") or None,
        "supprime": supprime,
    }


def gare_de(arret):
    return (arret.findtext(f"{NS}StopPointRef") or "").split(":")[-1]


def lire_flux(contenu, gares):
    trains = {}
    for _, trajet in ET.iterparse(io.BytesIO(contenu)):
        if trajet.tag != f"{NS}EstimatedVehicleJourney":
            continue
        arrets = [a for balise in ("RecordedCall", "EstimatedCall") for a in trajet.iter(NS + balise)]
        codes = [gare_de(a) for a in arrets]
        for i, (arret, gare) in enumerate(zip(arrets, codes)):
            if gare not in gares:
                continue
            for sens in ("depart", "arrivee"):
                passage = lire_passage(trajet, arret, sens)
                if passage is None:
                    continue
                trajet_utile = slice(i + 1, None) if sens == "depart" else slice(i)
                if passage["destination"] == "Sélestat" and MOLSHEIM in codes[trajet_utile]:
                    passage["destination"] += " via Molsheim"
                passage["aeroport"] = any(
                    gare_de(a) == AEROPORT and a.findtext(f"{NS}Cancellation") != "true" for a in arrets[trajet_utile]
                )
                trains.setdefault((sens, gare), []).append(passage)
        trajet.clear()
    return trains


def panneau(trains, sens, gare, quai, maintenant):
    passages = [
        t for t in trains.get((sens, gare), [])
        if t["heure"] > maintenant
        and (quai is None or (t["voie"] or "").lower() == quai.lower())
    ]
    passages.sort(key=lambda t: t["heure"])
    return {
        "type": "train",
        "sens": sens,
        "quai": quai,
        "passages": [
            {
                **t,
                "heure": t["heure"].strftime("%d/%m/%Y %H:%M:%S"),
                "prevu": t["prevu"].strftime("%d/%m/%Y %H:%M:%S"),
            }
            for t in passages[:NB_TRAINS]
        ],
    }


def actualiser(r):
    cles = {}
    for cle in r.keys():
        cle = cle.decode("utf-8")
        infos = lire_cle(cle)
        if infos is not None:
            cles[cle] = infos
    if not cles:
        return

    reponse = requests.get(FLUX, timeout=30)
    reponse.raise_for_status()
    trains = lire_flux(reponse.content, {gare for _, gare, _ in cles.values()})
    maintenant = datetime.datetime.now(datetime.timezone.utc)
    for cle, (sens, gare, quai) in cles.items():
        r.set(cle, json.dumps(panneau(trains, sens, gare, quai, maintenant)), xx=True)
    print(f"actualise SNCF - {len(cles)} panneau(x)")


def boucle():
    intervalle = int(os.getenv("SNCF_UPDATE_INTERVAL", "120"))
    while True:
        try:
            r = redis.Redis(host=os.getenv("REDIS_HOST"), port=os.getenv("REDIS_PORT"), password=os.getenv("REDIS_PASS"))
            actualiser(r)
        except Exception as e:
            print(f"Erreur SNCF, les derniers horaires sont gardés : {e!r}")
        time.sleep(intervalle)
