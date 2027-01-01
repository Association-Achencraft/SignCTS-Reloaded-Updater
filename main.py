import redis, requests, json, sched, time, datetime, os, re, threading
import sncf
from dotenv import load_dotenv

load_dotenv()
s = sched.scheduler(time.time, time.sleep)


def useRegex(input):
    pattern = re.compile(r"[0-9]+[a-zA-Z]", re.IGNORECASE)
    return pattern.fullmatch(input)


def actualiser(sc):
    print("actualise - "+time.strftime("%Y-%m-%d %H:%M:%S", time.localtime()))

    IDSAE = []
    path = os.getenv("URL")

    #Lecture des IDSAE dans REDIS
    r = redis.Redis(host=os.getenv("REDIS_HOST"), port=os.getenv("REDIS_PORT"), password=os.getenv("REDIS_PASS"))
    for idsae in r.keys():
        if sncf.est_cle_sncf(idsae.decode("utf-8")):
            continue
        IDSAE.append(idsae.decode("utf-8"))
        path = path + "MonitoringRef="+idsae.decode("utf-8")+"&"
    path = path[:-1]



    if len(IDSAE) > 0:

        #Requete OpenData
        req = requests.get(path, auth=(os.getenv("TOKEN"), ''))

        #Nettoyage des données
        #MonitoredStopVisit est absent quand aucun arrêt n'a de passage
        data = req.json()['ServiceDelivery']['StopMonitoringDelivery'][0].get('MonitoredStopVisit', [])
        my_data = {}


        for passage in data:
            idsae = passage['MonitoringRef']

            #Un arrêt demandé sans lettre (230) revient avec le code de ses quais (230C, 230D...)
            #Si le quai est aussi demandé par son nom (GACEN_09), MonitoringRef contient ce nom : seul StopCode garde 230C
            #On range donc le passage sous le nom, le quai ET l'arrêt
            quai = passage.get('StopCode') or idsae
            cles = {idsae, quai}
            if useRegex(quai):
                cles.add(quai[:-1])

            for cle in cles:
                if not cle in my_data:
                    my_data[cle]={
                        "passages":[],
                    }

            ligne = passage['MonitoredVehicleJourney']['PublishedLineName']
            destination = passage['MonitoredVehicleJourney']['DestinationName']
            heure = passage['MonitoredVehicleJourney']['MonitoredCall']['ExpectedDepartureTime']
            
            
            try:
                dt = datetime.datetime.fromisoformat(heure)
            except ValueError:
                print(f"Heure illisible pour {idsae} : {heure!r}")
                continue
            mytime = dt.strftime("%d/%m/%Y %H:%M:%S")

            for cle in cles:
                my_data[cle]['passages'].append({
                    "ligne":ligne,
                    "destination":destination,
                    "heure":mytime
                })

        # print(my_data)


        #Ecriture des données sur REDIS
        for idsae in r.keys():
            my_idsae = idsae.decode("utf-8")
            if sncf.est_cle_sncf(my_idsae):
                continue
            if my_idsae in my_data:
                r.set(my_idsae,json.dumps(my_data[my_idsae]))
            else:
                r.set(idsae,'')

    sc.enter(int(os.getenv("UPDATE_INTERVAL")), 1, actualiser, (sc,))



threading.Thread(target=sncf.boucle, daemon=True).start()
s.enter(1, 1, actualiser, (s,))
s.run()