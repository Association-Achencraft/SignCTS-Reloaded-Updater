# Panneaux SNCF - design

Statut : à valider

## But

Afficher sur des panneaux Minecraft les prochains départs ou les prochaines arrivées de trains, pour une gare entière ou pour une seule voie, à côté des panneaux CTS existants.

## Approches

1. **Dans le script Python actuel (choisie par Lucas).** Un seul programme, le plugin lit Redis comme aujourd'hui. Le script doit isoler les erreurs SNCF des mises à jour CTS.
2. Dans un second script. Mieux isolé, mais deux programmes à faire tourner.
3. Dans le plugin. Pas de Python, mais le serveur Minecraft lirait lui-même un fichier de 14 Mo.

## Source

Flux SIRI Lite public de la SNCF, sans clé :
`https://proxy.transport.data.gouv.fr/resource/sncf-siri-lite-estimated-timetable`

Constaté le 01/01/2027 :

- environ 14 Mo par lecture, servi non compressé ;
- heure prévue, heure attendue, origine, destination et suppression disponibles, pour les départs et les arrivées ;
- à Strasbourg, voie connue seulement pour les départs proches (environ 20 minutes) ;
- noms de voie courts : chiffres et lettres (`4`, `30`, `2B`), quelques rares noms longs dans d'autres gares (`Hall 1`) ;
- gares identifiées par un code à 8 chiffres (Strasbourg : `87212027`).

## Ce que voit le joueur

Quatre codes possibles (`SNCF_` pour les départs, `SNCFA_` pour les arrivées) :

| | Gare entière | Une seule voie (ici la 4) |
|---|---|---|
| Départs | `SNCF_87212027` | `SNCF_87212027_4` |
| Arrivées | `SNCFA_87212027` | `SNCFA_87212027_4` |

Ils sont acceptés par `/cts create`, `/cts modify` et l'écriture directe sur un panneau.

Gare, mode DOUBLE :

    Départs                     16:58
    TER Saverne           [4]   16:59
    TER Sélestat          [8]   17:00
    TGV Bruxelles-Midi    [1]   17:01

Gare, mode SOLO, sans destination faute de place :

    Départs
    TER   [4]   16:59
    TER   [8]   17:00
    TGV   [1]   17:01

Voie, mode DOUBLE :

    Voie 4                      16:58
    TER Saverne                 16:59

Voie, mode SOLO :

    Voie 4
    TER         16:59

Arrivées, mode DOUBLE, avec la provenance à la place de la destination :

    Arrivées                    16:58
    TGV Paris Est         [2]   17:10
    TER Haguenau          [4]   17:20

Arrivées, mode SOLO : comme les départs, avec le titre « Arrivées ».
Arrivées sur une voie : titre « Arrivées voie 4 », sans la colonne voie.

Règles, valables pour les départs et les arrivées :

- L'heure affichée est l'heure attendue, donc retard compris. Elle est en couleur `retard` si le train a au moins 1 minute de retard.
- Un train annulé reste affiché jusqu'à son heure prévue : destination (ou provenance) en rouge et « annulé » au bout de la ligne, après l'heure prévue. La voie n'est pas affichée, pour laisser la place. Exemple : `TER Saales        17:14 annulé`.
- En mode SOLO, sans destination, c'est « annulé » qui est en rouge : `TER 17:14 annulé`.
- La voie est entre crochets : `[4]`.
- Sans voie connue, l'emplacement reste vide.
- Une destination ou une provenance trop longue est coupée avec un point, comme aujourd'hui.
- Gare sans train à venir : « Indisponible ».
- Voie sans train annoncé : « Aucun départ » ou « Aucune arrivée ». Un train n'apparaît sur sa voie que lorsque la SNCF la publie, et change de panneau si la voie change.
- Un train annulé ou sans voie connue n'apparaît que sur le panneau de la gare, sauf si la SNCF donne encore sa voie.
- Un train en terminus à la gare n'apparaît que dans les arrivées, un train au départ de la gare que dans les départs, un train de passage dans les deux.
- Les cars de remplacement ou régionaux sont affichés avec le type `CAR`.

Types affichés : `TGV` (highSpeedRail, ICE compris), `IC` (longDistance, interregionalRail, crossCountryRail), `CAR` (regionalCoach, railReplacementCoach), `TER` pour tout le reste.

## Script Python

- Les clés `SNCF_*` et `SNCFA_*` ne sont plus envoyées à la CTS ni vidées par la partie CTS.
- S'il n'y a aucune de ces clés, le flux n'est pas téléchargé.
- Sinon il est lu toutes les `SNCF_UPDATE_INTERVAL` secondes (120 par défaut), une seule fois pour toutes les gares, départs et arrivées compris.
- Les trains sont triés par heure attendue (de départ ou d'arrivée selon la clé), les 10 prochains sont gardés par clé.
- Une clé avec voie ne garde que les trains de cette voie (voie de départ ou d'arrivée selon la clé), sans tenir compte des majuscules.
- Une erreur SNCF (réseau, réponse illisible) est écrite dans les logs. Les dernières données restent en place et la CTS continue.

Format dans Redis :

    {"type": "train", "sens": "depart", "quai": null, "passages": [
      {"ligne": "TER", "destination": "Saverne", "heure": "01/01/2027 16:59:00",
       "prevu": "01/01/2027 16:54:00", "voie": "4", "supprime": false}
    ]}

`sens` vaut `depart` ou `arrivee`. Pour une arrivée, `destination` contient la gare de provenance.
`quai` vaut `"4"` pour un panneau de voie. Une voie sans train annoncé a une liste `passages` vide.
`ligne`, `destination` et `heure` gardent le sens actuel. Les données CTS ne changent pas.

## Plugin

- Accepter `SNCFA?_[0-9]{8}(_[0-9A-Za-z]{1,4})?` dans `Commands.java` et `SignListener.java`.
- Dans `MySign.java`, utiliser l'affichage train quand `type` vaut `train`. L'affichage CTS et FLUO ne change pas.
- Nouvelles couleurs dans `config.yml` : `retard`, `annule` (rouge par défaut), `TGV`, `TER`, `IC`, `CAR`. Valeur par défaut dans le code si la config existante ne les contient pas.

## Hors périmètre

- Panneau pour une seule direction.
- Voies au nom long ou avec espace (`Hall 1`, `Zone Rose`).
- Départs et arrivées mélangés sur un même panneau.
- Recherche d'une gare par son nom.
- Affichage FLUO (heure au-delà de 60 minutes, couleurs, liste de noms).

## Vérification

- Python : tests sur un extrait du flux (retard, suppression, voie absente, changement de voie, terminus, train de passage, arrivées, flux en erreur), puis un essai avec le vrai flux et un faux Redis.
- Plugin : compilation et tests de la mise en forme, puis un essai en jeu par Lucas.

## Mes choix, à corriger si besoin

- Lecture toutes les 2 minutes : environ 10 Go téléchargés par jour. À 5 minutes, environ 4 Go.
- ICE affichés comme `TGV`, car le flux ne donne que « grande vitesse » dans le champ utilisé.
- Pour un train annulé, l'heure prévue reste visible avant « annulé ».
- Une voie par panneau : un quai avec deux voies demande deux panneaux.
- 10 trains gardés par panneau, pour que le panneau reste rempli entre deux lectures.
