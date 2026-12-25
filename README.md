# Stremio Precache (AllDebrid)

Script Python autonome avec interface web pour préchauffer la bibliothèque Stremio vers AllDebrid.

## Fonctionnalités
- Lecture des titres et épisodes non vus de la bibliothèque Stremio.
- Priorité audio configurable (`FR`, `MULTI`, `VOST`, `VO`, `UNKNOWN`) avec détection des packs de saison (`VFF`, `VOF`, `FRA`, `FRE`, `SAISON`, `INTEGRALE`).
- Tri par seeders, déclassement des releases basse qualité (`CAM`, `TS`, `TC`, `TELESYNC`, `SCR`, `SAMPLE`) et quarantaine temporaire (`1 h`) sur `MAGNET_PROCESSING_COOLDOWN`.
- Tri dynamique des addons par latence mesurée, coupe-circuit (`10 min`) après `3` échecs sur les addons distants et arrêt immédiat du scan.
- Base SQLite en mode `WAL` et pilotage optionnel des conteneurs Docker locaux (démarrage étagé puis arrêt après `30 min` d'inactivité).

## Installation rapide
1. Copier `app.py` dans `/opt/stremio-precache/app.py`.
2. Copier `config.example.json` vers `/opt/stremio-precache/config.json` et renseigner vos identifiants.
3. Installer `systemd/stremio-precache.service` dans `/etc/systemd/system/` puis lancer `systemctl enable --now stremio-precache.service`.
