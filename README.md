# Stremio Precache (AllDebrid)

[Français](#français) | [English](#english)

---

## Français

Script Python autonome avec interface web intégrée pour précharger la bibliothèque Stremio vers AllDebrid. Il prend en charge aussi bien les addons distants que les addons Stremio exécutés en conteneurs Docker locaux sur la même machine.
Programmé pour être exécuté tous les jours à une heure précise

### Fonctionnalités
- Lecture des titres et des épisodes non vus de la bibliothèque Stremio.
- Utilisation d'addons Stremio hébergés en conteneurs Docker locaux sur la même machine (ainsi que d'addons distants), avec démarrage étagé (dépendances puis agrégateur type `aiostreams`) avant le scan et arrêt automatique après `30 min` d'inactivité.
- Ordre de priorité audio configurable (`FR`, `MULTI`, `VOST`, `VO`, `UNKNOWN`) avec détection des packs de saison (`VFF`, `VOF`, `FRA`, `FRE`, `SAISON`, `INTEGRALE`).
- Tri par nombre de seeders, déclassement des releases basse qualité (`CAM`, `TS`, `TC`, `TELESYNC`, `SCR`, `SAMPLE`) et quarantaine temporaire (`1 h`) sur `MAGNET_PROCESSING_COOLDOWN`.
- Tri dynamique des addons par latence mesurée, coupe-circuit (`10 min`) après `3` échecs consécutifs sur les addons distants et arrêt immédiat du scan.
- Base SQLite en mode `WAL`.

### Installation rapide
1. Copier `app.py` dans `/opt/stremio-precache/app.py`.
2. Copier `config.example.json` vers `/opt/stremio-precache/config.json` et renseigner vos identifiants (ainsi que les URLs locales ou distantes de vos addons).
3. Installer `systemd/stremio-precache.service` dans `/etc/systemd/system/`.
4. Activer et démarrer le service : `systemctl enable --now stremio-precache.service`.

---

## English

Self-hosted Python script with a built-in Web UI to pre-cache Stremio library items on AllDebrid. It supports both remote addons and Stremio addons running in local Docker containers on the same machine.

### Features
- Scans Stremio library items and expands unwatched series episodes.
- Supports Stremio addons hosted in local Docker containers on the same machine (alongside remote addons), with staged startup (dependencies first, then aggregator such as `aiostreams`) before each scan and automatic shutdown after `30 min` of inactivity.
- Configurable audio priority order (`FR`, `MULTI`, `VOST`, `VO`, `UNKNOWN`) with season pack detection (`VFF`, `VOF`, `FRA`, `FRE`, `SAISON`, `INTEGRALE`).
- Sorts candidates by seeder count, demotes low-quality releases (`CAM`, `TS`, `TC`, `TELESYNC`, `SCR`, `SAMPLE`), and quarantines hashes hitting `MAGNET_PROCESSING_COOLDOWN` for `1 h`.
- Dynamically sorts addons by measured latency, applies a `10 min` circuit breaker after `3` consecutive failures on remote addons, and supports immediate scan cancellation.
- Uses SQLite in `WAL` mode.

### Quick start
1. Copy `app.py` to `/opt/stremio-precache/app.py`.
2. Copy `config.example.json` to `/opt/stremio-precache/config.json` and fill in your credentials (plus your local or remote addon URLs).
3. Install `systemd/stremio-precache.service` into `/etc/systemd/system/`.
4. Enable and start the service: `systemctl enable --now stremio-precache.service`.

## License

Released under the [MIT License](LICENSE).
