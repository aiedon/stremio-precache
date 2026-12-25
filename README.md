# Stremio Precache

[Français](#français) | [English](#english)

![Interface web](docs/screenshot.png)

---

## Français

Outil Python léger qui prépare vos films et séries dans AllDebrid chaque jour à l'heure choisie. L'objectif est d'offrir un accès immédiat aux flux depuis n'importe quel addon qui lit votre bibliothèque AllDebrid. Il interroge aussi bien des sources distantes que des conteneurs Docker hébergés sur la même machine.

### Points clés
- Repère les œuvres suivies et les prochains épisodes à voir.
- Pilote les services Docker locaux (lancement progressif puis extinction après `30 min` sans activité).
- Classe les pistes audio selon vos préférences et reconnaît les intégrales de saison.
- Privilégie les torrents actifs, écarte les copies médiocres et met de côté `1 h` les liens en attente chez le débrideur.
- Classe les sources selon leur réactivité, suspend `10 min` un serveur distant instable après `3` erreurs et stoppe un cycle à la demande.
- Stockage SQLite `WAL` sauvegardé à `02:55` avec contrôle d'intégrité.

### Mise en route
1. Placer `app.py` dans `/opt/stremio-precache/`.
2. Dupliquer `config.example.json` en `config.json` avec vos accès et adresses d'addons.
3. Copier les fichiers du dossier `systemd/` vers `/etc/systemd/system/`.
4. Lancer `systemctl enable --now stremio-precache.service stremio-precache-backup.timer`.

---

## English

Lightweight Python utility with a web dashboard that prepares your Stremio watchlist on AllDebrid on a daily schedule. The goal is fast playback from any addon reading your AllDebrid library. It works with remote endpoints as well as local Docker containers on the same host.

### Highlights
- Finds tracked titles and upcoming unwatched episodes.
- Orchestrates local Docker containers (staged boot and shutdown after `30 min` idle).
- Applies custom audio priority and detects full-season packs.
- Prefers seeded torrents, pushes low-grade rips down, and skips cooling hashes for `1 h`.
- Orders endpoints by response speed, pauses failing remote hosts for `10 min` after `3` errors, and cancels scans right away.
- Uses `WAL` SQLite storage with a verified `02:55` backup timer.

### Setup
1. Copy `app.py` into `/opt/stremio-precache/`.
2. Copy `config.example.json` to `config.json` with your keys and addon endpoints.
3. Place the units from `systemd/` inside `/etc/systemd/system/`.
4. Run `systemctl enable --now stremio-precache.service stremio-precache-backup.timer`.

## Licence / License

[MIT](LICENSE)
