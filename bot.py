"""
Bot Discord de Bienvenue
========================

Quand un nouveau membre rejoint le serveur :
  1. une carte de bienvenue (embed + image avec sa photo de profil et son
     pseudo) est postée dans le salon de bienvenue ;
  2. un message avec le bouton "🎉 Bienvenue fami" est posté dans le général :
     chaque personne peut cliquer une fois pour envoyer un autocollant (tiré au
     hasard parmi ceux configurés) qui mentionne le nouveau membre.
Quand un membre quitte le serveur, une carte « Au revoir » est postée dans le
salon des départs (s'il est configuré).

Commandes slash (/) :
    /bienvenue config   -> option : carte-salon, carte-texte, depart-salon, depart-texte, salon (général), message, draftbot, sticker-ajouter, sticker-retirer
    /bienvenue apercu   -> prévisualise la configuration actuelle

Annonce du Cinédimanche (jour et heure au choix, heure de Paris ; dimanche 12h par défaut) :
    /cine config        -> option : salon, film, effacer, annoncer
    /cine voir          -> affiche le film prévu et la configuration

Boîte à idées de streams (anonyme) :
    /idees config       -> salon où écrire les idées + forum où les publier
                           (ou désactiver la boîte à idées)
Chaque message écrit dans le salon est supprimé, puis republié par le bot dans
le forum (un post par idée) avec les réactions ✅ et ❌.

Rôles à choix :
    /roles config       -> catégories, rôles, texte et publication du panneau

Les données sont stockées dans une base PostgreSQL externe (Neon, Supabase, ou
tout autre Postgres compatible), configurée via la variable d'environnement
DATABASE_URL. Contrairement à un fichier SQLite local, cette base survit aux
redéploiements et redémarrages, même sur les hébergeurs sans disque persistant
(comme Render en plan gratuit). Chaque serveur a sa propre configuration.
"""

import io
import os
import re
import json
import hmac
import sys
import random
import asyncio
import traceback
from contextlib import contextmanager
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import aiohttp
import discord
import emoji
import psycopg2
import psycopg2.extras
from discord import app_commands
from discord.ext import commands, tasks
from dotenv import load_dotenv
from PIL import Image, ImageDraw, ImageFont, ImageOps
import music
from aiohttp import web  # (aiohttp est aussi importé en entier ci-dessus pour TMDB)

load_dotenv()

# Sans ça, les print() peuvent rester bloqués dans un tampon interne quand la
# sortie standard n'est pas un vrai terminal (c'est le cas sur Render et la
# plupart des hébergeurs) : le code s'exécute normalement, mais les logs
# n'apparaissent pas tout de suite (voire pas du tout avant un redémarrage).
sys.stdout.reconfigure(line_buffering=True)

TOKEN = os.getenv("DISCORD_TOKEN")
# URL de connexion à la base Postgres (fournie par Neon, Supabase, Render Postgres...).
DATABASE_URL = os.getenv("DATABASE_URL")
EMBED_COLOR = 0x5865F2  # blurple

DEFAULT_WELCOME_TEMPLATE = "Bienvenue {membre} sur **{serveur}** ! 🎉"

# Carte de bienvenue (embed + image) postée dans le salon de bienvenue.
DEFAULT_CARD_TEMPLATE = "Dis bonjour à **{pseudo}**, qui vient d'arriver ! 👋"
CARD_TITLE = "✨ La famille s'agrandit !"
CARD_COLOR = 0x9B5CF6  # barre violette à gauche de l'embed
DEFAULT_LEAVE_TEMPLATE = "**{pseudo}** vient de quitter le serveur."
LEAVE_TITLE = "👋 Un membre nous quitte"
LEAVE_COLOR = 0xE5484D  # barre rouge pour les départs
CARD_BACKGROUND = (35, 36, 40)  # fond uni, utilisé sans image « fond.png »
CARD_FONT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "Montserrat-Bold.ttf")

# Annonce du Cinédimanche : le jour et l'heure se règlent avec /cine config
# (heure de Paris). Par défaut : dimanche 12h00. Si le bot était éteint ou en
# veille à l'heure pile, l'annonce part dès son retour, pendant CINE_WINDOW_HOURS.
PARIS = ZoneInfo("Europe/Paris")
CINE_DEFAULT_DAY = 6      # 0 = lundi ... 6 = dimanche
CINE_DEFAULT_HOUR = 12
CINE_DEFAULT_MINUTE = 0
CINE_WINDOW_HOURS = 6
JOURS = ["lundi", "mardi", "mercredi", "jeudi", "vendredi", "samedi", "dimanche"]
TMDB_API_KEY = os.getenv("TMDB_API_KEY")  # facultatif : affiche du film
# Mot de passe partagé avec la page de la roue : elle l'envoie avec le film choisi
# au vote (POST /cine). Sans cette variable, l'envoi depuis la page est désactivé.
CINE_WEBHOOK_SECRET = os.getenv("CINE_WEBHOOK_SECRET")


# ---------------------------------------------------------------------------
# Base de données (PostgreSQL, hébergée en externe pour survivre aux redéploiements)
# ---------------------------------------------------------------------------

@contextmanager
def get_db():
    """Ouvre une connexion Postgres pour la durée du bloc `with`, la valide
    (commit) si tout s'est bien passé, l'annule (rollback) sinon, puis la
    referme. Une nouvelle connexion à chaque appel est volontaire : ça évite
    les soucis de connexions "mortes" quand la base se met en veille
    (ex : Neon en scale-to-zero) entre deux actions du bot."""
    if not DATABASE_URL:
        raise RuntimeError(
            "La variable d'environnement DATABASE_URL n'est pas définie. "
            "Configure-la avec l'URL de connexion de ta base Postgres (voir le README)."
        )
    conn = psycopg2.connect(DATABASE_URL)
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def init_db():
    with get_db() as db, db.cursor() as cur:
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS welcome_config (
                guild_id BIGINT PRIMARY KEY,
                channel_id BIGINT,
                message_template TEXT,
                draftbot_id BIGINT,
                draftbot_channel_id BIGINT
            )
            """
        )
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS welcome_stickers (
                guild_id BIGINT NOT NULL,
                sticker_id BIGINT NOT NULL,
                sticker_name TEXT NOT NULL,
                PRIMARY KEY (guild_id, sticker_id)
            )
            """
        )
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS known_members (
                guild_id BIGINT NOT NULL,
                member_id BIGINT NOT NULL,
                PRIMARY KEY (guild_id, member_id)
            )
            """
        )
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS cine_config (
                guild_id BIGINT PRIMARY KEY,
                channel_id BIGINT,
                role_id BIGINT,
                event_time TEXT,
                film TEXT,
                film_by TEXT,
                film_num INTEGER,
                film_poster TEXT,
                last_announced DATE
            )
            """
        )
        # Si la table existait déjà avant l'ajout de ces colonnes (mise à
        # jour du bot), on les ajoute proprement sans tout recréer.
        cur.execute(
            "ALTER TABLE welcome_config ADD COLUMN IF NOT EXISTS draftbot_id BIGINT"
        )
        cur.execute(
            "ALTER TABLE welcome_config ADD COLUMN IF NOT EXISTS draftbot_channel_id BIGINT"
        )
        cur.execute("ALTER TABLE welcome_config ADD COLUMN IF NOT EXISTS card_channel_id BIGINT")
        cur.execute("ALTER TABLE welcome_config ADD COLUMN IF NOT EXISTS card_message TEXT")
        cur.execute("ALTER TABLE welcome_config ADD COLUMN IF NOT EXISTS leave_channel_id BIGINT")
        cur.execute("ALTER TABLE welcome_config ADD COLUMN IF NOT EXISTS leave_message TEXT")
        cur.execute("ALTER TABLE cine_config ADD COLUMN IF NOT EXISTS film_poster TEXT")
        cur.execute("ALTER TABLE cine_config ADD COLUMN IF NOT EXISTS announce_day INTEGER")
        cur.execute("ALTER TABLE cine_config ADD COLUMN IF NOT EXISTS announce_hour INTEGER")
        cur.execute("ALTER TABLE cine_config ADD COLUMN IF NOT EXISTS announce_minute INTEGER")
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS idea_config (
                guild_id BIGINT PRIMARY KEY,
                channel_id BIGINT NOT NULL,
                forum_id BIGINT NOT NULL,
                since_id BIGINT NOT NULL
            )
            """
        )
        cur.execute(
            "CREATE TABLE IF NOT EXISTS role_categories "
            "(id SERIAL PRIMARY KEY, guild_id BIGINT NOT NULL, name TEXT NOT NULL)"
        )
        cur.execute(
            "CREATE TABLE IF NOT EXISTS role_choices (category_id INTEGER NOT NULL "
            "REFERENCES role_categories(id) ON DELETE CASCADE, role_id BIGINT NOT NULL, "
            "PRIMARY KEY (category_id, role_id))"
        )
        cur.execute("ALTER TABLE role_choices ADD COLUMN IF NOT EXISTS emoji TEXT")
        cur.execute(
            "CREATE TABLE IF NOT EXISTS role_panel "
            "(guild_id BIGINT PRIMARY KEY, channel_id BIGINT, message_id BIGINT, title TEXT, body TEXT)"
        )
        cur.execute(
            "CREATE TABLE IF NOT EXISTS link_networks (id SERIAL PRIMARY KEY, guild_id BIGINT NOT NULL, "
            "name TEXT NOT NULL, emoji TEXT, url TEXT NOT NULL, description TEXT, UNIQUE (guild_id, name))"
        )
        cur.execute(
            "CREATE TABLE IF NOT EXISTS link_panel "
            "(guild_id BIGINT PRIMARY KEY, channel_id BIGINT, message_id BIGINT, title TEXT, body TEXT)"
        )
        cur.execute("ALTER TABLE link_networks ADD COLUMN IF NOT EXISTS color INTEGER")
        cur.execute("CREATE TABLE IF NOT EXISTS vocal_config (guild_id BIGINT PRIMARY KEY, channel_id BIGINT NOT NULL)")
        cur.execute("CREATE TABLE IF NOT EXISTS vocal_temp (channel_id BIGINT PRIMARY KEY, guild_id BIGINT NOT NULL)")
        cur.execute(
            "CREATE TABLE IF NOT EXISTS polls (message_id BIGINT PRIMARY KEY, question TEXT NOT NULL, "
            "options TEXT NOT NULL)"
        )
        cur.execute(
            "CREATE TABLE IF NOT EXISTS poll_votes (message_id BIGINT NOT NULL REFERENCES polls(message_id) "
            "ON DELETE CASCADE, user_id BIGINT NOT NULL, choice INTEGER NOT NULL, PRIMARY KEY (message_id, user_id))"
        )
        cur.execute("ALTER TABLE polls ADD COLUMN IF NOT EXISTS closed BOOLEAN NOT NULL DEFAULT FALSE")




def is_known_member(guild_id: int, member_id: int) -> bool:
    with get_db() as db, db.cursor() as cur:
        cur.execute(
            "SELECT 1 FROM known_members WHERE guild_id = %s AND member_id = %s",
            (guild_id, member_id),
        )
        return cur.fetchone() is not None


def mark_known_member(guild_id: int, member_id: int):
    with get_db() as db, db.cursor() as cur:
        cur.execute(
            "INSERT INTO known_members (guild_id, member_id) VALUES (%s, %s) "
            "ON CONFLICT (guild_id, member_id) DO NOTHING",
            (guild_id, member_id),
        )


def forget_member(guild_id: int, member_id: int):
    """Appelé quand un membre quitte : on l'oublie, pour qu'un futur retour
    (leave + rejoin) soit à nouveau traité comme une vraie arrivée."""
    with get_db() as db, db.cursor() as cur:
        cur.execute(
            "DELETE FROM known_members WHERE guild_id = %s AND member_id = %s",
            (guild_id, member_id),
        )


def get_welcome_config(guild_id: int) -> dict | None:
    with get_db() as db, db.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute("SELECT * FROM welcome_config WHERE guild_id = %s", (guild_id,))
        row = cur.fetchone()
    return dict(row) if row else None


def set_welcome_channel(guild_id: int, channel_id: int | None):
    with get_db() as db, db.cursor() as cur:
        cur.execute(
            """
            INSERT INTO welcome_config (guild_id, channel_id) VALUES (%s, %s)
            ON CONFLICT (guild_id) DO UPDATE SET channel_id = EXCLUDED.channel_id
            """,
            (guild_id, channel_id),
        )


def set_welcome_message(guild_id: int, template: str):
    with get_db() as db, db.cursor() as cur:
        cur.execute(
            """
            INSERT INTO welcome_config (guild_id, message_template) VALUES (%s, %s)
            ON CONFLICT (guild_id) DO UPDATE SET message_template = EXCLUDED.message_template
            """,
            (guild_id, template),
        )


def set_draftbot(guild_id: int, bot_id: int | None, channel_id: int | None):
    with get_db() as db, db.cursor() as cur:
        cur.execute(
            """
            INSERT INTO welcome_config (guild_id, draftbot_id, draftbot_channel_id) VALUES (%s, %s, %s)
            ON CONFLICT (guild_id) DO UPDATE SET
                draftbot_id = EXCLUDED.draftbot_id,
                draftbot_channel_id = EXCLUDED.draftbot_channel_id
            """,
            (guild_id, bot_id, channel_id),
        )


def set_card_channel(guild_id: int, channel_id: int):
    """0 = carte désactivée volontairement (NULL = jamais réglée)."""
    with get_db() as db, db.cursor() as cur:
        cur.execute(
            """
            INSERT INTO welcome_config (guild_id, card_channel_id) VALUES (%s, %s)
            ON CONFLICT (guild_id) DO UPDATE SET card_channel_id = EXCLUDED.card_channel_id
            """,
            (guild_id, channel_id),
        )


def set_card_message(guild_id: int, template: str):
    with get_db() as db, db.cursor() as cur:
        cur.execute(
            """
            INSERT INTO welcome_config (guild_id, card_message) VALUES (%s, %s)
            ON CONFLICT (guild_id) DO UPDATE SET card_message = EXCLUDED.card_message
            """,
            (guild_id, template),
        )


def set_leave_channel(guild_id: int, channel_id: int | None):
    with get_db() as db, db.cursor() as cur:
        cur.execute(
            """
            INSERT INTO welcome_config (guild_id, leave_channel_id) VALUES (%s, %s)
            ON CONFLICT (guild_id) DO UPDATE SET leave_channel_id = EXCLUDED.leave_channel_id
            """,
            (guild_id, channel_id),
        )


def set_leave_message(guild_id: int, template: str):
    with get_db() as db, db.cursor() as cur:
        cur.execute(
            """
            INSERT INTO welcome_config (guild_id, leave_message) VALUES (%s, %s)
            ON CONFLICT (guild_id) DO UPDATE SET leave_message = EXCLUDED.leave_message
            """,
            (guild_id, template),
        )


def card_channel_of(config: dict | None) -> int | None:
    """Salon de la carte. Tant qu'il n'a pas été choisi, on reprend le salon où
    DraftBot postait : c'est le salon de bienvenue."""
    if not config:
        return None
    if config.get("card_channel_id") is None:
        return config.get("draftbot_channel_id")
    return config["card_channel_id"] or None


def add_welcome_sticker(guild_id: int, sticker_id: int, sticker_name: str):
    with get_db() as db, db.cursor() as cur:
        cur.execute(
            "INSERT INTO welcome_stickers (guild_id, sticker_id, sticker_name) VALUES (%s, %s, %s) "
            "ON CONFLICT (guild_id, sticker_id) DO NOTHING",
            (guild_id, sticker_id, sticker_name),
        )


def remove_welcome_sticker(guild_id: int, sticker_id: int) -> bool:
    with get_db() as db, db.cursor() as cur:
        cur.execute(
            "DELETE FROM welcome_stickers WHERE guild_id = %s AND sticker_id = %s",
            (guild_id, sticker_id),
        )
        return cur.rowcount > 0


def get_welcome_stickers(guild_id: int) -> list[dict]:
    with get_db() as db, db.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(
            "SELECT * FROM welcome_stickers WHERE guild_id = %s ORDER BY sticker_name", (guild_id,)
        )
        return [dict(r) for r in cur.fetchall()]


CINE_COLUMNS = {"channel_id", "role_id", "event_time", "film", "film_by", "film_num", "film_poster", "last_announced",
                "announce_day", "announce_hour", "announce_minute"}


def get_cine_config(guild_id: int) -> dict | None:
    with get_db() as db, db.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute("SELECT * FROM cine_config WHERE guild_id = %s", (guild_id,))
        row = cur.fetchone()
    return dict(row) if row else None


def set_cine(guild_id: int, **fields):
    """Met à jour uniquement les colonnes données (liste blanche CINE_COLUMNS)."""
    cols = [c for c in fields if c in CINE_COLUMNS]
    if not cols:
        return
    names = ", ".join(cols)
    placeholders = ", ".join(["%s"] * len(cols))
    updates = ", ".join(f"{c} = EXCLUDED.{c}" for c in cols)
    with get_db() as db, db.cursor() as cur:
        cur.execute(
            f"INSERT INTO cine_config (guild_id, {names}) VALUES (%s, {placeholders}) "
            f"ON CONFLICT (guild_id) DO UPDATE SET {updates}",
            (guild_id, *[fields[c] for c in cols]),
        )


def cine_schedule_of(cfg: dict | None) -> tuple[int, int, int]:
    """(jour, heure, minute) de l'annonce, avec les valeurs par défaut si non réglé."""
    cfg = cfg or {}
    day = cfg.get("announce_day")
    hour = cfg.get("announce_hour")
    minute = cfg.get("announce_minute")
    return (
        CINE_DEFAULT_DAY if day is None else day,
        CINE_DEFAULT_HOUR if hour is None else hour,
        CINE_DEFAULT_MINUTE if minute is None else minute,
    )


def format_cine_schedule(cfg: dict | None) -> str:
    day, hour, minute = cine_schedule_of(cfg)
    return f"chaque {JOURS[day]} à {hour}h{minute:02d}"


# Planning en mémoire {guild_id: (jour, heure, minute)} pour les serveurs qui ont
# un salon défini. Il permet à la boucle de ne contacter la base que lorsqu'une
# annonce est vraiment due (sinon Neon ne pourrait jamais se mettre en veille).
CINE_SCHEDULES: dict[int, tuple[int, int, int]] = {}


def load_cine_schedules():
    with get_db() as db, db.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute("SELECT * FROM cine_config WHERE channel_id IS NOT NULL")
        CINE_SCHEDULES.clear()
        for row in cur.fetchall():
            CINE_SCHEDULES[row["guild_id"]] = cine_schedule_of(dict(row))


def refresh_cine_schedule(guild_id: int):
    cfg = get_cine_config(guild_id)
    if cfg and cfg.get("channel_id"):
        CINE_SCHEDULES[guild_id] = cine_schedule_of(cfg)
    else:
        CINE_SCHEDULES.pop(guild_id, None)


def current_cine_slot(now: datetime, schedule: tuple[int, int, int]):
    """Si `now` est dans la fenêtre d'annonce de ce planning, renvoie la date du
    créneau (utile si la fenêtre passe minuit), sinon None."""
    day, hour, minute = schedule
    window = timedelta(hours=CINE_WINDOW_HOURS)
    for back in (0, 1):
        slot = (now - timedelta(days=back)).replace(hour=hour, minute=minute, second=0, microsecond=0)
        if slot.weekday() == day and slot <= now < slot + window:
            return slot.date()
    return None


def next_cine_slot(now: datetime, schedule: tuple[int, int, int]) -> datetime:
    """Prochain moment d'annonce (maintenant inclus si on est dans la fenêtre)."""
    day, hour, minute = schedule
    for ahead in range(0, 8):
        slot = (now + timedelta(days=ahead)).replace(hour=hour, minute=minute, second=0, microsecond=0)
        if slot.weekday() == day and slot + timedelta(hours=CINE_WINDOW_HOURS) > now:
            return slot
    return now


def get_due_cine(guild_ids: list[int]) -> list[dict]:
    """Serveurs (parmi guild_ids) avec salon et film définis : le film est effacé après
    chaque annonce, donc il n'y a pas de limite d'annonces par semaine."""
    if not guild_ids:
        return []
    with get_db() as db, db.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(
            "SELECT * FROM cine_config WHERE channel_id IS NOT NULL AND film IS NOT NULL "
            "AND guild_id = ANY(%s)",
            (list(guild_ids),),
        )
        return [dict(r) for r in cur.fetchall()]


# Configuration de la boîte à idées, gardée en mémoire {guild_id: {...}} pour ne
# pas interroger la base à chaque message écrit sur le serveur.
IDEA_CONFIGS: dict[int, dict] = {}


def load_idea_configs():
    with get_db() as db, db.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute("SELECT * FROM idea_config")
        rows = cur.fetchall()
    IDEA_CONFIGS.clear()
    for row in rows:
        IDEA_CONFIGS[row["guild_id"]] = dict(row)


def set_idea_config(guild_id: int, channel_id: int, forum_id: int, since_id: int):
    """`since_id` : ID du message d'explication du bot. Au redémarrage, seuls les
    messages plus récents sont traités (l'ancien historique n'est jamais touché)."""
    with get_db() as db, db.cursor() as cur:
        cur.execute(
            """
            INSERT INTO idea_config (guild_id, channel_id, forum_id, since_id) VALUES (%s, %s, %s, %s)
            ON CONFLICT (guild_id) DO UPDATE SET
                channel_id = EXCLUDED.channel_id,
                forum_id = EXCLUDED.forum_id,
                since_id = EXCLUDED.since_id
            """,
            (guild_id, channel_id, forum_id, since_id),
        )
    IDEA_CONFIGS[guild_id] = {
        "guild_id": guild_id, "channel_id": channel_id, "forum_id": forum_id, "since_id": since_id,
    }


def delete_idea_config(guild_id: int):
    with get_db() as db, db.cursor() as cur:
        cur.execute("DELETE FROM idea_config WHERE guild_id = %s", (guild_id,))
    IDEA_CONFIGS.pop(guild_id, None)


# ---------------------------------------------------------------------------
# Bot
# ---------------------------------------------------------------------------

intents = discord.Intents.default()
# Intent privilégié nécessaire pour détecter l'arrivée de nouveaux membres.
# Doit AUSSI être activé sur le portail développeur Discord (onglet Bot →
# Server Members Intent), sinon on_member_join ne se déclenche jamais,
# silencieusement.
intents.members = True
# Intent privilégié nécessaire pour lire le texte des idées (boîte à idées).
# À activer AUSSI sur le portail développeur (onglet Bot → Message Content
# Intent), sinon le bot refuse de démarrer (PrivilegedIntentsRequired).
intents.message_content = True
bot = commands.Bot(command_prefix="!", 
                   intents=intents,
                   activity=discord.CustomActivity(name="/fami help pour voir les commandes"),
                  )

# Messages de bienvenue avec bouton actif : {message_id: {"guild_id": int, "channel_id": int,
# "member_mention": str, "clicked_by": set[int]}}
# Le bouton reste actif indéfiniment (il n'est jamais désactivé) : chaque
# personne du serveur peut l'utiliser, mais une seule fois chacune (son ID est
# ajouté à "clicked_by" après son premier clic). Perdre ce dict au redémarrage
# du bot n'est pas grave pour les données (le bouton lui-même reste
# fonctionnel grâce à bot.add_view() dans on_ready), mais tout le monde pourra
# alors re-cliquer une fois après un redémarrage.
pending_welcome_buttons: dict[int, dict] = {}

# Empêche de démarrer plusieurs fois le serveur web ou de ré-enregistrer les
# vues persistantes si on_ready se déclenche plusieurs fois (reconnexions Discord).
_webserver_started = False
_persistent_views_registered = False


# ---------------------------------------------------------------------------
# Gestion d'erreurs globale
# ---------------------------------------------------------------------------
# Sans ça, une exception survenant APRÈS un interaction.response.defer() (ex:
# la base Postgres qui échoue, un bug quelconque) ne serait jamais rattrapée :
# l'interaction resterait bloquée indéfiniment sur "... réfléchit" côté
# utilisateur, sans aucun message d'erreur ni sur Discord ni dans les logs.

async def _report_interaction_error(interaction: discord.Interaction, error: Exception):
    print(f"Erreur lors du traitement d'une interaction ({interaction.command}) :")
    traceback.print_exception(type(error), error, error.__traceback__)

    message = "⚠️ Une erreur inattendue est survenue. Réessaie, ou préviens un admin si ça persiste."
    try:
        if interaction.response.is_done():
            await interaction.followup.send(message, ephemeral=True)
        else:
            await interaction.response.send_message(message, ephemeral=True)
    except discord.HTTPException:
        pass


async def _health_handler(request: web.Request) -> web.Response:
    return web.Response(text="Le bot Discord de bienvenue est en ligne.")


async def start_fake_webserver():
    """Démarre un minuscule serveur HTTP.

    Sert uniquement à satisfaire les hébergeurs (comme Render) qui exigent
    qu'un service de type "Web Service" écoute sur un port, alors que le bot
    Discord lui-même n'a besoin d'aucun port : toute sa communication passe
    par une connexion sortante vers l'API Discord (le "gateway").
    """
    app = web.Application(client_max_size=8 * 1024)
    app.router.add_get("/", _health_handler)
    app.router.add_post("/cine", _cine_post)
    app.router.add_route("OPTIONS", "/cine", _cine_options)

    runner = web.AppRunner(app)
    await runner.setup()

    port = int(os.getenv("PORT", "10000"))
    site = web.TCPSite(runner, "0.0.0.0", port)
    await site.start()
    print(f"Serveur web factice démarré sur le port {port} (pour satisfaire l'hébergeur).")


# ---------------------------------------------------------------------------
# Message de bienvenue personnalisé avec autocollant choisi par bouton
# ---------------------------------------------------------------------------

class WelcomeStickerView(discord.ui.View):
    """Bouton "Bienvenue fami" attaché au message de bienvenue. Persistant
    (timeout=None + custom_id fixe) pour continuer à fonctionner même après
    un redémarrage du bot, tant qu'il est ré-enregistré via bot.add_view()
    dans on_ready."""

    def __init__(self):
        super().__init__(timeout=None)

    @discord.ui.button(
        label="🎉 Bienvenue fami",
        style=discord.ButtonStyle.secondary,
        custom_id="welcome_sticker_button",
    )
    async def welcome_button(self, interaction: discord.Interaction, button: discord.ui.Button):
        entry = pending_welcome_buttons.get(interaction.message.id)
        if entry is None:
            await interaction.response.send_message(
                "Ce bouton n'est plus actif (le bot a probablement redémarré depuis).", ephemeral=True
            )
            return

        if interaction.user.id in entry["clicked_by"]:
            await interaction.response.send_message(
                "Tu as déjà souhaité la bienvenue ici !", ephemeral=True
            )
            return

        # On marque tout de suite ce clic comme traité (avant tout await),
        # pour qu'un double-clic rapide de la même personne ne déclenche pas
        # deux envois.
        entry["clicked_by"].add(interaction.user.id)

        configured_stickers = get_welcome_stickers(entry["guild_id"])
        if not configured_stickers:
            await interaction.response.send_message("Aucun autocollant configuré pour la bienvenue.", ephemeral=True)
            return
        choice = random.choice(configured_stickers)
        sticker = discord.utils.get(interaction.guild.stickers, id=choice["sticker_id"])
        if sticker is None:
            await interaction.response.send_message("Autocollant introuvable.", ephemeral=True)
            return

        channel = interaction.guild.get_channel(entry["channel_id"])
        if channel is None:
            await interaction.response.send_message("Salon introuvable.", ephemeral=True)
            return

        content = f"{interaction.user.mention} te souhaite la bienvenue {entry['member_mention']} !"
        await interaction.response.defer()
        try:
            await channel.send(content=content, stickers=[sticker])
        except discord.Forbidden:
            pass


def _card_font(size: int):
    try:
        return ImageFont.truetype(CARD_FONT, size)
    except OSError:  # fichier de police absent : police intégrée à Pillow
        return ImageFont.load_default(size=size)


def _card_background(width: int, height: int):
    """Ton image « fond.png » ou « fond.jpg » (à côté de bot.py) si elle existe,
    recadrée au bon format ; sinon un fond uni."""
    folder = os.path.dirname(os.path.abspath(__file__))
    for filename in ("fond.png", "fond.jpg"):
        try:
            with Image.open(os.path.join(folder, filename)) as image:
                return ImageOps.fit(image.convert("RGBA"), (width, height), Image.LANCZOS)
        except FileNotFoundError:
            continue
        except OSError:
            traceback.print_exc()
    return Image.new("RGBA", (width, height), CARD_BACKGROUND)


def render_welcome_card(avatar_bytes: bytes, pseudo: str, server_name: str, leaving: bool = False) -> io.BytesIO:
    """Dessine l'image : fond (image ou uni), photo de profil au centre, texte dessous."""
    width, height, size = 1000, 500, 210

    card = _card_background(width, height)

    def disc(diameter: int):
        # Masque dessiné en grand puis réduit, pour un cercle aux bords lisses.
        mask = Image.new("L", (diameter * 4, diameter * 4), 0)
        ImageDraw.Draw(mask).ellipse((0, 0, diameter * 4 - 1, diameter * 4 - 1), fill=255)
        return mask.resize((diameter, diameter), Image.LANCZOS)

    top = 36
    ring = size + 16
    card.paste((255, 255, 255), ((width - ring) // 2, top - 8), disc(ring))
    avatar = Image.open(io.BytesIO(avatar_bytes)).convert("RGBA").resize((size, size), Image.LANCZOS)
    backdrop = Image.new("RGBA", (size, size), (30, 31, 34, 255))
    backdrop.alpha_composite(avatar)
    card.paste(backdrop, ((width - size) // 2, top), disc(size))

    draw = ImageDraw.Draw(card)

    def line(text: str, fallback: str, y: int, font_size: int, color):
        # La police ne sait pas dessiner les emojis : on les retire.
        text = "".join(c for c in text if ord(c) < 0x2500).strip() or fallback
        font = _card_font(font_size)
        while draw.textlength(text, font=font) > width - 90 and font_size > 24:
            font_size -= 2
            font = _card_font(font_size)
        while draw.textlength(text, font=font) > width - 90 and len(text) > 2:
            text = text[:-2] + "…"
        # Contour noir, proportionnel à la taille du texte.
        draw.text((width // 2, y), text, font=font, fill=color, anchor="mm",
                  stroke_width=max(3, font_size // 12), stroke_fill=(0, 0, 0))

    line("A U   R E V O I R" if leaving else "B I E N V E N U E", "", 294, 34, (255, 255, 255))
    line(pseudo, "nouveau membre", 356, 68, (255, 255, 255))
    line(f"a quitté {server_name}" if leaving else f"Tu fais maintenant partie de {server_name}", "", 422, 32, (255, 255, 255))

    output = io.BytesIO()
    card.convert("RGB").save(output, "PNG")
    output.seek(0)
    return output


def fill_card_template(template: str, member: discord.abc.User, guild: discord.Guild) -> str:
    return (
        template.replace("{pseudo}", discord.utils.escape_markdown(member.display_name))
        .replace("{membre}", member.mention)
        .replace("{serveur}", guild.name)
    )


async def build_welcome_card(
    member: discord.abc.User, guild: discord.Guild, template: str, leaving: bool = False
) -> tuple[discord.Embed, discord.File | None]:
    embed = discord.Embed(
        title=LEAVE_TITLE if leaving else CARD_TITLE,
        description=fill_card_template(template, member, guild),
        color=LEAVE_COLOR if leaving else CARD_COLOR,
    )
    try:
        avatar = await member.display_avatar.replace(size=256, static_format="png").read()
        image = await asyncio.to_thread(render_welcome_card, avatar, member.display_name, guild.name, leaving)
    except Exception:
        # Sans image, on garde quand même la photo de profil en vignette.
        traceback.print_exc()
        embed.set_thumbnail(url=member.display_avatar.url)
        return embed, None
    embed.set_image(url="attachment://bienvenue.png")
    return embed, discord.File(image, filename="bienvenue.png")


async def send_welcome_card(member: discord.Member, channel, template: str):
    embed, file = await build_welcome_card(member, member.guild, template)
    extra = {"file": file} if file else {}
    try:
        await channel.send(content=member.mention, embed=embed, **extra)
        print(f"[bienvenue] Carte envoyée dans #{channel.name} pour {member}.")
    except discord.HTTPException as e:
        print(f"[bienvenue] Carte non envoyée dans #{channel.name} (permissions « Intégrer des liens » "
              f"et « Joindre des fichiers » ?) : {e!r}")


async def send_welcome_button(member: discord.Member, channel, template: str):
    """Message dans le général, avec le bouton à autocollant."""
    content = template.replace("{membre}", member.mention).replace("{serveur}", member.guild.name)

    # Le bouton (et donc le sticker) n'a d'intérêt que s'il y a des stickers
    # configurés pour ce serveur ; sinon on envoie juste le message texte.
    has_stickers = bool(get_welcome_stickers(member.guild.id))
    view = WelcomeStickerView() if has_stickers else None

    try:
        welcome_message = await channel.send(content=content, view=view)
        print(f"[bienvenue] Message envoyé avec succès dans #{channel.name} pour {member}.")
    except discord.Forbidden:
        print(f"[bienvenue] Permission refusée pour envoyer dans #{channel.name} sur {member.guild.name}.")
        return

    if has_stickers:
        pending_welcome_buttons[welcome_message.id] = {
            "guild_id": member.guild.id,
            "channel_id": channel.id,
            "member_mention": member.mention,
            "clicked_by": set(),
        }


async def send_welcome_message(member: discord.Member):
    """Accueille ce membre (carte + message du général), une seule fois."""
    if is_known_member(member.guild.id, member.id):
        print(f"[bienvenue] {member} a déjà été accueilli sur {member.guild.name} — on ignore.")
        return

    config = get_welcome_config(member.guild.id)
    card_id = card_channel_of(config)
    card_channel = member.guild.get_channel(card_id) if card_id else None
    general_id = config.get("channel_id") if config else None
    general = member.guild.get_channel(general_id) if general_id else None
    if card_channel is None and general is None:
        print(f"[bienvenue] Aucun salon utilisable sur {member.guild.name} (config={config}) — abandon.")
        return

    # On marque le membre comme accueilli AVANT le premier await, pour éviter
    # tout doublon si plusieurs déclencheurs arrivent pour la même personne.
    mark_known_member(member.guild.id, member.id)

    if card_channel is not None:
        await send_welcome_card(member, card_channel, config.get("card_message") or DEFAULT_CARD_TEMPLATE)
    if general is not None:
        await send_welcome_button(member, general, config.get("message_template") or DEFAULT_WELCOME_TEMPLATE)


@bot.event
async def on_member_join(member: discord.Member):
    print(f"[bienvenue] on_member_join déclenché pour {member} (id={member.id}, bot={member.bot}, pending={member.pending}) sur {member.guild.name}")
    if member.bot:
        return

    await send_welcome_message(member)


async def send_leave_card(guild: discord.Guild, user: discord.abc.User):
    """Carte « Au revoir » dans le salon des départs, s'il est configuré."""
    config = get_welcome_config(guild.id)
    channel_id = config.get("leave_channel_id") if config else None
    channel = guild.get_channel(channel_id) if channel_id else None
    if channel is None:
        return
    template = config.get("leave_message") or DEFAULT_LEAVE_TEMPLATE
    embed, file = await build_welcome_card(user, guild, template, leaving=True)
    extra = {"file": file} if file else {}
    try:
        await channel.send(embed=embed, **extra)
        print(f"[départ] Carte envoyée dans #{channel.name} pour {user}.")
    except discord.HTTPException as e:
        print(f"[départ] Carte non envoyée dans #{channel.name} : {e!r}")


# Version « raw » : elle se déclenche même si le membre n'était plus en cache
# (par exemple arrivé pendant que le bot était éteint).
@bot.event
async def on_raw_member_remove(payload: discord.RawMemberRemoveEvent):
    # On oublie ce membre : s'il revient plus tard, ce sera une nouvelle arrivée.
    forget_member(payload.guild_id, payload.user.id)

    guild = bot.get_guild(payload.guild_id)
    if guild is not None and not payload.user.bot:
        await send_leave_card(guild, payload.user)


@bot.event
async def on_message(message: discord.Message):
    # Boîte à idées : les messages du salon dédié sont anonymisés et republiés.
    if message.guild is not None and not message.author.bot:
        idea_config = IDEA_CONFIGS.get(message.guild.id)
        if idea_config and message.channel.id == idea_config["channel_id"]:
            await handle_idea(message, idea_config["forum_id"])
            return

    # Deuxième filet : le message système « X a rejoint le serveur » de Discord
    # (à activer dans les paramètres du serveur), utile si DraftBot est coupé.
    if message.guild is not None and message.type == discord.MessageType.new_member:
        member = message.author
        if not isinstance(member, discord.Member):
            try:
                member = await message.guild.fetch_member(member.id)
            except discord.HTTPException:
                member = None
        if member is not None and not member.bot:
            await send_welcome_message(member)

    # Filet de sécurité pour les arrivées que Discord ne signale jamais à
    # notre bot (bug connu avec les comptes liés à une intégration comme
    # Twitch : https://github.com/Rapptz/discord.py/discussions/10366).
    # DraftBot, lui, arrive à détecter ces arrivées et poste un message de
    # bienvenue — on se base donc dessus comme second déclencheur.
    if message.guild is not None and message.author.bot:
        config = get_welcome_config(message.guild.id)
        if (
            config is not None
            and config.get("draftbot_id")
            and message.author.id == config["draftbot_id"]
            and config.get("draftbot_channel_id")
            and message.channel.id == config["draftbot_channel_id"]
        ):
            # `message.mentions` reste disponible même sans l'intent
            # privilégié de contenu des messages (contrairement à
            # `message.content`) : c'est une liste structurée à part,
            # fournie par Discord indépendamment du texte.
            real_mentions = [m for m in message.mentions if not m.bot]
            if real_mentions:
                member = real_mentions[0]
                print(f"[bienvenue] Message de DraftBot détecté, mentionnant {member} sur {message.guild.name}.")
                await send_welcome_message(member)

    # Nécessaire puisqu'on surcharge on_message : sans ça, les éventuelles
    # commandes textuelles ("!...") cesseraient discrètement de fonctionner.
    await bot.process_commands(message)


welcome_group = app_commands.Group(
    name="bienvenue", description="Configurer le message de bienvenue et ses autocollants"
)


async def bienvenue_salon(interaction: discord.Interaction, salon: discord.TextChannel = None):
    if interaction.guild is None:
        await interaction.response.send_message("Cette commande doit être utilisée sur un serveur.", ephemeral=True)
        return
    if not interaction.user.guild_permissions.manage_guild:
        await interaction.response.send_message(
            "Il te faut la permission \"Gérer le serveur\" pour configurer la bienvenue.", ephemeral=True
        )
        return

    await interaction.response.defer(ephemeral=True)
    set_welcome_channel(interaction.guild_id, salon.id if salon else None)

    if salon:
        await interaction.followup.send(f"Le message avec le bouton sera posté dans {salon.mention} ✅", ephemeral=True)
    else:
        await interaction.followup.send("Message du général désactivé.", ephemeral=True)


async def bienvenue_carte_salon(interaction: discord.Interaction, salon: discord.TextChannel = None):
    if interaction.guild is None or not interaction.user.guild_permissions.manage_guild:
        await interaction.response.send_message(
            "Il te faut la permission \"Gérer le serveur\" pour configurer la bienvenue.", ephemeral=True
        )
        return

    await interaction.response.defer(ephemeral=True)
    set_card_channel(interaction.guild_id, salon.id if salon else 0)
    texte = f"Les cartes de bienvenue seront postées dans {salon.mention} ✅" if salon else "Carte de bienvenue désactivée."
    await interaction.followup.send(texte, ephemeral=True)


async def bienvenue_carte_texte(interaction: discord.Interaction, texte: str):
    if interaction.guild is None or not interaction.user.guild_permissions.manage_guild:
        await interaction.response.send_message(
            "Il te faut la permission \"Gérer le serveur\" pour configurer la bienvenue.", ephemeral=True
        )
        return

    await interaction.response.defer(ephemeral=True)
    set_card_message(interaction.guild_id, texte)
    await interaction.followup.send("Texte de la carte mis à jour ✅ (vérifie avec `/bienvenue apercu`)", ephemeral=True)


async def bienvenue_depart_salon(interaction: discord.Interaction, salon: discord.TextChannel = None):
    if interaction.guild is None or not interaction.user.guild_permissions.manage_guild:
        await interaction.response.send_message(
            "Il te faut la permission \"Gérer le serveur\" pour configurer les départs.", ephemeral=True
        )
        return

    await interaction.response.defer(ephemeral=True)
    set_leave_channel(interaction.guild_id, salon.id if salon else None)
    texte = f"Les départs seront annoncés dans {salon.mention} ✅" if salon else "Annonce des départs désactivée."
    await interaction.followup.send(texte, ephemeral=True)


async def bienvenue_depart_texte(interaction: discord.Interaction, texte: str):
    if interaction.guild is None or not interaction.user.guild_permissions.manage_guild:
        await interaction.response.send_message(
            "Il te faut la permission \"Gérer le serveur\" pour configurer les départs.", ephemeral=True
        )
        return

    await interaction.response.defer(ephemeral=True)
    set_leave_message(interaction.guild_id, texte)
    await interaction.followup.send("Texte du départ mis à jour ✅ (vérifie avec `/bienvenue apercu`)", ephemeral=True)


async def bienvenue_message(interaction: discord.Interaction, texte: str):
    if interaction.guild is None:
        await interaction.response.send_message("Cette commande doit être utilisée sur un serveur.", ephemeral=True)
        return
    if not interaction.user.guild_permissions.manage_guild:
        await interaction.response.send_message(
            "Il te faut la permission \"Gérer le serveur\" pour configurer la bienvenue.", ephemeral=True
        )
        return
    if "{membre}" not in texte:
        await interaction.response.send_message(
            "Ton message doit contenir `{membre}` pour mentionner la personne qui arrive.", ephemeral=True
        )
        return

    await interaction.response.defer(ephemeral=True)
    set_welcome_message(interaction.guild_id, texte)
    exemple = texte.replace("{membre}", interaction.user.mention).replace("{serveur}", interaction.guild.name)
    await interaction.followup.send(f"Message mis à jour ✅\n\nAperçu : {exemple}", ephemeral=True)


async def bienvenue_draftbot(
    interaction: discord.Interaction,
    bot: discord.User = None,
    salon: discord.TextChannel = None,
):
    if interaction.guild is None:
        await interaction.response.send_message("Cette commande doit être utilisée sur un serveur.", ephemeral=True)
        return
    if not interaction.user.guild_permissions.manage_guild:
        await interaction.response.send_message(
            "Il te faut la permission \"Gérer le serveur\" pour configurer la bienvenue.", ephemeral=True
        )
        return
    if bot is not None and not bot.bot:
        await interaction.response.send_message(
            "Ce n'est pas un bot — choisis le compte du bot qui poste les messages de bienvenue (ex: DraftBot).",
            ephemeral=True,
        )
        return
    if bot is not None and salon is None:
        await interaction.response.send_message(
            "Précise aussi dans quel salon ce bot poste ses messages de bienvenue (paramètre `salon`).",
            ephemeral=True,
        )
        return

    await interaction.response.defer(ephemeral=True)
    set_draftbot(interaction.guild_id, bot.id if bot else None, salon.id if salon else None)

    if bot:
        await interaction.followup.send(
            f"Les messages de bienvenue de **{bot.name}** dans {salon.mention} déclencheront aussi le "
            f"message et le sticker de ce bot ✅\n\n"
            f"⚠️ Ça ne marche que si {bot.name} mentionne bien le nouveau membre dans son message.",
            ephemeral=True,
        )
    else:
        await interaction.followup.send("Filet de sécurité désactivé.", ephemeral=True)


async def bienvenue_sticker_ajouter(interaction: discord.Interaction, sticker: str):
    if interaction.guild is None:
        await interaction.response.send_message("Cette commande doit être utilisée sur un serveur.", ephemeral=True)
        return
    if not interaction.user.guild_permissions.manage_guild:
        await interaction.response.send_message(
            "Il te faut la permission \"Gérer le serveur\" pour configurer la bienvenue.", ephemeral=True
        )
        return

    await interaction.response.defer(ephemeral=True)

    guild_sticker = discord.utils.get(interaction.guild.stickers, id=int(sticker))
    if guild_sticker is None:
        await interaction.followup.send(
            "Autocollant introuvable. Choisis-en un dans la liste proposée par l'autocomplétion.",
            ephemeral=True,
        )
        return

    add_welcome_sticker(interaction.guild_id, guild_sticker.id, guild_sticker.name)
    await interaction.followup.send(
        f"Autocollant **{guild_sticker.name}** ajouté au tirage de bienvenue ✅", ephemeral=True
    )


async def bienvenue_sticker_retirer(interaction: discord.Interaction, sticker: str):
    if interaction.guild is None:
        await interaction.response.send_message("Cette commande doit être utilisée sur un serveur.", ephemeral=True)
        return
    if not interaction.user.guild_permissions.manage_guild:
        await interaction.response.send_message(
            "Il te faut la permission \"Gérer le serveur\" pour configurer la bienvenue.", ephemeral=True
        )
        return

    await interaction.response.defer(ephemeral=True)
    removed = remove_welcome_sticker(interaction.guild_id, int(sticker))
    if removed:
        await interaction.followup.send("Autocollant retiré du tirage de bienvenue ✅", ephemeral=True)
    else:
        await interaction.followup.send("Cet autocollant n'était pas dans le tirage.", ephemeral=True)


# ---------------------------------------------------------------------------
# Assistants de configuration pas à pas (menus, boutons, formulaires)
# ---------------------------------------------------------------------------

class WizardView(discord.ui.View):
    """Une étape de l'assistant : expire après 5 minutes."""

    def __init__(self):
        super().__init__(timeout=300)

    async def on_error(self, interaction: discord.Interaction, error: Exception, item):
        await _report_interaction_error(interaction, error)


class WizardModal(discord.ui.Modal):
    """Formulaire : `fields` sont des TextInput, `on_done` reçoit leurs valeurs."""

    def __init__(self, title: str, fields: list, on_done):
        super().__init__(title=title, timeout=600)
        self.fields, self.on_done = fields, on_done
        for field in fields:
            self.add_item(field)

    async def on_submit(self, interaction: discord.Interaction):
        await self.on_done(interaction, *[f.value.strip() for f in self.fields])

    async def on_error(self, interaction: discord.Interaction, error: Exception):
        await _report_interaction_error(interaction, error)


async def show_step(interaction: discord.Interaction, text: str, view: discord.ui.View):
    """Remplace l'étape précédente par la suivante, dans le même message."""
    await interaction.response.edit_message(content=text, view=view)


async def finish(interaction: discord.Interaction, view: discord.ui.View, action, *args):
    """Dernière étape : bloque les doubles clics, exécute, puis retire le menu."""
    view.stop()
    await action(interaction, *args)
    try:
        await interaction.edit_original_response(view=None)
    except discord.HTTPException:
        pass


def add_select(view, select, callback):
    async def run(interaction):
        await callback(interaction, select.values)
    select.callback = run
    view.add_item(select)


def add_button(view, label, callback, style=discord.ButtonStyle.secondary):
    button = discord.ui.Button(label=label, style=style)
    button.callback = callback
    view.add_item(button)


def add_channel_select(view, placeholder, callback, kind=discord.ChannelType.text):
    async def chosen(interaction, values):
        channel = interaction.guild.get_channel(values[0].id)
        if channel is None:
            await interaction.response.send_message("Je n'ai pas accès à ce salon.", ephemeral=True)
            return
        await callback(interaction, channel)
    add_select(view, discord.ui.ChannelSelect(placeholder=placeholder, channel_types=[kind]), chosen)


def menu(options: dict, callback) -> WizardView:
    view = WizardView()
    select = discord.ui.Select(
        placeholder="Que veux-tu faire ?",
        options=[discord.SelectOption(label=label, value=key) for key, label in options.items()],
    )

    async def chosen(interaction, values):
        await callback(interaction, values[0])
    add_select(view, select, chosen)
    return view


def sticker_picker(stickers: list, action, page: int = 0) -> WizardView:
    """`stickers` : liste de (id, nom). Discord limite un menu à 25 choix."""
    view = WizardView()
    select = discord.ui.Select(
        placeholder="Choisis un autocollant",
        options=[discord.SelectOption(label=n[:100], value=str(i)) for i, n in stickers[page * 25:(page + 1) * 25]],
    )

    async def chosen(interaction, values):
        await finish(interaction, view, action, values[0])
    add_select(view, select, chosen)
    if len(stickers) > 25:
        async def next_page(interaction):
            nxt = (page + 1) % ((len(stickers) + 24) // 25)
            await show_step(interaction, "Quel autocollant ?", sticker_picker(stickers, action, nxt))
        add_button(view, "Page suivante", next_page)
    return view


@welcome_group.command(name="config", description="Configurer la bienvenue pas à pas")
async def bienvenue_config(interaction: discord.Interaction):
    if interaction.guild is None or not interaction.user.guild_permissions.manage_guild:
        await interaction.response.send_message(
            "Il te faut la permission \"Gérer le serveur\" sur un serveur.", ephemeral=True
        )
        return
    await interaction.response.defer(ephemeral=True)
    # Lu une seule fois ici : ensuite chaque étape doit répondre en moins de 3 secondes.
    config = get_welcome_config(interaction.guild_id) or {}
    configured = [(s["sticker_id"], s["sticker_name"]) for s in get_welcome_stickers(interaction.guild_id)]
    guild_stickers = [(s.id, s.name) for s in interaction.guild.stickers]

    async def chosen(i: discord.Interaction, option: str):
        view = WizardView()
        if option == "carte-salon":
            async def pick_card(i2, channel):
                await finish(i2, view, bienvenue_carte_salon, channel)

            async def disable_card(i2):
                await finish(i2, view, bienvenue_carte_salon, None)
            add_channel_select(view, "Salon de la carte de bienvenue", pick_card)
            add_button(view, "Désactiver", disable_card, discord.ButtonStyle.danger)
            await show_step(i, "Dans quel salon poster la carte de bienvenue ?", view)
        elif option == "carte-texte":
            field = discord.ui.TextInput(
                label="Texte ({pseudo}, {membre}, {serveur})",
                style=discord.TextStyle.paragraph,
                default=(config.get("card_message") or DEFAULT_CARD_TEMPLATE)[:1500],
                max_length=1500,
            )
            await i.response.send_modal(WizardModal("Texte de la carte", [field], bienvenue_carte_texte))
        elif option == "depart-salon":
            async def pick_leave(i2, channel):
                await finish(i2, view, bienvenue_depart_salon, channel)

            async def disable_leave(i2):
                await finish(i2, view, bienvenue_depart_salon, None)
            add_channel_select(view, "Salon des départs", pick_leave)
            add_button(view, "Désactiver", disable_leave, discord.ButtonStyle.danger)
            await show_step(i, "Dans quel salon annoncer les départs ?", view)
        elif option == "depart-texte":
            field = discord.ui.TextInput(
                label="Texte ({pseudo}, {membre}, {serveur})",
                style=discord.TextStyle.paragraph,
                default=(config.get("leave_message") or DEFAULT_LEAVE_TEMPLATE)[:1500],
                max_length=1500,
            )
            await i.response.send_modal(WizardModal("Texte du départ", [field], bienvenue_depart_texte))
        elif option == "salon":
            async def pick(i2, channel):
                await finish(i2, view, bienvenue_salon, channel)

            async def disable(i2):
                await finish(i2, view, bienvenue_salon, None)
            add_channel_select(view, "Salon général", pick)
            add_button(view, "Désactiver", disable, discord.ButtonStyle.danger)
            await show_step(i, "Dans quel salon poster le message avec le bouton (général) ?", view)
        elif option == "message":
            field = discord.ui.TextInput(
                label="Message du général ({membre}, {serveur})",
                style=discord.TextStyle.paragraph,
                default=(config.get("message_template") or DEFAULT_WELCOME_TEMPLATE)[:1500],
                max_length=1500,
            )
            await i.response.send_modal(WizardModal("Message du général", [field], bienvenue_message))
        elif option == "draftbot":
            async def pick_bot(i2, values):
                user = values[0]
                if not user.bot:
                    await i2.response.send_message("Choisis un bot, pas une personne.", ephemeral=True)
                    return
                step = WizardView()

                async def pick_channel(i3, channel):
                    await finish(i3, step, bienvenue_draftbot, user, channel)
                add_channel_select(step, "Salon où ce bot écrit", pick_channel)
                await show_step(i2, f"Dans quel salon **{user.name}** poste-t-il ses messages ?", step)

            async def disable(i2):
                await finish(i2, view, bienvenue_draftbot, None, None)
            add_select(view, discord.ui.UserSelect(placeholder="Le bot à suivre"), pick_bot)
            add_button(view, "Désactiver", disable, discord.ButtonStyle.danger)
            await show_step(i, "Quel bot doit servir de filet de sécurité ?", view)
        else:
            adding = option == "sticker-ajouter"
            stickers = guild_stickers if adding else configured
            if not stickers:
                await show_step(i, "Aucun autocollant disponible pour cette action.", None)
                return
            action = bienvenue_sticker_ajouter if adding else bienvenue_sticker_retirer
            await show_step(i, "Quel autocollant ?", sticker_picker(stickers, action))

    await interaction.followup.send("Configuration de la bienvenue :", view=menu({
        "carte-salon": "Carte : choisir le salon de bienvenue",
        "carte-texte": "Carte : modifier le texte",
        "depart-salon": "Départs : choisir le salon",
        "depart-texte": "Départs : modifier le texte",
        "salon": "Bouton : choisir le salon général",
        "message": "Bouton : modifier le message",
        "draftbot": "Suivre un autre bot (DraftBot)",
        "sticker-ajouter": "Ajouter un autocollant",
        "sticker-retirer": "Retirer un autocollant",
    }, chosen), ephemeral=True)


@welcome_group.command(name="apercu", description="Prévisualiser le message de bienvenue actuel")
async def bienvenue_apercu(interaction: discord.Interaction):
    if interaction.guild is None:
        await interaction.response.send_message("Cette commande doit être utilisée sur un serveur.", ephemeral=True)
        return
    await interaction.response.defer(ephemeral=True)

    config = get_welcome_config(interaction.guild_id)
    channel_id = config.get("channel_id") if config else None
    template = (config.get("message_template") if config else None) or DEFAULT_WELCOME_TEMPLATE
    stickers = get_welcome_stickers(interaction.guild_id)
    draftbot_id = config.get("draftbot_id") if config else None
    draftbot_channel_id = config.get("draftbot_channel_id") if config else None

    exemple = template.replace("{membre}", interaction.user.mention).replace("{serveur}", interaction.guild.name)
    salon_txt = f"<#{channel_id}>" if channel_id else "*non configuré (le système est désactivé)*"
    stickers_txt = ", ".join(s["sticker_name"] for s in stickers) if stickers else "*aucun configuré*"
    if draftbot_id and draftbot_channel_id:
        draftbot_txt = f"<@{draftbot_id}> dans <#{draftbot_channel_id}>"
    else:
        draftbot_txt = "*aucun (désactivé)*"

    card_id = card_channel_of(config)
    card_template = (config.get("card_message") if config else None) or DEFAULT_CARD_TEMPLATE
    card_embed, card_file = await build_welcome_card(interaction.user, interaction.guild, card_template)

    leave_id = config.get("leave_channel_id") if config else None
    leave_template = (config.get("leave_message") if config else None) or DEFAULT_LEAVE_TEMPLATE
    leave_embed, leave_file = await build_welcome_card(
        interaction.user, interaction.guild, leave_template, leaving=True
    )

    embed = discord.Embed(title="Aperçu du message du général", description=exemple, color=EMBED_COLOR)
    embed.add_field(name="Salon général (bouton)", value=salon_txt, inline=False)
    embed.add_field(name="Salon de la carte", value=f"<#{card_id}>" if card_id else "*non configuré*", inline=False)
    embed.add_field(name="Salon des départs", value=f"<#{leave_id}>" if leave_id else "*désactivé*", inline=False)
    embed.add_field(name="Autocollants dans le tirage", value=stickers_txt, inline=False)
    embed.add_field(name="Filet de sécurité (bot de référence)", value=draftbot_txt, inline=False)
    await interaction.followup.send(embed=embed, ephemeral=True)
    extra = {"file": card_file} if card_file else {}
    await interaction.followup.send(embed=card_embed, ephemeral=True, **extra)
    extra = {"file": leave_file} if leave_file else {}
    await interaction.followup.send(embed=leave_embed, ephemeral=True, **extra)


bot.tree.add_command(welcome_group)


# ---------------------------------------------------------------------------
# Annonce du Cinédimanche
# ---------------------------------------------------------------------------

async def fetch_poster(title: str) -> str | None:
    """Cherche l'affiche sur TMDB (facultatif : ignoré sans TMDB_API_KEY)."""
    if not TMDB_API_KEY:
        return None
    try:
        m = re.match(r"^(.*?)[\s(\[]*((?:19|20)\d\d)[)\]]?\s*$", title)
        query, year = (m.group(1).strip(), m.group(2)) if m and m.group(1).strip() else (title.strip(), "")
        params = {"include_adult": "false", "language": "fr-FR", "query": query}
        if year:
            params["year"] = year
        headers = {}
        if len(TMDB_API_KEY) > 40:
            headers["Authorization"] = f"Bearer {TMDB_API_KEY}"
        else:
            params["api_key"] = TMDB_API_KEY
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=8)) as session:
            async with session.get("https://api.themoviedb.org/3/search/movie", params=params, headers=headers) as r:
                if r.status != 200:
                    return None
                results = (await r.json()).get("results") or []
        hit = next((x for x in results if x.get("poster_path")), None)
        return f"https://image.tmdb.org/t/p/w500{hit['poster_path']}" if hit else None
    except Exception as e:
        print(f"[cine] Affiche TMDB introuvable : {e!r}")
        return None


async def send_cine_announcement(cfg: dict) -> bool:
    """Poste l'annonce du film prévu, puis efface le film (pour ne pas le re-annoncer)."""
    channel = bot.get_channel(cfg["channel_id"])
    if channel is None:
        print(f"[cine] Salon {cfg['channel_id']} introuvable (serveur {cfg['guild_id']}) — abandon.")
        return False

    film = cfg["film"]
    num = cfg.get("film_num")
    numero = f" {num}" if num else ""
    texte = (
        "Ce soir, comme tous les dimanches, c'est ciné dimanche @everyone !\n\n"
        "Qu'est-ce que le cinédimanche ? On regarde le film que **VOUS** avez choisi dimanche dernier "
        "et à la fin du film, **VOUS** choisissez le film de dimanche prochain\n\n"
        f"Ce soir le cinédimanche{numero} : **{film}**"
    )
    # L'affiche (et « proposé par ») dans un embed sous le message
    poster = cfg.get("film_poster") or await fetch_poster(film)
    embed = None
    if poster or cfg.get("film_by"):
        embed = discord.Embed(color=EMBED_COLOR)
        if poster:
            embed.set_image(url=poster)
        if cfg.get("film_by"):
            embed.set_footer(text=f"Proposé par {cfg['film_by']}")

    try:
        await channel.send(
            content=texte,
            embed=embed,
            allowed_mentions=discord.AllowedMentions(everyone=True),
        )
    except discord.Forbidden:
        print(f"[cine] Permission refusée pour envoyer dans #{channel.name}.")
        return False

    set_cine(cfg["guild_id"], film=None, film_by=None, film_num=None, film_poster=None)
    print(f"[cine] Annonce envoyée dans #{channel.name} : {film}")
    return True


# Envois en échec (serveur, créneau, film), pour ne pas réessayer toutes les minutes.
_cine_failed: set = set()


@tasks.loop(minutes=1)
async def cine_announce_loop():
    """Vérifie chaque minute si un serveur est dans sa fenêtre d'annonce (jour et heure
    choisis avec /cine config, heure de Paris). Hors fenêtre, aucune requête à la base."""
    try:
        now = datetime.now(PARIS)
        slot_dates = {}
        for gid, schedule in list(CINE_SCHEDULES.items()):
            slot = current_cine_slot(now, schedule)
            if slot is not None:
                slot_dates[gid] = slot
        if not slot_dates:
            return
        for cfg in await asyncio.to_thread(get_due_cine, list(slot_dates)):
            key = (cfg["guild_id"], slot_dates[cfg["guild_id"]], cfg["film"])
            if key in _cine_failed:
                continue  # envoi déjà échoué pour ce film et ce créneau : pas de retry chaque minute
            if not await send_cine_announcement(cfg):
                _cine_failed.add(key)
    except Exception:
        traceback.print_exc()


@cine_announce_loop.before_loop
async def _before_cine_loop():
    await bot.wait_until_ready()


def _cors(resp: web.Response) -> web.Response:
    resp.headers["Access-Control-Allow-Origin"] = "*"
    resp.headers["Access-Control-Allow-Headers"] = "Content-Type"
    resp.headers["Access-Control-Allow-Methods"] = "POST, OPTIONS"
    return resp


def _reply(status: int, ok: bool, error: str = "") -> web.Response:
    return _cors(web.json_response({"ok": ok, "error": error}, status=status))


async def _cine_options(request: web.Request) -> web.Response:
    return _cors(web.Response(status=204))


async def _cine_post(request: web.Request) -> web.Response:
    """Reçoit le film choisi au vote depuis la page de la roue.
    Corps JSON (envoyé en text/plain pour éviter une requête de pré-vérification CORS) :
    {secret, film, by, num, poster, guild_id}"""
    if not CINE_WEBHOOK_SECRET:
        return _reply(404, False, "Envoi depuis la page désactivé (CINE_WEBHOOK_SECRET absent).")
    try:
        data = json.loads(await request.text())
    except ValueError:
        return _reply(400, False, "Requête illisible.")
    if not isinstance(data, dict) or not hmac.compare_digest(
        str(data.get("secret", "")).encode(), CINE_WEBHOOK_SECRET.encode()
    ):
        return _reply(401, False, "Mot de passe incorrect.")

    film = str(data.get("film") or "").strip()[:100]
    if not film:
        return _reply(400, False, "Film manquant.")
    by = str(data.get("by") or "").strip()[:40] or None
    try:
        num = int(data.get("num") or 0)
    except (TypeError, ValueError):
        num = 0
    num = num if 1 <= num <= 9999 else None
    poster = str(data.get("poster") or "")
    if not poster.startswith("https://image.tmdb.org/t/p/") or len(poster) > 300:
        poster = None

    gid = str(data.get("guild_id") or "").strip()
    if gid.isdigit():
        guild = bot.get_guild(int(gid))
    else:
        guild = bot.guilds[0] if len(bot.guilds) == 1 else None
    if guild is None:
        return _reply(400, False, "Serveur introuvable : renseigne l'ID du serveur Discord dans la page.")

    await asyncio.to_thread(set_cine, guild.id, film=film, film_by=by, film_num=num, film_poster=poster)
    print(f"[cine] Film reçu depuis la page : {film} (n°{num}, par {by}) pour {guild.name}")
    return _reply(200, True)


cine_group = app_commands.Group(name="cine", description="Annonce du Cinédimanche")


async def _require_cine_admin(interaction: discord.Interaction) -> bool:
    if interaction.guild is None:
        await interaction.response.send_message("Cette commande doit être utilisée sur un serveur.", ephemeral=True)
        return False
    if not interaction.user.guild_permissions.manage_guild:
        await interaction.response.send_message(
            "Il te faut la permission \"Gérer le serveur\" pour gérer le Cinédimanche.", ephemeral=True
        )
        return False
    return True


def parse_heure(texte: str) -> tuple[int, int] | None:
    """Accepte 12, 12h, 12h30, 12:30, 8h05... Renvoie (heure, minute) ou None."""
    m = re.fullmatch(r"\s*(\d{1,2})\s*(?:[h:]\s*(\d{1,2})?)?\s*", texte.lower())
    if not m:
        return None
    hour, minute = int(m.group(1)), int(m.group(2) or 0)
    if not (0 <= hour <= 23 and 0 <= minute <= 59):
        return None
    return hour, minute


async def cine_salon(
    interaction: discord.Interaction,
    salon: discord.TextChannel = None,
    jour: app_commands.Choice[int] = None,
    heure: str = None,
):
    if not await _require_cine_admin(interaction):
        return

    # Aucun argument : on désactive l'annonce.
    if salon is None and jour is None and heure is None:
        await interaction.response.defer(ephemeral=True)
        set_cine(interaction.guild_id, channel_id=None)
        refresh_cine_schedule(interaction.guild_id)
        await interaction.followup.send("Annonce du Cinédimanche désactivée.", ephemeral=True)
        return

    parsed = None
    if heure is not None:
        parsed = parse_heure(heure)
        if parsed is None:
            await interaction.response.send_message(
                "Heure invalide. Exemples : `12h`, `18h30`, `20:15`.", ephemeral=True
            )
            return

    await interaction.response.defer(ephemeral=True)
    cfg = get_cine_config(interaction.guild_id) or {}
    fields = {}
    if salon is not None:
        fields["channel_id"] = salon.id
    if jour is not None:
        fields["announce_day"] = jour.value
    if parsed is not None:
        fields["announce_hour"], fields["announce_minute"] = parsed
    # Si on ne change que le jour OU que l'heure, on fixe aussi l'autre valeur
    # (par défaut ou déjà réglée) pour que le planning soit toujours complet.
    day, hour, minute = cine_schedule_of({**cfg, **fields})
    fields.update(announce_day=day, announce_hour=hour, announce_minute=minute)
    set_cine(interaction.guild_id, **fields)
    refresh_cine_schedule(interaction.guild_id)

    cfg = get_cine_config(interaction.guild_id) or {}
    if not cfg.get("channel_id"):
        await interaction.followup.send(
            f"Planning enregistré : {format_cine_schedule(cfg)}.\n"
            "⚠️ Aucun salon défini : relance `/cine config` et choisis un salon.",
            ephemeral=True,
        )
        return
    await interaction.followup.send(
        f"Le film sera annoncé dans <#{cfg['channel_id']}> {format_cine_schedule(cfg)} (heure de Paris) ✅",
        ephemeral=True,
    )


async def cine_film(
    interaction: discord.Interaction,
    titre: app_commands.Range[str, 1, 100],
    propose_par: app_commands.Range[str, 1, 40] = None,
    numero: app_commands.Range[int, 1, 9999] = None,
):
    if not await _require_cine_admin(interaction):
        return
    await interaction.response.defer(ephemeral=True)
    set_cine(interaction.guild_id, film=titre.strip(), film_by=propose_par, film_num=numero, film_poster=None)
    cfg = get_cine_config(interaction.guild_id)
    suite = "" if cfg and cfg.get("channel_id") else "\n⚠️ Aucun salon défini : utilise `/cine config`."
    await interaction.followup.send(f"Film enregistré : **{titre.strip()}** ✅{suite}", ephemeral=True)


@cine_group.command(name="config", description="Configurer le Cinédimanche pas à pas")
async def cine_config_command(interaction: discord.Interaction):
    if not await _require_cine_admin(interaction):
        return
    await interaction.response.defer(ephemeral=True)
    cfg = get_cine_config(interaction.guild_id) or {}
    day, hour, minute = cine_schedule_of(cfg)

    def ask_day(channel):
        step = WizardView()
        select = discord.ui.Select(
            placeholder="Jour de l'annonce",
            options=[discord.SelectOption(label=j.capitalize(), value=str(n)) for n, j in enumerate(JOURS)],
        )

        async def pick_day(i, values):
            jour = app_commands.Choice(name=JOURS[int(values[0])], value=int(values[0]))
            field = discord.ui.TextInput(label="Heure de Paris (ex : 12h, 18h30)",
                                         default=f"{hour}h{minute:02d}", max_length=5)

            async def done(i2, heure):
                await cine_salon(i2, channel, jour, heure)
            await i.response.send_modal(WizardModal("Heure de l'annonce", [field], done))
        add_select(step, select, pick_day)
        return step

    async def chosen(i: discord.Interaction, option: str):
        view = WizardView()
        if option == "salon":
            async def pick(i2, channel):
                await show_step(i2, "Quel jour ?", ask_day(channel))

            async def keep(i2):
                await show_step(i2, "Quel jour ?", ask_day(None))

            async def disable(i2):
                await finish(i2, view, cine_salon, None, None, None)
            add_channel_select(view, "Salon des annonces", pick)
            if cfg.get("channel_id"):
                add_button(view, "Garder le salon actuel", keep)
                add_button(view, "Désactiver", disable, discord.ButtonStyle.danger)
            await show_step(i, "Dans quel salon annoncer le film ?", view)
        elif option == "film":
            fields = [
                discord.ui.TextInput(label="Titre du film", placeholder="Alien (1979)", max_length=100),
                discord.ui.TextInput(label="Proposé par (facultatif)", required=False, max_length=40),
                discord.ui.TextInput(label="Numéro (facultatif)", required=False, max_length=4),
            ]

            async def done(i2, titre, propose_par, numero):
                if not titre or (numero and not (numero.isdecimal() and int(numero) > 0)):
                    await i2.response.send_message(
                        "Il faut un titre, et un numéro entre 1 et 9999 (ou rien). Relance `/cine config`.",
                        ephemeral=True,
                    )
                    return
                await cine_film(i2, titre, propose_par or None, int(numero) if numero else None)
            await i.response.send_modal(WizardModal("Film prévu", fields, done))
        else:
            announce = option == "annoncer"

            async def confirm(i2):
                await finish(i2, view, cine_annoncer if announce else cine_effacer)

            async def cancel(i2):
                view.stop()
                await show_step(i2, "Annulé.", None)
            add_button(view, "Confirmer", confirm, discord.ButtonStyle.danger)
            add_button(view, "Annuler", cancel)
            question = "Envoyer l'annonce maintenant, avec @everyone ?" if announce else "Effacer le film prévu ?"
            await show_step(i, question, view)

    await interaction.followup.send("Configuration du Cinédimanche :", view=menu({
        "salon": "Salon, jour et heure",
        "film": "Définir le film",
        "effacer": "Effacer le film",
        "annoncer": "Annoncer maintenant",
    }, chosen), ephemeral=True)


@cine_group.command(name="voir", description="Voir le film prévu et la configuration de l'annonce")
async def cine_voir(interaction: discord.Interaction):
    if not await _require_cine_admin(interaction):
        return
    await interaction.response.defer(ephemeral=True)
    cfg = get_cine_config(interaction.guild_id) or {}
    film = cfg.get("film")
    embed = discord.Embed(title="Cinédimanche", color=EMBED_COLOR)
    embed.add_field(
        name="Film prévu",
        value=(f"**{film}**" + (f" (proposé par {cfg['film_by']})" if cfg.get("film_by") else "")) if film else "*aucun*",
        inline=False,
    )
    embed.add_field(name="Numéro", value=str(cfg["film_num"]) if cfg.get("film_num") else "*non défini*")
    embed.add_field(name="Salon", value=f"<#{cfg['channel_id']}>" if cfg.get("channel_id") else "*non configuré (désactivé)*")
    now = datetime.now(PARIS)
    schedule = cine_schedule_of(cfg)
    prochaine = next_cine_slot(now, schedule)
    etat = []
    if not cfg.get("channel_id"):
        etat.append("⚠️ aucun salon défini")
    if not film:
        etat.append("⚠️ aucun film défini")
    embed.add_field(
        name="Annonce",
        value=(
            f"{format_cine_schedule(cfg)} (heure de Paris)\n"
            f"Prochain créneau : {prochaine.strftime('%d/%m à %Hh%M')}\n"
            f"Heure actuelle du bot : {now.strftime('%d/%m %Hh%M')}\n"
            + ("\n".join(etat) if etat else "✅ tout est prêt")
        ),
        inline=False,
    )
    await interaction.followup.send(embed=embed, ephemeral=True)


async def cine_effacer(interaction: discord.Interaction):
    if not await _require_cine_admin(interaction):
        return
    await interaction.response.defer(ephemeral=True)
    set_cine(interaction.guild_id, film=None, film_by=None, film_num=None, film_poster=None)
    await interaction.followup.send("Film prévu effacé.", ephemeral=True)


async def cine_annoncer(interaction: discord.Interaction):
    if not await _require_cine_admin(interaction):
        return
    await interaction.response.defer(ephemeral=True)
    cfg = get_cine_config(interaction.guild_id)
    if not cfg or not cfg.get("channel_id"):
        await interaction.followup.send("Aucun salon défini : utilise d'abord `/cine config`.", ephemeral=True)
        return
    if not cfg.get("film"):
        await interaction.followup.send("Aucun film défini : utilise d'abord `/cine config`.", ephemeral=True)
        return
    ok = await send_cine_announcement(cfg)
    await interaction.followup.send(
        "Annonce envoyée ✅ (le film prévu a été effacé)." if ok else "Envoi impossible (salon introuvable ou permission manquante).",
        ephemeral=True,
    )


bot.tree.add_command(cine_group)


# ---------------------------------------------------------------------------
# Boîte à idées de streams (anonyme)
# ---------------------------------------------------------------------------
# Rien sur l'auteur n'est enregistré en base ni écrit dans les logs.

async def _tell_author(author: discord.abc.User, texte: str):
    """Message privé à l'auteur ; ignoré s'il a fermé ses MP."""
    try:
        await author.send(texte[:2000], allowed_mentions=discord.AllowedMentions.none())
    except discord.HTTPException:
        pass


def idea_title(texte: str) -> str:
    """Titre du post : la première ligne de l'idée (100 caractères max sur Discord)."""
    lignes = texte.strip().splitlines()
    titre = " ".join(lignes[0].split()) if lignes else ""
    if len(titre) > 90:
        titre = titre[:89].rstrip() + "…"
    return titre or "Idée de stream"


async def handle_idea(message: discord.Message, forum_id: int):
    """Supprime le message puis publie l'idée dans le forum."""
    # Les messages système (épinglage, etc.) ne sont pas des idées.
    if message.type not in (discord.MessageType.default, discord.MessageType.reply):
        return

    texte = message.content.strip()
    titre = idea_title(message.clean_content)

    # On supprime D'ABORD : si c'est impossible, on ne publie pas, sinon le
    # message resterait visible à côté du post et l'anonymat serait perdu.
    try:
        await message.delete()
    except discord.NotFound:
        return  # déjà supprimé (modération, ou déjà traité)
    except discord.Forbidden:
        print(f"[idees] Permission « Gérer les messages » manquante sur {message.guild.name}.")
        return

    if not texte:
        await _tell_author(
            message.author,
            "Ton message a été retiré de la boîte à idées : seul le texte est pris en compte. "
            "Réécris ton idée en quelques mots 🙂",
        )
        return

    echec = (
        "⚠️ Ton idée n'a pas pu être publiée, préviens un admin. "
        "Voici ton texte pour ne pas le perdre :\n\n" + texte
    )
    forum = message.guild.get_channel(forum_id)
    if forum is None:
        print(f"[idees] Forum {forum_id} introuvable sur {message.guild.name}.")
        await _tell_author(message.author, echec)
        return

    try:
        post = await forum.create_thread(
            name=titre,
            # En embed : accepte les longs messages et ne notifie personne,
            # même si l'idée contient @everyone ou des mentions.
            embed=discord.Embed(description=texte[:4096], color=EMBED_COLOR),
        )
    except discord.HTTPException as e:
        print(f"[idees] Publication impossible sur {message.guild.name} : {e!r}")
        await _tell_author(message.author, echec)
        return

    try:
        await post.message.add_reaction("✅")
        await post.message.add_reaction("❌")
    except discord.HTTPException as e:
        print(f"[idees] Réactions impossibles sur {message.guild.name} : {e!r}")


async def catch_up_ideas():
    """Traite les idées écrites pendant que le bot était éteint ou en veille."""
    for guild_id, cfg in list(IDEA_CONFIGS.items()):
        channel = bot.get_channel(cfg["channel_id"])
        if channel is None:
            continue
        try:
            async for message in channel.history(
                after=discord.Object(id=cfg["since_id"]), limit=None, oldest_first=True
            ):
                if not message.author.bot and not message.pinned:
                    await handle_idea(message, cfg["forum_id"])
        except discord.HTTPException as e:
            print(f"[idees] Rattrapage impossible (serveur {guild_id}) : {e!r}")


idees_group = app_commands.Group(name="idees", description="Boîte à idées de streams")


async def idees_apply(
    interaction: discord.Interaction,
    salon: discord.TextChannel = None,
    forum: discord.ForumChannel = None,
):
    if interaction.guild is None:
        await interaction.response.send_message("Cette commande doit être utilisée sur un serveur.", ephemeral=True)
        return
    if not interaction.user.guild_permissions.manage_guild:
        await interaction.response.send_message(
            "Il te faut la permission \"Gérer le serveur\" pour configurer la boîte à idées.", ephemeral=True
        )
        return

    await interaction.response.defer(ephemeral=True)

    if salon is None and forum is None:
        delete_idea_config(interaction.guild_id)
        await interaction.followup.send("Boîte à idées désactivée.", ephemeral=True)
        return
    if salon is None or forum is None:
        await interaction.followup.send("Précise les deux paramètres : `salon` et `forum`.", ephemeral=True)
        return

    # On vérifie les permissions maintenant, plutôt que de perdre une idée plus tard.
    dans_salon = salon.permissions_for(interaction.guild.me)
    dans_forum = forum.permissions_for(interaction.guild.me)
    manque = [
        f"{nom} dans {lieu.mention}"
        for ok, nom, lieu in (
            (dans_salon.view_channel, "Voir le salon", salon),
            (dans_salon.send_messages, "Envoyer des messages", salon),
            (dans_salon.manage_messages, "Gérer les messages", salon),
            (dans_salon.read_message_history, "Voir les anciens messages", salon),
            (dans_forum.view_channel, "Voir le salon", forum),
            (dans_forum.send_messages, "Créer des posts", forum),
            (dans_forum.embed_links, "Intégrer des liens", forum),
            (dans_forum.add_reactions, "Ajouter des réactions", forum),
            (dans_forum.read_message_history, "Voir les anciens messages", forum),
        )
        if not ok
    ]
    if manque:
        await interaction.followup.send("Il me manque des permissions :\n- " + "\n- ".join(manque), ephemeral=True)
        return
    if forum.flags.require_tag:
        await interaction.followup.send(
            f"{forum.mention} exige un tag sur chaque post : désactive cette option dans les réglages du forum.",
            ephemeral=True,
        )
        return

    annonce = await salon.send(
        "💡 **Boîte à idées de streams**\n"
        "Écris ton idée ici, un message par idée (texte uniquement). Ton message est supprimé "
        f"puis republié anonymement dans {forum.mention}, où tout le monde peut voter ✅ ou ❌."
    )
    set_idea_config(interaction.guild_id, salon.id, forum.id, annonce.id)
    await interaction.followup.send(
        f"Boîte à idées activée : {salon.mention} → {forum.mention} ✅", ephemeral=True
    )


@idees_group.command(name="config", description="Configurer la boîte à idées pas à pas")
async def idees_config(interaction: discord.Interaction):
    if interaction.guild is None or not interaction.user.guild_permissions.manage_guild:
        await interaction.response.send_message(
            "Il te faut la permission \"Gérer le serveur\" sur un serveur.", ephemeral=True
        )
        return

    async def chosen(i: discord.Interaction, option: str):
        view = WizardView()
        if option == "desactiver":
            await finish(i, view, idees_apply, None, None)
            return

        async def pick_channel(i2, salon):
            step = WizardView()

            async def pick_forum(i3, forum):
                await finish(i3, step, idees_apply, salon, forum)
            add_channel_select(step, "Forum des idées", pick_forum, discord.ChannelType.forum)
            await show_step(i2, "Dans quel forum publier les idées ?", step)
        add_channel_select(view, "Salon des idées", pick_channel)
        await show_step(i, "Dans quel salon écrire les idées ? (chaque message y sera supprimé)", view)

    await interaction.response.send_message("Configuration de la boîte à idées :", view=menu({
        "activer": "Choisir le salon et le forum",
        "desactiver": "Désactiver la boîte à idées",
    }, chosen), ephemeral=True)


bot.tree.add_command(idees_group)


# ---------------------------------------------------------------------------
# Rôles à choix : un panneau (embed + menu des catégories) dans un salon.
# Le membre choisit une catégorie, puis coche ou décoche ses rôles.
# ---------------------------------------------------------------------------

ROLE_PANEL_TITLE = "Choisissez vos rôles !"
ROLE_PANEL_TEXT = (
    "Vous pouvez choisir vos rôles grâce au menu déroulant ci-dessous.\n\n"
    "**Merci de ne pas spammer les choix de rôles pour éviter tout souci !**"
)
ROLE_PANEL_COLOR = 0x9B5CF6
# Image affichée dans le panneau (à placer à côté de bot.py).
ROLE_PANEL_IMAGE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "roles_banner.jpg")
# Permissions qu'un rôle en libre-service ne doit jamais donner.
ROLE_FORBIDDEN_PERMS = (
    "administrator", "manage_guild", "manage_roles", "manage_channels", "manage_messages",
    "manage_webhooks", "manage_nicknames", "manage_expressions", "manage_threads", "manage_events",
    "kick_members", "ban_members", "moderate_members", "mention_everyone", "view_audit_log",
    "move_members", "mute_members", "deafen_members",
)


def db_rows(query: str, params: tuple = ()) -> list[dict]:
    with get_db() as db, db.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(query, params)
        return [dict(r) for r in cur.fetchall()] if cur.description else []


def get_role_categories(guild_id: int) -> list[dict]:
    return db_rows("SELECT id, name FROM role_categories WHERE guild_id = %s ORDER BY id", (guild_id,))


def get_category_roles(guild_id: int, category_id: int) -> list[int]:
    rows = db_rows(
        "SELECT c.role_id FROM role_choices c JOIN role_categories k ON k.id = c.category_id "
        "WHERE k.guild_id = %s AND k.id = %s",
        (guild_id, category_id),
    )
    return [r["role_id"] for r in rows]


def get_category_emojis(category_id: int) -> dict[int, str]:
    rows = db_rows("SELECT role_id, emoji FROM role_choices WHERE category_id = %s", (category_id,))
    return {r["role_id"]: r["emoji"] for r in rows if r["emoji"]}


def parse_role_emoji(guild: discord.Guild, text: str) -> str | None:
    """Emoji classique (🎮) ou emoji du serveur (:nom:). None s'il n'est pas reconnu."""
    text = text.strip()
    if emoji.is_emoji(text):
        return text
    match = re.fullmatch(r"<a?:\w+:(\d+)>", text)
    if match:
        found = discord.utils.get(guild.emojis, id=int(match.group(1)))
    else:
        found = discord.utils.get(guild.emojis, name=text.strip(":"))
    return str(found) if found else None


def usable_emoji(guild: discord.Guild, value: str | None) -> str | None:
    """Écarte un emoji du serveur supprimé depuis (Discord refuserait le menu)."""
    return parse_role_emoji(guild, value) if value else None


def get_role_panel(guild_id: int) -> dict:
    rows = db_rows("SELECT * FROM role_panel WHERE guild_id = %s", (guild_id,))
    return rows[0] if rows else {}


def save_role_panel(guild_id: int, **fields):
    columns = [c for c in ("channel_id", "message_id", "title", "body") if c in fields]
    db_rows(
        f"INSERT INTO role_panel (guild_id, {', '.join(columns)}) VALUES (%s{', %s' * len(columns)}) "
        f"ON CONFLICT (guild_id) DO UPDATE SET {', '.join(f'{c} = EXCLUDED.{c}' for c in columns)}",
        (guild_id, *[fields[c] for c in columns]),
    )


def role_refusal(role: discord.Role) -> str | None:
    """Pourquoi ce rôle ne peut pas être en libre-service (None s'il le peut)."""
    if role.is_default() or role.managed:
        return "rôle automatique ou géré par une application"
    if any(getattr(role.permissions, p, False) for p in ROLE_FORBIDDEN_PERMS):
        return "il donne des permissions de modération"
    if role >= role.guild.me.top_role:
        return "il est au-dessus de mon rôle (remonte mon rôle dans la liste)"
    return None


def role_panel_message(panel: dict) -> tuple[discord.Embed, list[discord.File]]:
    """L'embed du panneau et son image (liste vide si le fichier manque)."""
    # Le dernier paragraphe du texte passe sous la bannière, dans le pied de page.
    text = (panel.get("body") or ROLE_PANEL_TEXT).replace("\r\n", "\n").strip()
    body, separator, footer = text.rpartition("\n\n")
    if not separator:
        body, footer = text, ""
    embed = discord.Embed(
        title=panel.get("title") or ROLE_PANEL_TITLE,
        description=body.strip(),
        color=ROLE_PANEL_COLOR,
    )
    if footer:
        # Le pied de page n'interprète pas le gras ni le soulignement.
        embed.set_footer(text=footer.replace("**", "").replace("__", ""))
    if not os.path.isfile(ROLE_PANEL_IMAGE):
        print(f"Image du panneau introuvable : {ROLE_PANEL_IMAGE}")
        return embed, []
    embed.set_image(url="attachment://roles_banner.jpg")
    return embed, [discord.File(ROLE_PANEL_IMAGE, filename="roles_banner.jpg")]


class RolePanelView(discord.ui.View):
    """Menu persistant du panneau (fonctionne encore après un redémarrage)."""

    def __init__(self, categories: list | None = None):
        super().__init__(timeout=None)
        self.pick.options = [
            discord.SelectOption(label=c["name"], value=str(c["id"])) for c in (categories or [])
        ] or [discord.SelectOption(label="Aucune catégorie", value="0")]

    @discord.ui.select(custom_id="role_panel_select", placeholder="Choisis tes rôles")
    async def pick(self, interaction: discord.Interaction, select: discord.ui.Select):
        await interaction.response.defer(ephemeral=True, thinking=True)
        guild, member = interaction.guild, interaction.user
        category_id = int(select.values[0])
        roles = [guild.get_role(i) for i in get_category_roles(guild.id, category_id)]
        roles = sorted((r for r in roles if r and not role_refusal(r)), reverse=True)[:25]

        # Remet le menu à zéro, sinon on ne peut pas rechoisir la même catégorie.
        try:
            await interaction.message.edit(view=RolePanelView(get_role_categories(guild.id)))
        except discord.HTTPException:
            pass

        if not roles:
            await interaction.followup.send("Aucun rôle disponible dans cette catégorie pour le moment.", ephemeral=True)
            return

        owned = {r.id for r in member.roles}
        view = WizardView()
        icons = get_category_emojis(category_id)
        menu_roles = discord.ui.Select(
            placeholder="Coche les rôles que tu veux",
            min_values=0,
            max_values=len(roles),
            options=[
                discord.SelectOption(
                    label=r.name[:100], value=str(r.id), default=r.id in owned,
                    emoji=usable_emoji(guild, icons.get(r.id)),
                )
                for r in roles
            ],
        )

        async def apply(i: discord.Interaction, values):
            await i.response.defer()
            wanted = {int(v) for v in values}
            current = {r.id for r in i.user.roles}
            to_add = [r for r in roles if r.id in wanted and r.id not in current and not role_refusal(r)]
            to_remove = [r for r in roles if r.id not in wanted and r.id in current]
            try:
                if to_add:
                    await i.user.add_roles(*to_add, reason="Rôles à choix")
                if to_remove:
                    await i.user.remove_roles(*to_remove, reason="Rôles à choix")
            except discord.HTTPException:
                text = "Je n'ai pas pu modifier tes rôles. Préviens un admin (permission « Gérer les rôles »)."
            else:
                lines = []
                if to_add:
                    lines.append("✅ Ajouté : " + ", ".join(r.mention for r in to_add))
                if to_remove:
                    lines.append("➖ Retiré : " + ", ".join(r.mention for r in to_remove))
                text = "\n".join(lines) or "Aucun changement."
            view.stop()
            await i.edit_original_response(content=text, view=None)

        add_select(view, menu_roles, apply)
        await interaction.followup.send("Tes rôles (décoche pour retirer) :", view=view, ephemeral=True)


async def refresh_role_panel(guild: discord.Guild) -> bool:
    """Met à jour le panneau déjà publié. False s'il n'y en a pas (ou plus)."""
    panel = get_role_panel(guild.id)
    channel = guild.get_channel(panel.get("channel_id") or 0)
    if channel is None or not panel.get("message_id"):
        return False
    embed, files = role_panel_message(panel)
    try:
        await channel.get_partial_message(panel["message_id"]).edit(
            embed=embed, attachments=files, view=RolePanelView(get_role_categories(guild.id))
        )
    except discord.HTTPException:
        return False
    return True


async def roles_reply(interaction: discord.Interaction, text: str):
    await interaction.followup.send(text, ephemeral=True, allowed_mentions=discord.AllowedMentions.none())


async def roles_category_add(interaction: discord.Interaction, name: str):
    await interaction.response.defer(ephemeral=True)
    categories = get_role_categories(interaction.guild_id)
    if not name:
        return await roles_reply(interaction, "Il faut donner un nom à la catégorie.")
    if any(c["name"].casefold() == name.casefold() for c in categories):
        return await roles_reply(interaction, "Cette catégorie existe déjà.")
    if len(categories) >= 25:
        return await roles_reply(interaction, "Maximum 25 catégories.")
    db_rows("INSERT INTO role_categories (guild_id, name) VALUES (%s, %s)", (interaction.guild_id, name))
    await refresh_role_panel(interaction.guild)
    await roles_reply(interaction, f"Catégorie **{name}** créée ✅ Ajoute-lui des rôles avec `/roles config`.")


async def roles_category_delete(interaction: discord.Interaction, category_id: str):
    await interaction.response.defer(ephemeral=True)
    db_rows("DELETE FROM role_categories WHERE guild_id = %s AND id = %s", (interaction.guild_id, int(category_id)))
    await refresh_role_panel(interaction.guild)
    await roles_reply(interaction, "Catégorie supprimée ✅ (les membres gardent leurs rôles)")


async def roles_add(interaction: discord.Interaction, category_id: int, picked, emoji_text: str):
    """Ajoute un rôle avec son emoji ; sur un rôle déjà présent, change l'emoji."""
    await interaction.response.defer(ephemeral=True)
    existing = set(get_category_roles(interaction.guild_id, category_id))
    role = interaction.guild.get_role(picked.id)
    if role is None:
        return await roles_reply(interaction, "Rôle introuvable.")
    reason = role_refusal(role)
    if not reason and interaction.user.id != interaction.guild.owner_id and role >= interaction.user.top_role:
        reason = "il est au-dessus de ton propre rôle"
    if not reason and role.id not in existing and len(existing) >= 25:
        reason = "maximum 25 rôles par catégorie"
    if reason:
        return await roles_reply(interaction, f"⚠️ Refusé — {role.mention} : {reason}")
    icon = None
    if emoji_text:
        icon = parse_role_emoji(interaction.guild, emoji_text)
        if icon is None:
            return await roles_reply(
                interaction, "Emoji non reconnu. Mets un seul emoji (🎮) ou un emoji du serveur (`:nom:`)."
            )
    db_rows(
        "INSERT INTO role_choices (category_id, role_id, emoji) VALUES (%s, %s, %s) "
        "ON CONFLICT (category_id, role_id) DO UPDATE SET emoji = EXCLUDED.emoji",
        (category_id, role.id, icon),
    )
    verb = "mis à jour" if role.id in existing else "ajouté"
    await roles_reply(interaction, f"✅ Rôle {verb} : {icon or ''} {role.mention}")


async def roles_remove(interaction: discord.Interaction, category_id: int, role_ids: list):
    await interaction.response.defer(ephemeral=True)
    for role_id in role_ids:
        db_rows("DELETE FROM role_choices WHERE category_id = %s AND role_id = %s", (category_id, int(role_id)))
    await roles_reply(interaction, "Rôles retirés de la catégorie ✅")


async def roles_publish(interaction: discord.Interaction, channel: discord.TextChannel):
    await interaction.response.defer(ephemeral=True)
    categories = get_role_categories(interaction.guild_id)
    if not categories:
        return await roles_reply(interaction, "Crée d'abord au moins une catégorie.")
    panel = get_role_panel(interaction.guild_id)
    try:
        embed, files = role_panel_message(panel)
        message = await channel.send(embed=embed, files=files, view=RolePanelView(categories))
    except discord.HTTPException:
        return await roles_reply(interaction, f"Je ne peux pas écrire dans {channel.mention} (messages, liens intégrés et fichiers joints).")
    old = interaction.guild.get_channel(panel.get("channel_id") or 0)
    save_role_panel(interaction.guild_id, channel_id=channel.id, message_id=message.id)
    if old and panel.get("message_id"):
        try:
            await old.get_partial_message(panel["message_id"]).delete()
        except discord.HTTPException:
            pass
    await roles_reply(interaction, f"Panneau publié dans {channel.mention} ✅")


async def roles_text(interaction: discord.Interaction, title: str, body: str):
    await interaction.response.defer(ephemeral=True)
    save_role_panel(interaction.guild_id, title=title, body=body)
    updated = await refresh_role_panel(interaction.guild)
    await roles_reply(interaction, "Texte mis à jour ✅" + ("" if updated else " (publie le panneau pour le voir)"))


async def roles_show(interaction: discord.Interaction):
    await interaction.response.defer(ephemeral=True)
    embed = discord.Embed(title="Rôles à choix", color=ROLE_PANEL_COLOR)
    for category in get_role_categories(interaction.guild_id):
        ids = get_category_roles(interaction.guild_id, category["id"])
        icons = get_category_emojis(category["id"])
        text = "\n".join(f"{icons.get(i, '▫️')} <@&{i}>" for i in ids) or "*aucun rôle*"
        embed.add_field(name=category["name"], value=text[:1024], inline=False)
    if not embed.fields:
        embed.description = "Aucune catégorie pour le moment."
    panel = get_role_panel(interaction.guild_id)
    if panel.get("channel_id"):
        embed.add_field(name="Panneau publié dans", value=f"<#{panel['channel_id']}>", inline=False)
    await interaction.followup.send(embed=embed, ephemeral=True)


roles_group = app_commands.Group(name="roles", description="Rôles à choix")


@roles_group.command(name="config", description="Configurer les rôles à choix pas à pas")
async def roles_config(interaction: discord.Interaction):
    perms = interaction.user.guild_permissions if interaction.guild else None
    if perms is None or not (perms.manage_guild and perms.manage_roles):
        await interaction.response.send_message(
            "Il te faut les permissions « Gérer le serveur » et « Gérer les rôles ».", ephemeral=True
        )
        return
    await interaction.response.defer(ephemeral=True)
    categories = get_role_categories(interaction.guild_id)
    panel = get_role_panel(interaction.guild_id)

    def pick_category(callback) -> WizardView:
        view = WizardView()
        select = discord.ui.Select(
            placeholder="Choisis une catégorie",
            options=[discord.SelectOption(label=c["name"], value=str(c["id"])) for c in categories],
        )

        async def chosen(i, values):
            await callback(i, view, int(values[0]))
        add_select(view, select, chosen)
        return view

    async def chosen(i: discord.Interaction, option: str):
        if option == "cat-creer":
            field = discord.ui.TextInput(label="Nom (ex : Jeux, Sports)", max_length=80)
            await i.response.send_modal(WizardModal("Nouvelle catégorie", [field], roles_category_add))
        elif option == "texte":
            fields = [
                discord.ui.TextInput(label="Titre", max_length=256,
                                     default=panel.get("title") or ROLE_PANEL_TITLE),
                discord.ui.TextInput(label="Texte", style=discord.TextStyle.paragraph, max_length=2000,
                                     default=panel.get("body") or ROLE_PANEL_TEXT),
            ]
            await i.response.send_modal(WizardModal("Texte du panneau", fields, roles_text))
        elif option == "voir":
            await roles_show(i)
        elif option == "publier":
            view = WizardView()

            async def publish(i2, channel):
                await finish(i2, view, roles_publish, channel)
            add_channel_select(view, "Salon du panneau", publish)
            await show_step(i, "Dans quel salon publier le panneau ?", view)
        elif not categories:
            await show_step(i, "Crée d'abord une catégorie avec `/roles config`.", None)
        elif option == "cat-supprimer":
            async def delete(i2, view, category_id):
                await finish(i2, view, roles_category_delete, str(category_id))
            await show_step(i, "Quelle catégorie supprimer ?", pick_category(delete))
        elif option == "role-ajouter":
            async def then_roles(i2, _view, category_id):
                step = WizardView()

                async def picked(i3, values):
                    role = values[0]
                    field = discord.ui.TextInput(
                        label="Emoji du rôle (ex : 🎮 ou :nom:)",
                        default=get_category_emojis(category_id).get(role.id),
                        required=False,
                        max_length=80,
                    )

                    async def submit(i4, text):
                        await roles_add(i4, category_id, role, text)
                    await i3.response.send_modal(WizardModal("Emoji du rôle", [field], submit))
                add_select(step, discord.ui.RoleSelect(placeholder="Rôle à ajouter"), picked)
                await show_step(i2, "Quel rôle ajouter (ou modifier) ?", step)
            await show_step(i, "Dans quelle catégorie ?", pick_category(then_roles))
        else:
            async def then_remove(i2, _view, category_id):
                ids = get_category_roles(i2.guild_id, category_id)[:25]
                if not ids:
                    await show_step(i2, "Cette catégorie n'a aucun rôle.", None)
                    return
                step = WizardView()
                select = discord.ui.Select(
                    placeholder="Rôles à retirer",
                    max_values=len(ids),
                    options=[
                        discord.SelectOption(
                            label=(r.name if (r := i2.guild.get_role(x)) else f"Rôle supprimé ({x})")[:100],
                            value=str(x),
                        )
                        for x in ids
                    ],
                )

                async def picked(i3, values):
                    await finish(i3, step, roles_remove, category_id, values)
                add_select(step, select, picked)
                await show_step(i2, "Quels rôles retirer ?", step)
            await show_step(i, "Dans quelle catégorie ?", pick_category(then_remove))

    await interaction.followup.send("Configuration des rôles à choix :", view=menu({
        "cat-creer": "Créer une catégorie",
        "role-ajouter": "Ajouter un rôle et son emoji",
        "publier": "Publier le panneau dans un salon",
        "role-retirer": "Retirer des rôles d'une catégorie",
        "cat-supprimer": "Supprimer une catégorie",
        "texte": "Modifier le texte du panneau",
        "voir": "Voir la configuration",
    }, chosen), ephemeral=True)


bot.tree.add_command(roles_group)


# ---------------------------------------------------------------------------
# Réseaux : un panneau avec un menu déroulant. Le membre choisit un réseau et
# reçoit (lui seul) l'embed avec le lien.
# ---------------------------------------------------------------------------

LINK_PANEL_TITLE = "Mes réseaux"
LINK_PANEL_TEXT = "Choisis un réseau dans le menu ci-dessous."
LINK_PANEL_COLOR = 0x9B5CF6
LINK_COLOR_NAMES = {
    "rouge": 0xED4245, "orange": 0xE67E22, "jaune": 0xFEE75C, "vert": 0x57F287,
    "bleu": 0x3498DB, "violet": 0x9B5CF6, "rose": 0xEB459E, "blanc": 0xFFFFFF, "noir": 0x010101,
}


def parse_color(text: str) -> int | None:
    """« #9146FF », « 9146FF » ou un nom (« rose »). None si non reconnu."""
    value = text.strip().lower()
    if value in LINK_COLOR_NAMES:
        return LINK_COLOR_NAMES[value]
    value = value.removeprefix("#")
    return int(value, 16) if re.fullmatch(r"[0-9a-f]{6}", value) else None


def get_links(guild_id: int) -> list[dict]:
    return db_rows("SELECT * FROM link_networks WHERE guild_id = %s ORDER BY id", (guild_id,))


def get_link_panel(guild_id: int) -> dict:
    rows = db_rows("SELECT * FROM link_panel WHERE guild_id = %s", (guild_id,))
    return rows[0] if rows else {}


def save_link_panel(guild_id: int, **fields):
    columns = [c for c in ("channel_id", "message_id", "title", "body") if c in fields]
    db_rows(
        f"INSERT INTO link_panel (guild_id, {', '.join(columns)}) VALUES (%s{', %s' * len(columns)}) "
        f"ON CONFLICT (guild_id) DO UPDATE SET {', '.join(f'{c} = EXCLUDED.{c}' for c in columns)}",
        (guild_id, *[fields[c] for c in columns]),
    )


def link_message(link: dict) -> tuple[discord.Embed, discord.ui.View]:
    """L'embed d'un réseau et son bouton de redirection."""
    title = f"{link['emoji']} {link['name']}" if link["emoji"] else link["name"]
    # Un emoji du serveur s'affiche dans la description, pas dans un titre.
    if link["emoji"] and link["emoji"].startswith("<"):
        title = link["name"]
    embed = discord.Embed(
        title=title,
        url=link["url"],
        description=link["description"] or link["url"],
        color=LINK_PANEL_COLOR if link["color"] is None else link["color"],
    )
    view = discord.ui.View(timeout=None)
    view.add_item(discord.ui.Button(label=link["name"][:80], url=link["url"], emoji=link["emoji"]))
    return embed, view


class LinkPanelView(discord.ui.LayoutView):
    """Panneau persistant : texte et menu dans un même cadre, donc de même largeur."""

    def __init__(self, panel: dict | None = None, links: list | None = None):
        super().__init__(timeout=None)
        panel = panel or {}
        select = discord.ui.Select(
            custom_id="link_panel_select",
            placeholder="Choisis un réseau",
            options=[
                discord.SelectOption(label=x["name"], value=str(x["id"]), emoji=x["emoji"]) for x in (links or [])
            ] or [discord.SelectOption(label="Aucun réseau", value="0")],
        )

        async def chosen(interaction: discord.Interaction):
            await self.pick(interaction, select)
        select.callback = chosen
        self.add_item(discord.ui.Container(
            discord.ui.TextDisplay(f"### {panel.get('title') or LINK_PANEL_TITLE}"),
            discord.ui.TextDisplay(panel.get("body") or LINK_PANEL_TEXT),
            discord.ui.ActionRow(select),
            accent_colour=LINK_PANEL_COLOR,
        ))

    async def pick(self, interaction: discord.Interaction, select: discord.ui.Select):
        await interaction.response.defer(ephemeral=True, thinking=True)
        link_id = int(select.values[0])
        links = get_links(interaction.guild_id)
        # Remet le menu à zéro, sinon on ne peut pas rechoisir le même réseau.
        try:
            await interaction.message.edit(view=LinkPanelView(get_link_panel(interaction.guild_id), links))
        except discord.HTTPException:
            pass
        link = next((x for x in links if x["id"] == link_id), None)
        if link is None:
            await interaction.followup.send("Ce réseau n'est plus disponible.", ephemeral=True)
            return
        embed, view = link_message(link)
        try:
            await interaction.followup.send(embed=embed, view=view, ephemeral=True)
        except discord.HTTPException:
            traceback.print_exc()
            await interaction.followup.send(link["url"], ephemeral=True)


async def refresh_link_panel(guild: discord.Guild) -> bool:
    panel = get_link_panel(guild.id)
    channel = guild.get_channel(panel.get("channel_id") or 0)
    if channel is None or not panel.get("message_id"):
        return False
    try:
        await channel.get_partial_message(panel["message_id"]).edit(
            view=LinkPanelView(panel, get_links(guild.id)), allowed_mentions=discord.AllowedMentions.none()
        )
    except discord.HTTPException:
        return False
    return True


async def link_add(interaction: discord.Interaction, name: str, emoji_text: str, url: str, description: str, color_text: str):
    await interaction.response.defer(ephemeral=True)
    if not name or not url:
        return await roles_reply(interaction, "Il faut un nom et un lien.")
    if "://" not in url:
        url = "https://" + url
    if not re.fullmatch(r"https?://[^\s/]+\.[^\s]+", url) or len(url) > 512:
        return await roles_reply(interaction, "Ce lien n'est pas valide (exemple : https://twitch.tv/moi).")
    icon = None
    if emoji_text:
        icon = parse_role_emoji(interaction.guild, emoji_text)
        if icon is None:
            return await roles_reply(interaction, "Emoji non reconnu (emoji classique ou emoji de ce serveur).")
    color = None
    if color_text:
        color = parse_color(color_text)
        if color is None:
            return await roles_reply(
                interaction, "Couleur non reconnue (code comme #9146FF, ou : " + ", ".join(LINK_COLOR_NAMES) + ")."
            )
    links = get_links(interaction.guild_id)
    exists = name in {x["name"] for x in links}
    if not exists and len(links) >= 25:
        return await roles_reply(interaction, "Maximum 25 réseaux.")
    db_rows(
        "INSERT INTO link_networks (guild_id, name, emoji, url, description, color) VALUES (%s, %s, %s, %s, %s, %s) "
        "ON CONFLICT (guild_id, name) DO UPDATE SET emoji = EXCLUDED.emoji, url = EXCLUDED.url, "
        "description = EXCLUDED.description, color = EXCLUDED.color",
        (interaction.guild_id, name, icon, url, description or None, color),
    )
    updated = await refresh_link_panel(interaction.guild)
    verb = "mis à jour" if exists else "ajouté"
    await roles_reply(interaction, f"✅ Réseau **{name}** {verb}." + ("" if updated else " (publie le panneau pour le voir)"))


async def link_remove(interaction: discord.Interaction, link_id: str):
    await interaction.response.defer(ephemeral=True)
    db_rows("DELETE FROM link_networks WHERE guild_id = %s AND id = %s", (interaction.guild_id, int(link_id)))
    await refresh_link_panel(interaction.guild)
    await roles_reply(interaction, "Réseau retiré ✅")


async def link_publish(interaction: discord.Interaction, channel: discord.TextChannel):
    await interaction.response.defer(ephemeral=True)
    links = get_links(interaction.guild_id)
    if not links:
        return await roles_reply(interaction, "Ajoute d'abord au moins un réseau.")
    panel = get_link_panel(interaction.guild_id)
    try:
        message = await channel.send(
            view=LinkPanelView(panel, links), allowed_mentions=discord.AllowedMentions.none()
        )
    except discord.HTTPException:
        return await roles_reply(interaction, f"Je ne peux pas écrire dans {channel.mention} (messages et liens intégrés).")
    old = interaction.guild.get_channel(panel.get("channel_id") or 0)
    save_link_panel(interaction.guild_id, channel_id=channel.id, message_id=message.id)
    if old and panel.get("message_id"):
        try:
            await old.get_partial_message(panel["message_id"]).delete()
        except discord.HTTPException:
            pass
    await roles_reply(interaction, f"Panneau publié dans {channel.mention} ✅")


async def link_text(interaction: discord.Interaction, title: str, body: str):
    await interaction.response.defer(ephemeral=True)
    save_link_panel(interaction.guild_id, title=title, body=body)
    updated = await refresh_link_panel(interaction.guild)
    await roles_reply(interaction, "Texte mis à jour ✅" + ("" if updated else " (publie le panneau pour le voir)"))


links_group = app_commands.Group(name="lien", description="Menu des réseaux")


@links_group.command(name="config", description="Configurer le menu des réseaux pas à pas")
async def link_config(interaction: discord.Interaction):
    if interaction.guild is None or not interaction.user.guild_permissions.manage_guild:
        await interaction.response.send_message("Il te faut la permission « Gérer le serveur ».", ephemeral=True)
        return
    await interaction.response.defer(ephemeral=True)
    links = get_links(interaction.guild_id)
    panel = get_link_panel(interaction.guild_id)

    async def chosen(i: discord.Interaction, option: str):
        if option == "ajouter":
            fields = [
                discord.ui.TextInput(label="Nom du réseau (ex : Twitch)", max_length=80),
                discord.ui.TextInput(label="Emoji (ex : 🎮 ou :nom:)", required=False, max_length=80),
                discord.ui.TextInput(label="Lien de redirection", placeholder="https://...", max_length=512),
                discord.ui.TextInput(label="Texte de l'embed (facultatif)", required=False,
                                     style=discord.TextStyle.paragraph, max_length=1000),
                discord.ui.TextInput(label="Couleur (ex : #9146FF ou rose)", required=False, max_length=20),
            ]
            await i.response.send_modal(WizardModal("Ajouter un réseau", fields, link_add))
        elif option == "texte":
            fields = [
                discord.ui.TextInput(label="Titre", max_length=256,
                                     default=panel.get("title") or LINK_PANEL_TITLE),
                discord.ui.TextInput(label="Texte", style=discord.TextStyle.paragraph, max_length=2000,
                                     default=panel.get("body") or LINK_PANEL_TEXT),
            ]
            await i.response.send_modal(WizardModal("Texte du panneau", fields, link_text))
        elif option == "publier":
            view = WizardView()

            async def publish(i2, channel):
                await finish(i2, view, link_publish, channel)
            add_channel_select(view, "Salon du panneau", publish)
            await show_step(i, "Dans quel salon publier le panneau ?", view)
        elif not links:
            await show_step(i, "Ajoute d'abord un réseau avec `/lien config`.", None)
        else:
            view = WizardView()
            select = discord.ui.Select(
                placeholder="Réseau à retirer",
                options=[discord.SelectOption(label=x["name"], value=str(x["id"]), emoji=x["emoji"]) for x in links],
            )

            async def picked(i2, values):
                await finish(i2, view, link_remove, values[0])
            add_select(view, select, picked)
            await show_step(i, "Quel réseau retirer ?", view)

    await interaction.followup.send("Configuration des réseaux :", view=menu({
        "ajouter": "Ajouter ou modifier un réseau",
        "publier": "Publier le panneau dans un salon",
        "retirer": "Retirer un réseau",
        "texte": "Modifier le texte du panneau",
    }, chosen), ephemeral=True)


bot.tree.add_command(links_group)


# ---------------------------------------------------------------------------
# Salons vocaux temporaires : rejoindre le salon « créateur » ouvre un salon à
# son pseudo et y déplace le membre. Le salon est supprimé dès qu'il est vide.
# ---------------------------------------------------------------------------

# Copies en mémoire : pas de requête à chaque changement d'état vocal.
VOCAL_TRIGGERS: dict[int, int] = {}  # serveur -> salon créateur
VOCAL_TEMP: set[int] = set()         # salons créés par le bot (gardés en base)


def load_vocal():
    triggers = db_rows("SELECT guild_id, channel_id FROM vocal_config")
    temps = db_rows("SELECT channel_id FROM vocal_temp")
    VOCAL_TRIGGERS.clear()
    VOCAL_TRIGGERS.update({r["guild_id"]: r["channel_id"] for r in triggers})
    VOCAL_TEMP.clear()
    VOCAL_TEMP.update(r["channel_id"] for r in temps)


def forget_temp_channel(channel_id: int):
    VOCAL_TEMP.discard(channel_id)
    db_rows("DELETE FROM vocal_temp WHERE channel_id = %s", (channel_id,))


async def delete_if_empty(channel: discord.VoiceChannel):
    if channel.id not in VOCAL_TEMP or channel.members:
        return
    try:
        await channel.delete(reason="Salon vocal temporaire vide")
    except discord.NotFound:
        pass
    except discord.HTTPException:
        traceback.print_exc()
        return
    forget_temp_channel(channel.id)


async def create_temp_channel(member: discord.Member, trigger: discord.VoiceChannel):
    try:
        channel = await member.guild.create_voice_channel(
            member.display_name[:100], category=trigger.category, reason="Salon vocal temporaire"
        )
    except discord.HTTPException:
        traceback.print_exc()
        return
    VOCAL_TEMP.add(channel.id)
    try:
        db_rows("INSERT INTO vocal_temp (channel_id, guild_id) VALUES (%s, %s)", (channel.id, member.guild.id))
    except Exception:
        traceback.print_exc()
    try:
        await member.move_to(channel, reason="Salon vocal temporaire")
    except discord.HTTPException:
        # Membre déjà reparti ou droit « Déplacer des membres » manquant.
        traceback.print_exc()
        await delete_if_empty(channel)


async def clean_temp_channels():
    """Au démarrage : supprime les salons restés vides pendant que le bot était éteint."""
    for row in db_rows("SELECT channel_id, guild_id FROM vocal_temp"):
        guild = bot.get_guild(row["guild_id"])
        if guild is None or guild.unavailable:
            continue
        channel = guild.get_channel(row["channel_id"])
        if channel is None:
            forget_temp_channel(row["channel_id"])
        else:
            await delete_if_empty(channel)


@bot.listen("on_voice_state_update")
async def temp_voice_update(member: discord.Member, before: discord.VoiceState, after: discord.VoiceState):
    if before.channel == after.channel:  # micro coupé, partage d'écran...
        return
    if before.channel is not None:
        await delete_if_empty(before.channel)
    if after.channel is not None and after.channel.id == VOCAL_TRIGGERS.get(member.guild.id) and not member.bot:
        await create_temp_channel(member, after.channel)


async def vocal_set_trigger(interaction: discord.Interaction, channel: discord.VoiceChannel):
    await interaction.response.defer(ephemeral=True)
    me = interaction.guild.me
    perms = channel.category.permissions_for(me) if channel.category else me.guild_permissions
    missing = [
        label for ok, label in (
            (perms.view_channel, "Voir les salons"), (perms.manage_channels, "Gérer les salons"),
            (perms.connect, "Se connecter"), (perms.move_members, "Déplacer des membres"),
        ) if not ok
    ]
    if missing:
        return await roles_reply(interaction, "Il me manque : " + ", ".join(missing) + ".")
    db_rows(
        "INSERT INTO vocal_config (guild_id, channel_id) VALUES (%s, %s) "
        "ON CONFLICT (guild_id) DO UPDATE SET channel_id = EXCLUDED.channel_id",
        (interaction.guild_id, channel.id),
    )
    VOCAL_TRIGGERS[interaction.guild_id] = channel.id
    await roles_reply(interaction, f"✅ Rejoindre {channel.mention} crée maintenant un salon temporaire.")


vocal_group = app_commands.Group(name="vocal", description="Salons vocaux temporaires")


@vocal_group.command(name="config", description="Configurer les salons vocaux temporaires")
async def vocal_config_command(interaction: discord.Interaction):
    if interaction.guild is None or not interaction.user.guild_permissions.manage_guild:
        await interaction.response.send_message("Il te faut la permission « Gérer le serveur ».", ephemeral=True)
        return
    await interaction.response.defer(ephemeral=True)

    async def chosen(i: discord.Interaction, option: str):
        if option == "salon":
            view = WizardView()

            async def pick(i2, channel):
                await finish(i2, view, vocal_set_trigger, channel)
            add_channel_select(view, "Salon à rejoindre", pick, discord.ChannelType.voice)
            await show_step(i, "Quel salon vocal doit créer les salons temporaires ?", view)
        else:
            await i.response.defer(ephemeral=True)
            db_rows("DELETE FROM vocal_config WHERE guild_id = %s", (i.guild_id,))
            VOCAL_TRIGGERS.pop(i.guild_id, None)
            await roles_reply(i, "Salons temporaires désactivés ✅")

    await interaction.followup.send("Configuration des salons vocaux temporaires :", view=menu({
        "salon": "Choisir le salon créateur",
        "stop": "Désactiver",
    }, chosen), ephemeral=True)


bot.tree.add_command(vocal_group)


# ---------------------------------------------------------------------------
# Sondages anonymes : /sondage ouvre un formulaire, les membres votent avec un
# menu et peuvent changer de réponse. Seuls les totaux sont affichés.
# ---------------------------------------------------------------------------

POLL_COLOR = 0x9B5CF6
POLL_MAX_OPTIONS = 10


def get_poll(message_id: int) -> dict | None:
    rows = db_rows("SELECT question, options, closed FROM polls WHERE message_id = %s", (message_id,))
    if not rows:
        return None
    return {**rows[0], "options": json.loads(rows[0]["options"])}


def get_poll_counts(message_id: int) -> dict[int, int]:
    rows = db_rows(
        "SELECT choice, COUNT(*) AS total FROM poll_votes WHERE message_id = %s GROUP BY choice", (message_id,)
    )
    return {r["choice"]: r["total"] for r in rows}


class PollView(discord.ui.LayoutView):
    """Sondage persistant : résultats et menu dans un même cadre, donc de même largeur.
    Le sondage est retrouvé grâce à l'identifiant du message."""

    def __init__(self, question: str = "Sondage", options: list[str] | None = None,
                 counts: dict[int, int] | None = None, closed: bool = False):
        super().__init__(timeout=None)
        options, counts = options or ["Sondage"], counts or {}
        total = sum(counts.values())
        lines = []
        for index, option in enumerate(options):
            votes = counts.get(index, 0)
            percent = round(votes * 100 / total) if total else 0
            filled = round(percent / 10)
            lines.append(
                f"**{discord.utils.escape_markdown(option)}**\n"
                f"`{'█' * filled}{'░' * (10 - filled)}` {percent} % ({votes} vote{'s' if votes > 1 else ''})"
            )
        footer = "Sondage clos" if closed else "Votes anonymes"
        items = [
            discord.ui.TextDisplay(f"### 📊 {question}"),
            discord.ui.TextDisplay("\n\n".join(lines)),
            discord.ui.TextDisplay(f"-# {footer} • {total} participant{'s' if total > 1 else ''}"),
        ]
        if not closed:
            select = discord.ui.Select(
                custom_id="poll_select",
                placeholder="Vote (tu peux changer quand tu veux)",
                options=[discord.SelectOption(label=o, value=str(i)) for i, o in enumerate(options)],
            )

            async def chosen(interaction: discord.Interaction):
                await self.pick(interaction, select)
            select.callback = chosen
            button = discord.ui.Button(
                custom_id="poll_close", label="Clôturer", emoji="🔒", style=discord.ButtonStyle.danger
            )
            button.callback = self.close
            items += [discord.ui.ActionRow(select), discord.ui.ActionRow(button)]
        self.add_item(discord.ui.Container(*items, accent_colour=POLL_COLOR))

    async def close(self, interaction: discord.Interaction):
        if not interaction.user.guild_permissions.administrator:
            await interaction.response.send_message("Seul un administrateur peut clôturer le sondage.", ephemeral=True)
            return
        await interaction.response.defer()
        message_id = interaction.message.id
        poll = get_poll(message_id)
        if poll is None:
            await interaction.followup.send("Ce sondage n'est plus disponible.", ephemeral=True)
            return
        db_rows("UPDATE polls SET closed = TRUE WHERE message_id = %s", (message_id,))
        await interaction.edit_original_response(
            embed=None,
            view=PollView(poll["question"], poll["options"], get_poll_counts(message_id), closed=True),
            allowed_mentions=discord.AllowedMentions.none(),
        )

    async def pick(self, interaction: discord.Interaction, select: discord.ui.Select):
        await interaction.response.defer()
        message_id, choice = interaction.message.id, int(select.values[0])
        poll = get_poll(message_id)
        if poll is None or choice >= len(poll["options"]):
            await interaction.followup.send("Ce sondage n'est plus disponible.", ephemeral=True)
            return
        if poll["closed"]:
            await interaction.followup.send("Ce sondage est clos.", ephemeral=True)
            return
        db_rows(
            "INSERT INTO poll_votes (message_id, user_id, choice) VALUES (%s, %s, %s) "
            "ON CONFLICT (message_id, user_id) DO UPDATE SET choice = EXCLUDED.choice",
            (message_id, interaction.user.id, choice),
        )
        # Renvoyer la vue remet le menu à zéro, pour pouvoir revoter ensuite.
        await interaction.edit_original_response(
            embed=None,  # convertit les sondages publiés avec l'ancien format
            view=PollView(poll["question"], poll["options"], get_poll_counts(message_id)),
            allowed_mentions=discord.AllowedMentions.none(),
        )
        await interaction.followup.send(
            f"✅ Ton vote : **{discord.utils.escape_markdown(poll['options'][choice])}**", ephemeral=True
        )


async def create_poll(interaction: discord.Interaction, question: str, answers: str):
    options = list(dict.fromkeys(line.strip() for line in answers.splitlines() if line.strip()))
    error = None
    if not question:
        error = "Il faut une question."
    elif not 2 <= len(options) <= POLL_MAX_OPTIONS:
        error = f"Il faut entre 2 et {POLL_MAX_OPTIONS} réponses différentes, une par ligne."
    elif any(len(o) > 100 for o in options):
        error = "Chaque réponse doit faire 100 caractères maximum."
    if error:
        # On rend le texte saisi pour éviter d'avoir à tout retaper.
        await interaction.response.send_message(f"{error}\n```\n{answers[:1500]}\n```", ephemeral=True)
        return
    await interaction.response.defer(thinking=True)
    message = await interaction.followup.send(
        view=PollView(question, options), allowed_mentions=discord.AllowedMentions.none(), wait=True
    )
    db_rows(
        "INSERT INTO polls (message_id, question, options) VALUES (%s, %s, %s)",
        (message.id, question, json.dumps(options)),
    )


@bot.tree.command(name="sondage", description="Créer un sondage anonyme")
@app_commands.guild_only()
@app_commands.default_permissions(administrator=True)
async def poll_command(interaction: discord.Interaction):
    # Vérifié aussi ici : les réglages du serveur peuvent élargir l'accès à la commande.
    if not interaction.user.guild_permissions.administrator:
        await interaction.response.send_message("Il te faut la permission « Administrateur ».", ephemeral=True)
        return
    fields = [
        discord.ui.TextInput(label="Question", max_length=250),
        discord.ui.TextInput(
            label="Réponses (une par ligne, 2 à 10)", style=discord.TextStyle.paragraph,
            placeholder="Oui\nNon\nPeut-être", max_length=1100,
        ),
    ]
    await interaction.response.send_modal(WizardModal("Nouveau sondage", fields, create_poll))


# ---------------------------------------------------------------------------
# Création de salon simplifiée : /salon crée un salon nommé « emoji︱nom ».
# ---------------------------------------------------------------------------

CHANNEL_SEPARATOR = "︱"  # U+FE31, la barre entre l'emoji et le nom


def channel_overwrites(guild: discord.Guild, category, viewers: list, writers: list, voice: bool) -> dict:
    """Permissions du nouveau salon. Dictionnaire vide : il suit sa catégorie.
    `viewers` vide : visible comme la catégorie. `writers` vide : tous ceux qui voient peuvent écrire."""
    everyone = guild.default_role
    # Choisir @everyone revient à ne rien restreindre.
    viewers = [] if everyone in viewers else viewers
    writers = [] if everyone in writers else writers
    if not viewers and not writers:
        return {}

    overwrites = {}
    if not viewers and category is not None:
        overwrites = {t: discord.PermissionOverwrite.from_pair(*o.pair()) for t, o in category.overwrites.items()}

    def rule(target):
        return overwrites.setdefault(target, discord.PermissionOverwrite())

    write_perms = ["send_messages", "send_messages_in_threads", "create_public_threads", "create_private_threads"]
    if voice:
        write_perms.append("speak")
    see_perms = ["view_channel", "connect"] if voice else ["view_channel"]

    if viewers:
        rule(everyone).update(**dict.fromkeys(see_perms, False))
        for target in viewers:
            rule(target).update(**dict.fromkeys(see_perms, True))
    if writers:
        rule(everyone)
        for overwrite in overwrites.values():
            overwrite.update(**dict.fromkeys(write_perms, False))
        for target in writers:
            rule(target).update(**dict.fromkeys(see_perms + write_perms, True))

    # Le bot garde l'accès au salon. Discord refuse qu'il accorde une permission qu'il n'a pas.
    mine = guild.me.guild_permissions
    rule(guild.me).update(**{p: True for p in see_perms + write_perms + ["manage_channels"] if getattr(mine, p)})
    # Et il ne peut pas non plus en refuser une qu'il n'a pas.
    for overwrite in overwrites.values():
        overwrite.update(**{p: None for p in write_perms + see_perms if not getattr(mine, p)})
    return overwrites


async def create_channel(interaction: discord.Interaction, data: dict):
    await interaction.response.defer()
    guild, category, voice = interaction.guild, data["category"], data["voice"]
    overwrites = channel_overwrites(guild, category, data["viewers"], data["writers"], voice)
    make = guild.create_voice_channel if voice else guild.create_text_channel
    options = {"category": category, "reason": f"/salon config par {interaction.user}"}
    if overwrites:
        options["overwrites"] = overwrites
    try:
        channel = await make(data["name"], **options)
    except discord.Forbidden:
        result = "Discord a refusé : vérifie mes permissions sur le serveur et dans cette catégorie."
    except discord.HTTPException as error:
        result = f"Le salon n'a pas pu être créé : {error.text}"
    else:
        result = f"✅ Salon créé : {channel.mention}"
    await interaction.edit_original_response(content=result, view=None)


def channel_type_view(data: dict) -> WizardView:
    """Étape 1 : le type de salon. Chaque bouton ouvre le formulaire du nom."""
    view = WizardView()

    def add_type(label: str, voice: bool):
        async def chosen(interaction: discord.Interaction):
            fields = [discord.ui.TextInput(label="Nom du salon", placeholder="général", max_length=80)]

            async def submitted(i: discord.Interaction, nom: str):
                if not nom:
                    await show_step(i, "⚠️ Il faut un nom. Choisis le type pour réessayer.", channel_type_view(data))
                    return
                data["voice"] = voice
                await channel_emoji_step(i, data, nom)
            await interaction.response.send_modal(WizardModal("Nouveau salon", fields, submitted))
        add_button(view, label, chosen)

    add_type("💬 Textuel", False)
    add_type("🔊 Vocal", True)
    return view


async def channel_emoji_step(interaction: discord.Interaction, data: dict, nom: str):
    """Étape 3 : l'emoji, choisi avec le sélecteur de réactions de Discord.
    Un message privé n'accepte pas de réactions : on en poste un temporaire dans le salon."""
    await interaction.response.defer()
    try:
        prompt = await interaction.channel.send(
            f"{interaction.user.mention}, **réagis à ce message** avec l'emoji du salon « {nom} ».",
            allowed_mentions=discord.AllowedMentions(everyone=False, roles=False, users=[interaction.user]),
        )
    except discord.HTTPException:
        await interaction.edit_original_response(
            content="⚠️ Je ne peux pas écrire ici. Relance `/salon config` dans un salon où j'ai accès.", view=None)
        return
    await interaction.edit_original_response(
        content=f"Choisis l'emoji en réagissant ici : {prompt.jump_url} (emojis classiques uniquement).", view=None)

    def check(payload: discord.RawReactionActionEvent) -> bool:
        # Les emojis du serveur sont ignorés : ils ne marchent pas dans un nom de salon.
        return (payload.message_id == prompt.id and payload.user_id == interaction.user.id
                and payload.emoji.is_unicode_emoji())

    try:
        payload = await bot.wait_for("raw_reaction_add", check=check, timeout=120)
    except asyncio.TimeoutError:
        await interaction.edit_original_response(
            content="⏱️ Pas de réaction reçue. Choisis le type pour recommencer.", view=channel_type_view({}))
        return
    finally:
        try:
            await prompt.delete()
        except discord.HTTPException:
            pass
    data["name"] = f"{payload.emoji.name}{CHANNEL_SEPARATOR}{nom}"
    await channel_category_step(interaction, data)


async def channel_category_step(interaction: discord.Interaction, data: dict):
    """Étape 4 : la catégorie."""
    view = WizardView()

    async def pick(i: discord.Interaction, category):
        data["category"] = category
        await channel_viewers_step(i, data)
    add_channel_select(view, "Choisis une catégorie", pick, discord.ChannelType.category)

    async def none(i: discord.Interaction):
        await pick(i, None)
    add_button(view, "Sans catégorie", none)
    await interaction.edit_original_response(content=f"**{data['name']}** : dans quelle catégorie ?", view=view)


def members_view(data: dict, key: str, placeholder: str, skip_label: str, next_step) -> WizardView:
    """Choix de membres et/ou de rôles, avec un bouton pour passer l'étape."""
    view = WizardView()

    async def chosen(interaction: discord.Interaction, values):
        data[key] = [v for v in values if isinstance(v, (discord.Role, discord.Member))]
        if not data[key]:
            await interaction.response.send_message("Je n'arrive pas à lire ce choix, réessaie.", ephemeral=True)
            return
        await next_step(interaction, data)
    add_select(view, discord.ui.MentionableSelect(placeholder=placeholder, max_values=25), chosen)

    async def skip(interaction: discord.Interaction):
        data[key] = []
        await next_step(interaction, data)
    add_button(view, skip_label, skip)
    return view


async def channel_viewers_step(interaction: discord.Interaction, data: dict):
    """Étape 5 : qui peut voir."""
    skip_label = "Comme la catégorie" if data["category"] else "Tout le monde"
    view = members_view(data, "viewers", "Membres et/ou rôles", skip_label, channel_writers_step)
    await show_step(interaction, f"**{data['name']}** : qui peut **voir** le salon ?", view)


async def channel_writers_step(interaction: discord.Interaction, data: dict):
    """Étape 6 : qui peut écrire (ou parler)."""
    verb = "parler" if data["voice"] else "écrire"
    view = members_view(data, "writers", "Membres et/ou rôles", "Pas de restriction", channel_confirm_step)
    await show_step(interaction, f"**{data['name']}** : qui peut **{verb}** ?", view)


async def channel_confirm_step(interaction: discord.Interaction, data: dict):
    """Récapitulatif avant la création."""
    def names(targets: list, default: str) -> str:
        if not targets or interaction.guild.default_role in targets:
            return default
        return ", ".join(t.mention for t in targets)

    category = data["category"]
    text = (
        f"**{data['name']}** ({'vocal' if data['voice'] else 'textuel'})\n"
        f"Catégorie : {category.name if category else 'aucune'}\n"
        f"Voir : {names(data['viewers'], 'comme la catégorie' if category else 'tout le monde')}\n"
        f"{'Parler' if data['voice'] else 'Écrire'} : {names(data['writers'], 'pas de restriction')}"
    )
    view = WizardView()

    async def confirm(i: discord.Interaction):
        view.stop()  # évite de créer deux salons en cliquant deux fois
        await create_channel(i, data)
    add_button(view, "Créer le salon", confirm, discord.ButtonStyle.success)

    async def restart(i: discord.Interaction):
        view.stop()
        await show_step(i, "Quel type de salon veux-tu créer ?", channel_type_view({}))
    add_button(view, "Recommencer", restart)
    await show_step(interaction, text, view)


salon_group = app_commands.Group(
    name="salon", description="Salons au format emoji︱nom",
    guild_only=True, default_permissions=discord.Permissions(manage_channels=True),
)


@salon_group.command(name="config", description="Créer un salon pas à pas")
async def salon_config(interaction: discord.Interaction):
    # Vérifié aussi ici : les réglages du serveur peuvent élargir l'accès à la commande.
    if not interaction.user.guild_permissions.manage_channels:
        await interaction.response.send_message("Il te faut la permission « Gérer les salons ».", ephemeral=True)
        return
    mine = interaction.guild.me.guild_permissions
    if not (mine.manage_channels and mine.manage_roles):
        await interaction.response.send_message(
            "Il me faut les permissions « Gérer les salons » et « Gérer les rôles ».", ephemeral=True)
        return
    await interaction.response.send_message(
        "Quel type de salon veux-tu créer ?", view=channel_type_view({}), ephemeral=True)


bot.tree.add_command(salon_group)


# ---------------------------------------------------------------------------
# Aide : /fami help. À compléter quand une commande est ajoutée.
# ---------------------------------------------------------------------------

HELP_SECTIONS = (
    ("📊 Sondages — Administrateur",
     "`/sondage` : créer un sondage anonyme (question + 2 à 10 réponses). "
     "Tout le monde peut voter et changer son vote. Le bouton 🔒 le clôture."),
    ("🎭 Rôles à choix — Gérer le serveur et les rôles",
     "`/roles config` : créer ou supprimer des catégories, ajouter ou retirer des rôles et leurs emojis, "
     "modifier le texte, voir la configuration et publier le panneau."),
    ("🔗 Réseaux — Gérer le serveur",
     "`/lien config` : ajouter, modifier ou retirer un réseau (nom, emoji, lien, texte, couleur), "
     "modifier le texte du panneau et le publier."),
    ("🔊 Salons vocaux temporaires — Gérer le serveur",
     "`/vocal config` : choisir le salon « créateur » ou désactiver la fonction. "
     "Le rejoindre crée un salon à ton pseudo, supprimé dès qu'il est vide."),
    ("👋 Bienvenue et départs",
     "`/bienvenue config` *(Gérer le serveur)* : cartes d'arrivée et de départ, bouton « Bienvenue fami », "
     "autocollants et suivi de DraftBot.\n"
     "`/bienvenue apercu` : prévisualiser la configuration actuelle."),
    ("🎬 Cinédimanche — Gérer le serveur",
     "`/cine config` : salon, jour et heure de l'annonce, choisir ou effacer le film, annoncer maintenant.\n"
     "`/cine voir` : voir le film prévu et la configuration."),
    ("💡 Boîte à idées — Gérer le serveur",
     "`/idees config` : choisir le salon et le forum, ou désactiver. "
     "Les idées écrites dans le salon sont publiées anonymement dans le forum."),
    ("📁 Salons — Gérer les salons",
     "`/salon config` : créer pas à pas un salon textuel ou vocal nommé « emoji︱nom » et choisir qui peut le voir et y écrire."),
    ("🎵 Musique — Tout le monde",
     "`/play` : jouer un lien SoundCloud ou chercher un titre sur SoundCloud. "
     "`/pause` (et reprendre), `/skip`, `/shuffle`, `/queue`, `/stop`."),
    ("❓ Aide", "`/fami help` *(Administrateur)* : afficher ce message dans le salon."),
)


fami_group = app_commands.Group(
    name="fami", description="Aide de FamiBot",
    guild_only=True, default_permissions=discord.Permissions(administrator=True),
)


@fami_group.command(name="help", description="Voir toutes les commandes et leurs explications")
async def fami_help(interaction: discord.Interaction):
    # Vérifié aussi ici : les réglages du serveur peuvent élargir l'accès à la commande.
    if not interaction.user.guild_permissions.administrator:
        await interaction.response.send_message("Il te faut la permission « Administrateur ».", ephemeral=True)
        return
    embed = discord.Embed(
        title="📖 Les commandes de FamiBot",
        description="La permission indiquée est celle nécessaire pour utiliser la commande.",
        color=0x9B5CF6,
    )
    for name, value in HELP_SECTIONS:
        embed.add_field(name=name, value=value, inline=False)
    await interaction.response.send_message(embed=embed)


bot.tree.add_command(fami_group)
music.setup(bot)


@bot.event
async def on_ready():
    init_db()
    try:
        synced = await bot.tree.sync()
        print(f"{bot.user} est connecté. {len(synced)} commandes synchronisées.")
    except Exception as e:
        print(f"Erreur de synchronisation des commandes : {e}")

    # Boucle qui annonce le film du Cinédimanche au jour et à l'heure choisis (Paris).
    try:
        load_cine_schedules()
        print(f"[cine] Planning chargé : {CINE_SCHEDULES}")
    except Exception:
        traceback.print_exc()
    if not cine_announce_loop.is_running():
        cine_announce_loop.start()

    # Salons vocaux temporaires.
    try:
        load_vocal()
        await clean_temp_channels()
    except Exception:
        traceback.print_exc()

    # Boîte à idées : chargement de la configuration puis rattrapage.
    try:
        load_idea_configs()
        asyncio.create_task(catch_up_ideas())
    except Exception:
        traceback.print_exc()

    # Le serveur factice n'est utile que si l'hébergeur fournit un PORT
    # (c'est le cas de Render en Web Service). En local, on l'ignore.
    global _webserver_started
    if not _webserver_started and (os.getenv("PORT") or CINE_WEBHOOK_SECRET):
        _webserver_started = True
        asyncio.create_task(start_fake_webserver())

    # Réenregistre le bouton "Bienvenue fami" pour qu'il continue de
    # fonctionner après un redémarrage ou un redéploiement du bot (les vues
    # persistantes ne survivent pas d'elles-mêmes).
    global _persistent_views_registered
    if not _persistent_views_registered:
        _persistent_views_registered = True
        bot.add_view(WelcomeStickerView())
        bot.add_view(RolePanelView())
        bot.add_view(PollView())
        bot.add_view(LinkPanelView())


@bot.tree.error
async def on_app_command_error(interaction: discord.Interaction, error: app_commands.AppCommandError):
    # Filet de sécurité final pour /bienvenue : si une exception survient après
    # un defer(), elle est rattrapée ici plutôt que de laisser l'interaction
    # bloquée indéfiniment.
    await _report_interaction_error(interaction, error)


if __name__ == "__main__":
    if not TOKEN:
        raise SystemExit(
            "Erreur : la variable d'environnement DISCORD_TOKEN n'est pas définie.\n"
            "Copie .env.example en .env et renseigne ton token de bot."
        )
    if not DATABASE_URL:
        raise SystemExit(
            "Erreur : la variable d'environnement DATABASE_URL n'est pas définie.\n"
            "Crée une base Postgres gratuite (ex: Neon.tech) et colle son URL de connexion "
            "dans le fichier .env. Voir le README pour le guide pas à pas."
        )
    bot.run(TOKEN)
