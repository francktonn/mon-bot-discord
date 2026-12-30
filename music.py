"""Musique SoundCloud : /play /pause /skip /shuffle /queue /stop."""

import asyncio
import random
import re
import shlex
import time
import traceback
from collections import deque
from dataclasses import dataclass
from urllib.parse import urlparse

import aiohttp
import discord
import imageio_ffmpeg
import yt_dlp
from discord import app_commands

MAX_QUEUE = 200
IDLE_SECONDS = 180  # le bot quitte le vocal après 3 min sans musique
COLOR = 0x9B5CF6
SOUNDCLOUD_HOSTS = {"soundcloud.com", "www.soundcloud.com", "m.soundcloud.com"}
SHORT_HOST = "on.soundcloud.com"  # liens de partage de l'application mobile
FRESH_SECONDS = 60  # au-delà, l'adresse du flux est redemandée


@dataclass
class Track:
    title: str
    query: str  # lien SoundCloud
    requester: str
    info: dict | None = None  # déjà obtenu par /play : évite de le redemander
    fetched: float = 0.0


class MusicError(Exception):
    """Message à montrer tel quel à l'utilisateur."""


# --- Recherche des morceaux -------------------------------------------------

def _extract(query: str, flat: bool) -> dict:
    options = {
        "quiet": True,
        "no_warnings": True,
        "format": "bestaudio/best",
        "playlistend": MAX_QUEUE,
        "extract_flat": "in_playlist" if flat else False,
        # Uniquement SoundCloud : aucun autre site n'est contacté.
        "allowed_extractors": [r"soundcloud.*"],
    }
    with yt_dlp.YoutubeDL(options) as ydl:
        return ydl.extract_info(query, download=False)


def _search(words: str) -> dict:
    """Premier résultat lisible en entier (pas un extrait de 30 s)."""
    for entry in _extract(f"scsearch5:{words}", True).get("entries") or []:
        try:
            info = _extract(entry.get("webpage_url") or entry["url"], False)
        except yt_dlp.utils.DownloadError:
            continue
        if (info.get("duration") or 0) > 35:
            return info
    raise MusicError("Aucun morceau complet trouvé sur SoundCloud.")


async def _expand_short_link(link: str) -> str:
    try:
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10)) as session:
            async with session.get(link, allow_redirects=False) as response:
                target = response.headers.get("Location", "")
    except (aiohttp.ClientError, asyncio.TimeoutError):
        raise MusicError("SoundCloud ne répond pas, réessaie dans un instant.")
    if (urlparse(target).hostname or "").lower() not in SOUNDCLOUD_HOSTS:
        raise MusicError("Lien SoundCloud introuvable.")
    return target


def _title_of(entry: dict, link: str) -> str:
    if entry.get("title"):
        return entry["title"]
    # Dans les playlists, le titre manque souvent : on le déduit de l'adresse.
    slug = urlparse(link).path.rstrip("/").rsplit("/", 1)[-1]
    return "Morceau SoundCloud" if not slug or slug.isdigit() else slug.replace("-", " ")


def _track(info: dict, requester: str) -> Track:
    link = info.get("webpage_url") or info["url"]
    return Track(_title_of(info, link), link, requester, info, time.monotonic())


async def find_tracks(text: str, requester: str) -> list[Track]:
    """Transforme un lien SoundCloud (ou des mots-clés) en liste de morceaux."""
    text = text.strip().strip("<>")
    if not re.match(r"https?://", text):
        return [_track(await asyncio.to_thread(_search, text), requester)]

    host = (urlparse(text).hostname or "").lower()
    if host == SHORT_HOST:
        text = await _expand_short_link(text)
    elif host not in SOUNDCLOUD_HOSTS:
        raise MusicError("Seuls les liens SoundCloud sont acceptés (ou un titre à chercher).")

    info = await asyncio.to_thread(_extract, text, True)
    entries = info.get("entries")
    if entries is None:
        return [_track(info, requester)]
    links = [(e, e.get("webpage_url") or e.get("url")) for e in entries if e]
    return [Track(_title_of(e, link), link, requester) for e, link in links if link]


async def make_source(track: Track) -> discord.AudioSource:
    info, track.info = track.info, None
    # L'adresse du flux expire : on ne réutilise que si elle vient d'être obtenue.
    if info is None or "url" not in info or time.monotonic() - track.fetched > FRESH_SECONDS:
        info = await asyncio.to_thread(_extract, track.query, False)
        track.title = info.get("title") or track.title
    before = "-reconnect 1 -reconnect_streamed 1 -reconnect_delay_max 5"
    headers = "".join(f"{k}: {v}\r\n" for k, v in (info.get("http_headers") or {}).items())
    if headers:
        before += f" -headers {shlex.quote(headers)}"
    print(f"[musique] flux : codec={info.get('acodec')} protocole={info.get('protocol')}", flush=True)
    return discord.FFmpegOpusAudio(
        info["url"], executable=imageio_ffmpeg.get_ffmpeg_exe(), before_options=before, options="-vn",
    )


# --- Lecture ----------------------------------------------------------------

class CountedSource(discord.AudioSource):
    """Compte les paquets audio envoyés (20 ms chacun), pour diagnostiquer les silences."""

    def __init__(self, source: discord.AudioSource):
        self.source = source
        self.packets = 0

    def read(self) -> bytes:
        data = self.source.read()
        if data:
            self.packets += 1
        return data

    def is_opus(self) -> bool:
        return self.source.is_opus()

    def cleanup(self):
        self.source.cleanup()

class Player:
    """La file d'attente d'un serveur."""

    def __init__(self, voice: discord.VoiceClient, text_channel):
        self.voice = voice
        self.text_channel = text_channel
        self.queue: deque[Track] = deque()
        self.current: Track | None = None
        self.skipped = False
        self.added = asyncio.Event()
        self.task: asyncio.Task | None = None

    def add(self, tracks: list[Track]) -> int:
        tracks = tracks[:MAX_QUEUE - len(self.queue)]
        self.queue.extend(tracks)
        self.added.set()
        return len(tracks)

    async def say(self, text: str):
        try:
            await self.text_channel.send(text, allowed_mentions=discord.AllowedMentions.none())
        except discord.HTTPException:
            pass

    async def run(self):
        loop = asyncio.get_running_loop()
        try:
            while self.voice.is_connected():
                if not self.queue:
                    self.added.clear()
                    try:
                        await asyncio.wait_for(self.added.wait(), IDLE_SECONDS)
                    except asyncio.TimeoutError:
                        break
                    continue
                self.current, self.skipped = self.queue.popleft(), False
                name = discord.utils.escape_markdown(self.current.title)
                try:
                    source = await make_source(self.current)
                    name = discord.utils.escape_markdown(self.current.title)
                    if self.skipped or not self.voice.is_connected():
                        source.cleanup()
                        continue
                    source = CountedSource(source)
                    done = asyncio.Event()

                    def after(error, done=done):
                        if error:
                            print(f"[musique] {error}")
                        loop.call_soon_threadsafe(done.set)

                    self.voice.play(source, after=after)
                except Exception:
                    traceback.print_exc()
                    await self.say(f"⚠️ Impossible de lire **{name}**, je passe au suivant.")
                    continue
                await self.say(f"🎶 En cours : **{name}** (demandé par {self.current.requester})")
                await done.wait()
                print(f"[musique] fin : {source.packets} paquets ({source.packets / 50:.0f} s), "
                      f"salon={self.voice.channel}, connecté={self.voice.is_connected()}", flush=True)
                if not source.packets and not self.skipped:
                    await self.say(f"⚠️ Aucun son reçu pour **{name}** (détails dans les logs).")
                self.current = None
        finally:
            self.current = None
            if players.get(self.voice.guild.id) is self:
                del players[self.voice.guild.id]
            await self.voice.disconnect(force=True)

    def skip(self):
        self.skipped = True
        self.voice.stop()

    def stop(self):
        players.pop(self.voice.guild.id, None)
        self.queue.clear()
        if self.task:
            self.task.cancel()  # le « finally » de run() déconnecte le bot


players: dict[int, Player] = {}
_locks: dict[int, asyncio.Lock] = {}


# --- Commandes --------------------------------------------------------------

async def _reply(interaction: discord.Interaction, text: str):
    send = interaction.followup.send if interaction.response.is_done() else interaction.response.send_message
    await send(text, ephemeral=True)


async def _player_for(interaction: discord.Interaction) -> Player | None:
    """Le lecteur du serveur, si l'utilisateur est dans le même vocal que le bot."""
    player = players.get(interaction.guild_id)
    if player is None:
        await _reply(interaction, "Aucune musique en cours.")
        return None
    state = interaction.user.voice
    if state is None or state.channel != player.voice.channel:
        await _reply(interaction, f"Rejoins {player.voice.channel.mention} pour contrôler la musique.")
        return None
    return player


@app_commands.command(name="play", description="Jouer un son SoundCloud")
@app_commands.describe(lien="Un lien SoundCloud, ou le nom d'un morceau")
@app_commands.guild_only()
async def play(interaction: discord.Interaction, lien: str):
    state = interaction.user.voice
    if state is None or state.channel is None:
        return await _reply(interaction, "Rejoins d'abord un salon vocal.")
    channel = state.channel
    player = players.get(interaction.guild_id)
    if player and player.voice.channel != channel:
        return await _reply(interaction, f"Je joue déjà dans {player.voice.channel.mention}.")
    perms = channel.permissions_for(interaction.guild.me)
    if not (perms.view_channel and perms.connect and perms.speak):
        return await _reply(interaction, "Il me faut « Voir le salon », « Se connecter » et « Parler » dans ce vocal.")

    await interaction.response.defer(ephemeral=True)
    try:
        tracks = await find_tracks(lien, interaction.user.display_name)
    except MusicError as error:
        return await _reply(interaction, str(error))
    except yt_dlp.utils.DownloadError:
        traceback.print_exc()
        return await _reply(interaction, "⚠️ Impossible de lire ce lien (privé, bloqué ou indisponible).")
    if not tracks:
        return await _reply(interaction, "Aucun morceau trouvé.")

    # Le verrou évite deux connexions si deux personnes lancent /play en même temps.
    async with _locks.setdefault(interaction.guild_id, asyncio.Lock()):
        player = players.get(interaction.guild_id)
        if player is None:
            try:
                if interaction.guild.voice_client:
                    await interaction.guild.voice_client.disconnect(force=True)
                voice = await channel.connect(self_deaf=True)
            except (discord.ClientException, discord.HTTPException, asyncio.TimeoutError, RuntimeError):
                traceback.print_exc()
                return await _reply(interaction, "⚠️ Je n'arrive pas à rejoindre le salon vocal.")
            player = players[interaction.guild_id] = Player(voice, interaction.channel)
            player.add(tracks)
            player.task = asyncio.create_task(player.run())
            added = len(tracks)
        elif player.voice.channel != channel:
            return await _reply(interaction, f"Je joue déjà dans {player.voice.channel.mention}.")
        else:
            added = player.add(tracks)

    if not added:
        return await _reply(interaction, f"La file est pleine ({MAX_QUEUE} morceaux).")
    name = discord.utils.escape_markdown(tracks[0].title)
    await _reply(interaction, f"✅ Ajouté : **{name}**" if added == 1 else f"✅ {added} morceaux ajoutés à la file.")


@app_commands.command(name="pause", description="Mettre en pause ou reprendre la musique")
@app_commands.guild_only()
async def pause(interaction: discord.Interaction):
    player = await _player_for(interaction)
    if player is None:
        return
    if player.voice.is_paused():
        player.voice.resume()
        await interaction.response.send_message("▶️ Lecture reprise.")
    elif player.voice.is_playing():
        player.voice.pause()
        await interaction.response.send_message("⏸️ Musique en pause. Refais `/pause` pour reprendre.")
    else:
        await _reply(interaction, "Le morceau charge encore, réessaie dans un instant.")


@app_commands.command(name="skip", description="Passer au morceau suivant")
@app_commands.guild_only()
async def skip(interaction: discord.Interaction):
    player = await _player_for(interaction)
    if player is None:
        return
    if player.current is None:
        return await _reply(interaction, "Il n'y a rien à passer.")
    player.skip()
    await interaction.response.send_message("⏭️ Morceau passé.")


@app_commands.command(name="shuffle", description="Mélanger la file d'attente")
@app_commands.guild_only()
async def shuffle(interaction: discord.Interaction):
    player = await _player_for(interaction)
    if player is None:
        return
    if len(player.queue) < 2:
        return await _reply(interaction, "Il faut au moins 2 morceaux en attente.")
    tracks = list(player.queue)
    random.shuffle(tracks)
    player.queue = deque(tracks)
    await interaction.response.send_message("🔀 File mélangée.")


@app_commands.command(name="queue", description="Voir la file d'attente")
@app_commands.guild_only()
async def queue(interaction: discord.Interaction):
    player = players.get(interaction.guild_id)
    if player is None or (player.current is None and not player.queue):
        return await _reply(interaction, "La file est vide.")

    def line(track: Track) -> str:
        return discord.utils.escape_markdown(track.title[:80])

    lines = [f"**En cours :** {line(player.current)}"] if player.current else []
    lines += [f"{n}. {line(t)}" for n, t in enumerate(list(player.queue)[:15], 1)]
    if len(player.queue) > 15:
        lines.append(f"… et {len(player.queue) - 15} autres.")
    embed = discord.Embed(title="🎵 File d'attente", description="\n".join(lines), color=COLOR)
    await interaction.response.send_message(embed=embed, ephemeral=True)


@app_commands.command(name="stop", description="Arrêter la musique et quitter le vocal")
@app_commands.guild_only()
async def stop(interaction: discord.Interaction):
    player = await _player_for(interaction)
    if player is None:
        return
    player.stop()
    await interaction.response.send_message("⏹️ Musique arrêtée.")


async def _leave_when_alone(member: discord.Member, before: discord.VoiceState, after: discord.VoiceState):
    player = players.get(member.guild.id)
    if player is None or before.channel == after.channel:
        return
    if member.id == member.guild.me.id and after.channel is None:
        player.stop()  # le bot a été déconnecté à la main
    elif not any(not m.bot for m in player.voice.channel.members):
        player.stop()


def setup(bot):
    for command in (play, pause, skip, shuffle, queue, stop):
        bot.tree.add_command(command)
    bot.add_listener(_leave_when_alone, "on_voice_state_update")
