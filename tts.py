"""Free Neural Text-to-Speech (edge-tts) for Sentinel Nexus — JARVIS & curated voices."""

from __future__ import annotations

import asyncio
import os
from collections import OrderedDict
from pathlib import Path
from typing import Any

# Ensure aiohttp / edge-tts always finds trusted root CAs on macOS Python 3.15
try:
    import certifi  # type: ignore

    os.environ.setdefault("SSL_CERT_FILE", certifi.where())
except Exception:
    if Path("/etc/ssl/cert.pem").is_file():
        os.environ.setdefault("SSL_CERT_FILE", "/etc/ssl/cert.pem")

NEURAL_VOICES: list[dict[str, str]] = [
    {"id": "en-GB-RyanNeural", "label": "JARVIS — British Male (Ryan Neural)"},
    {"id": "en-GB-ThomasNeural", "label": "Thomas — Refined British Male"},
    {"id": "en-GB-SoniaNeural", "label": "Sonia — Polished British Female"},
    {"id": "en-US-ChristopherNeural", "label": "Christopher — Deep Security Male"},
    {"id": "en-US-AndrewNeural", "label": "Andrew — Warm American Male"},
    {"id": "en-US-BrianNeural", "label": "Brian — Clear American Male"},
    {"id": "en-US-AriaNeural", "label": "Aria — Crisp American Female"},
    {"id": "en-US-JennyNeural", "label": "Jenny — Friendly American Female"},
    {"id": "en-AU-WilliamNeural", "label": "William — Australian Male"},
    {"id": "es-US-AlonsoNeural", "label": "Alonso — Spanish / Bilingual Male"},
    {"id": "es-US-PalomaNeural", "label": "Paloma — Spanish / Bilingual Female"},
]

DEFAULT_VOICE_ID = "en-GB-RyanNeural"
VALID_VOICE_IDS = {v["id"] for v in NEURAL_VOICES}

# LRU cache so repeated gate prompts play instantaneously
_AUDIO_CACHE: OrderedDict[tuple[str, str, str, str], bytes] = OrderedDict()
_MAX_CACHE = 256


async def _synth_async(
    text: str, voice: str, rate: str = "+16%", volume: str = "+35%"
) -> bytes:
    import edge_tts  # type: ignore

    communicate = edge_tts.Communicate(text=text, voice=voice, rate=rate, volume=volume)
    chunks: list[bytes] = []
    async for chunk in communicate.stream():
        if chunk.get("type") == "audio":
            chunks.append(chunk["data"])
    return b"".join(chunks)


def synthesize_mp3(
    text: str,
    voice: str = DEFAULT_VOICE_ID,
    rate: str = "+16%",
    volume: str = "+35%",
) -> bytes:
    clean_text = (text or "").strip()
    if not clean_text:
        raise ValueError("Text is required.")
    if len(clean_text) > 500:
        clean_text = clean_text[:500]
    chosen = voice if voice in VALID_VOICE_IDS else DEFAULT_VOICE_ID

    key = (chosen, rate, volume, clean_text)
    if key in _AUDIO_CACHE:
        _AUDIO_CACHE.move_to_end(key)
        return _AUDIO_CACHE[key]

    audio = asyncio.run(_synth_async(clean_text, chosen, rate, volume))
    if not audio:
        raise RuntimeError("No audio returned from neural TTS service.")

    _AUDIO_CACHE[key] = audio
    if len(_AUDIO_CACHE) > _MAX_CACHE:
        _AUDIO_CACHE.popitem(last=False)
    return audio


def is_available() -> bool:
    try:
        import edge_tts  # type: ignore  # noqa: F401

        return True
    except Exception:
        return False


def list_voices() -> list[dict[str, str]]:
    return NEURAL_VOICES
