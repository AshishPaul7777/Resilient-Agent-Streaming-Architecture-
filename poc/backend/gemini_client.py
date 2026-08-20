"""Thin wrapper around the Gemini streaming API."""
import os

from google import genai
from google.genai import types

GEMINI_MODEL = os.environ.get("GEMINI_MODEL", "gemini-2.5-flash")


def stream_reply(history: list[dict]):
    """Yields text chunks for a multi-turn Gemini generation.

    `history` is the full ordered conversation so far, including the
    latest user turn, as [{"role": "user" | "model", "content": str}, ...].
    """
    client = genai.Client(api_key=os.environ["GEMINI_API_KEY"])
    contents = [
        types.Content(role=turn["role"], parts=[types.Part(text=turn["content"])])
        for turn in history
    ]
    response = client.models.generate_content_stream(
        model=GEMINI_MODEL,
        contents=contents,
    )
    for chunk in response:
        if chunk.text:
            yield chunk.text
