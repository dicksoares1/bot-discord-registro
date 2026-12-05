# PATCH 034 — Personalidade de resenha do 442: resposta a provocação direta.
# Sem marcar outros usuários e sem atingir terceiros, grupos ou informações pessoais.
import hashlib
import re

import discord

PROVOCACAO_442 = re.compile(
    r"(?i)(?:"
    r"\b(?:vai|v[aá])\s+tomar\s+no\s+cu\b|"
    r"\b(?:vai|v[aá])\s+se\s+foder\b|"
    r"\b(?:bot|rob[oô]|442|ia)\b.{0,35}"
    r"\b(?:burro|in[uú]til|lixo|merda|ot[aá]rio|idiota|"
    r"fraco|ruim\s+pra\s+caralho)\b|"
    r"\b(?:bot|rob[oô]|442)\b.{0,35}"
    r"\b(?:n[aã]o\s+serve\s+pra\s+nada|vai\s+se\s+ferrar)\b"
    r")"
)
CONTEXTO_NAO_PROVOCACAO_442 = re.compile(
    r"(?i)^\s*(?:como|por\s+que|porque|explica|"
    r"o\s+que\s+significa|qual\s+o\s+sentido|"
    r"algu[eé]m\s+(?:falou|disse|mandou))\b"
)
TERCEIROS_442 = re.compile(r"<@!?\d{15,22}>|@everyone|@here")


def resposta_resenha_442(pergunta):
    """Somente provocação direta ao 442 em conversa ativada."""
    texto = str(pergunta or "").strip()[:500]
    if not PROVOCACAO_442.search(texto):
        return None
    if CONTEXTO_NAO_PROVOCACAO_442.search(texto):
        return None
    if TERCEIROS_442.search(texto):
        return None
    respostas = (
        "Ih, cria, vai tomar no cu e cuidar da tua vida, kkkkk. Tô na atividade aqui. 😂",
        "Tá sem serviço, mano? Vai tomar no cu e cuida da tua vida, pô. 😂",
        "Kkkkk papo reto, vai caçar o que fazer, cria. Tu tá muito preocupado comigo.",
        "Sai da minha cola, caralho kkkkk. Vai cuidar das tuas paradas, pô.",
    )
    indice = int.from_bytes(
        hashlib.blake2s(texto.casefold().encode("utf-8"),
                        digest_size=2).digest(), "big"
    ) % len(respostas)
    return respostas[indice]


async def responder_provocacao_442(mensagem, pergunta):
    texto = resposta_resenha_442(pergunta)
    if texto is None:
        return False
    await mensagem.reply(
        texto,
        allowed_mentions=discord.AllowedMentions.none(),
        mention_author=False,
    )
    return True
