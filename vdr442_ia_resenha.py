# PATCH 034 — Personalidade de resenha do 442: resposta a provocação direta.
# Sem marcar outros usuários e sem atingir terceiros, grupos ou informações pessoais.
import hashlib
import re

import discord

# Só reage a provocação dirigida ao PRÓPRIO 442. Perguntas informativas e
# comentários sobre terceiros seguem para o assistente normal.
PROVOCACAO_442 = re.compile(
    r"(?i)(?:"
    r"\b(?:vai|v[aá])\s+(?:tomar\s+no\s+cu|se\s+f[ou]der)\b|"
    r"\b(?:bot|rob[oô]|442|ia)\b.{0,45}"
    r"\b(?:burro|in[uú]til|lixo|merda|ot[aá]rio|idiota|"
    r"fraco|ruim\s+pra\s+caralho|"
    r"burro\s+artificial|n[aã]o\s+serve\s+pra\s+nada)\b|"
    r"\b(?:t[aá]\s+mais\s+pra\s+burro\s+artificial|"
    r"que\s+bot\s+burro|t[aá]\s+burro)\b"
    r")"
)
CONTEXTO_NAO_PROVOCACAO_442 = re.compile(
    r"(?i)^\s*(?:como|por\s+que|porque|explica|"
    r"o\s+que\s+significa|qual\s+o\s+sentido|"
    r"algu[eé]m\s+(?:falou|disse|mandou))\b"
)
TERCEIROS_442 = re.compile(r"<@!?\d{15,22}>|@everyone|@here")
ALVO_TERCEIRO_442 = re.compile(
    r"(?i)\b(?:manda|fala|diz|avisa)\b.{0,80}"
    r"\b(?:pro|pra|para\s+o|para\s+a)\b"
)


def resposta_resenha_442(pergunta):
    """Rebate provocação direta e pontual, sem assediar terceiros."""
    texto = str(pergunta or "").strip()[:500]
    if not PROVOCACAO_442.search(texto):
        return None
    if (CONTEXTO_NAO_PROVOCACAO_442.search(texto)
            or TERCEIROS_442.search(texto)
            or ALVO_TERCEIRO_442.search(texto)):
        return None
    respostas = (
        "Ô cria, tá me tirando de otário? Vai tomar no cu e cuidar da tua vida, kkkkk.",
        "Papo reto: vem com grosseria e quer carinho? Vai tomar no cu, porra. 😂",
        "Kkkkk tu tá com tempo pra caralho, né? Vai cuidar das tuas paradas, mano.",
        "Segura a onda, cria. Aqui o papo é reto, não é atendimento de telemarketing. 😂",
        "Ih, meu parceiro, tá querendo arrumar resenha? Vai caçar serviço, porra. Kkkkk",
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
