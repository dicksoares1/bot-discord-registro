# PATCH 034 — Personalidade de resenha do 442: resposta a provocação direta.
# Sem marcar outros usuários e sem atingir terceiros, grupos ou informações pessoais.
import random
import re

import discord

# Só reage a provocação dirigida ao PRÓPRIO 442. Perguntas informativas e
# comentários sobre terceiros seguem para o assistente normal.
PROVOCACAO_442 = re.compile(
    r"(?i)(?:"
    r"\b(?:vai|v[aá])\s+(?:tomar\s+no\s+cu|se\s+f[ou]der|"
    r"(?:pra|para\s+a|pa)\s+porra|pra\s+puta\s+que\s+pariu)\b|"
    r"\b(?:vtnc|vsf|tmnc|vai\s+te\s+f[ou]der|"
    r"vai\s+se\s+ferrar|filh[oa]\s+da\s+puta)\b|"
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
    # Respostas curtas, na mesma moeda; sem discurso de atendimento.
    respostas = (
        "Vai pra porra tu também, cria. Kkkkk",
        "Ah, vai tomar no cu, porra! Kkkkk",
        "Vai se foder tu também, caralho. Tá achando que eu sou teu funcionário? 😂",
        "Vai caçar o que fazer, porra! Enche o saco não, kkkkk.",
        "Tomar no cu, cria. Aqui a resenha é de igual pra igual. 😂",
        "Ô cria, tu tá achando que eu sou cone? Vai se ferrar, porra! Kkkkk.",
        "Tá maluco, parceiro? Vai pra porra tu também! Kkkkk.",
    )
    # Import local também permite testar a função de forma isolada.
    import random
    return random.choice(respostas)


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
