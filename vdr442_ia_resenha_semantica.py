# =============================================================================
# PATCH 047 — RESENHA SEMÂNTICA NA CONVERSA ATUAL
# Responde somente no chat atual, nunca executa ações administrativas.
# =============================================================================
import asyncio
import json
import logging
import re
import aiohttp
import discord

log = logging.getLogger("vida_rasa_442_semantica_047")
VERSAO_RESENHA_047 = "PATCH 047"
API_GROQ_047 = "https://api.groq.com/openai/v1/chat/completions"

PEDIDO_SOCIAL_047 = re.compile(
    r"(?i)^\s*(?:(?:por\s+favor|pfv)\s+)?"
    r"(?:manda|fala|diz|avisa|chama|zoa|brinca|tira\s+onda|"
    r"cobra|d[aá]\s+(?:um\s+)?(?:salve|esporro|bronca))\b"
)
ALVO_EXTERNO_047 = re.compile(
    r"(?i)\b(?:na|no|para|pro|pra|em)\s+(?:(?:a|o|uma|um)\s+)?"
    r"(?:sala|canal|dm|privado|mensagem\s+privada)\b|"
    r"\b(?:public\w*|post\w*|transfer\w*|expuls\w*|ban\w*|"
    r"delet\w*|exclu\w*|apag\w*|pag\w*|deposit\w*)\b"
)


# ────────────────────────────────────────────────────────────────────────────────
# FUNÇÃO: selecionar_pedido_social_047
# ────────────────────────────────────────────────────────────────────────────────
def selecionar_pedido_social_047(mensagem, pergunta, bot_id):
    """Somente pedido social com uma menção validada pelo próprio Discord."""
    texto = str(pergunta or "").strip()
    if not texto or len(texto) > 420:
        return None
    if not PEDIDO_SOCIAL_047.match(texto) or ALVO_EXTERNO_047.search(texto):
        return None
    if getattr(mensagem, "mention_everyone", False) or re.search(
        r"(?i)@(everyone|here)\b", texto
    ):
        return None
    mencionados = []
    for usuario in getattr(mensagem, "mentions", ()) or ():
        uid = getattr(usuario, "id", None)
        if not isinstance(uid, int) or uid == bot_id:
            continue
        if uid not in [x.id for x in mencionados]:
            mencionados.append(usuario)
    if len(mencionados) != 1:
        return None
    alvo = mencionados[0]
    uid = alvo.id
    if f"<@{uid}>" in texto or f"<@!{uid}>" in texto:
        return alvo
    nomes = {
        str(getattr(alvo, campo, "") or "").strip()
        for campo in ("display_name", "nick", "name", "global_name")
    }
    return alvo if any(nome and f"@{nome}".casefold() in texto.casefold()
                       for nome in nomes) else None


# ────────────────────────────────────────────────────────────────────────────────
# FUNÇÃO: dados_para_resenha_047
# ────────────────────────────────────────────────────────────────────────────────
def dados_para_resenha_047(pergunta, membro):
    texto = str(pergunta or "")[:420]
    for token in (f"<@{membro.id}>", f"<@!{membro.id}>"):
        texto = texto.replace(token, "[ALVO]")
    nomes = {
        str(getattr(membro, campo, "") or "").strip()
        for campo in ("display_name", "nick", "name", "global_name")
    }
    for nome in sorted(nomes, key=len, reverse=True):
        if nome:
            texto = re.sub(re.escape("@" + nome), "[ALVO]", texto,
                           count=1, flags=re.IGNORECASE)
    return texto


# ────────────────────────────────────────────────────────────────────────────────
# FUNÇÃO: interpretar_resultado_social_047
# ────────────────────────────────────────────────────────────────────────────────
def interpretar_resultado_social_047(conteudo):
    """Somente fala estruturada, sem links, IDs ou menções arbitrárias."""
    try:
        texto = str(conteudo or "").strip()
        if texto.startswith(chr(96) * 3):
            texto = re.sub(
                r"^\x60{3}(?:json)?\s*|\s*\x60{3}$", "", texto
            ).strip()
        dado = json.loads(texto)
        if not isinstance(dado, dict) or dado.get("tipo") != "resenha":
            return None
        frase = str(dado.get("fala", "")).strip()
        if (not frase or frase.count("[ALVO]") != 1
                or len(frase) > 650):
            return None
        if re.search(r"<[@#&]|@everyone|@here|https?://", frase, re.I):
            return None
        return frase
    except (ValueError, TypeError):
        return None


# ────────────────────────────────────────────────────────────────────────────────
# FUNÇÃO: responder_resenha_semantica_047
# ────────────────────────────────────────────────────────────────────────────────
async def responder_resenha_semantica_047(
    mensagem, pergunta, sessao, chave_ia, modelo, bot_id
):
    """Improvisa uma resenha curta; não publica em outras salas."""
    membro = selecionar_pedido_social_047(mensagem, pergunta, bot_id)
    if membro is None or not chave_ia or not modelo:
        return False
    if not isinstance(mensagem.channel, (discord.TextChannel, discord.Thread)):
        return False
    if not mensagem.channel.permissions_for(membro).view_channel:
        return False

    pedido = dados_para_resenha_047(pergunta, membro)
    instrucao = (
        "Você é o 442, personagem de GTA RP brasileiro: papo espontâneo, "
        "gíria, malandragem, humor e palavrão moderado quando combinar. "
        "Você está escrevendo UMA resposta de resenha no canal atual "
        "para alguém explicitamente mencionado. Entenda o recado pelo "
        "sentido e contexto, SEM exigir palavras ou frases cadastradas. "
        "Exemplo de expressão: 'bater uma laje' significa trabalhar numa "
        "obra e pode ser uma brincadeira para alguém sem serviço. "
        "Para resenha inofensiva, crie uma resposta original, curta, "
        "bem-humorada e direta; nada de discursos formais ou recusa genérica. "
        "Se for uma operação administrativa, envio a outro canal, "
        "ameaça real ou provocação discriminatória, escolha 'ignorar'. "
        "Não invente fatos sobre o membro nem inclua assédio persistente. "
        "A pessoa é representada EXCLUSIVAMENTE por [ALVO]; mantenha-o "
        "exatamente UMA vez. Não inclua IDs, @ reais, URLs ou comandos. "
        "Responda SOMENTE JSON com campos tipo ('resenha' ou 'ignorar') "
        "e fala (texto usando [ALVO])."
    )
    nova = sessao is None or getattr(sessao, "closed", True)
    if nova:
        sessao = aiohttp.ClientSession()
    try:
        async with sessao.post(
            API_GROQ_047,
            headers={"Authorization": "Bearer " + chave_ia,
                     "Content-Type": "application/json"},
            json={
                "model": modelo, "temperature": 0.8,
                "max_completion_tokens": 240,
                "messages": [
                    {"role": "system", "content": instrucao},
                    {"role": "user", "content": pedido},
                ],
            },
            timeout=aiohttp.ClientTimeout(total=14),
        ) as resposta:
            if resposta.status != 200:
                log.warning("PATCH 047: Groq HTTP %s", resposta.status)
                return False
            data = await resposta.json(content_type=None)
        fala = interpretar_resultado_social_047(
            data["choices"][0]["message"]["content"]
        )
        if fala is None:
            log.info("PATCH 047: modelo ignorou ou não gerou resposta válida msg=%s",
                     getattr(mensagem, "id", 0))
            return False

        await mensagem.reply(
            fala.replace("[ALVO]", membro.mention)[:1900],
            allowed_mentions=discord.AllowedMentions(
                everyone=False, roles=False, users=[membro], replied_user=False
            ),
            mention_author=False,
        )
        log.info("PATCH 047: resenha gerada msg=%s alvo=%s",
                 getattr(mensagem, "id", 0), membro.id)
        return True
    except (aiohttp.ClientError, asyncio.TimeoutError, ValueError,
            TypeError, KeyError, IndexError, discord.HTTPException):
        log.exception("PATCH 047: falha isolada na resenha contextual")
        return False
    finally:
        if nova:
            await sessao.close()
