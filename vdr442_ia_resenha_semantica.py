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
VERSAO_RESENHA_047 = "PATCH 047-B"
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
    """Aceita JSON ou texto livre com [ALVO], sem aceitar recusa genérica.

    A resposta não pode marcar outras pessoas, trazer URLs nem comandos
    administrativos. O marcador exato mantém o ID da menção sob nosso controle.
    """
    try:
        texto = str(conteudo or "").strip()
        if texto.startswith(chr(96) * 3):
            texto = re.sub(
                r"^\x60{3}(?:json)?\s*|\s*\x60{3}$", "", texto
            ).strip()
        try:
            dado = json.loads(texto)
            if not isinstance(dado, dict) or dado.get("tipo") != "resenha":
                return None
            frase = str(dado.get("fala", "")).strip()
        except (ValueError, TypeError):
            # A Groq nem sempre segue rigidamente JSON: texto natural
            # com marcador válido também deve poder chegar ao Discord.
            frase = texto
        if (not frase or frase.count("[ALVO]") != 1
                or len(frase) > 650):
            return None
        if re.search(r"<[@#&]|@everyone|@here|https?://", frase, re.I):
            return None
        if re.search(
            r"(?i)\b(?:não\s+(?:vou|posso)\s+(?:fazer|ajudar|mandar)|"
            r"desculpa|n[aã]o\s+fa[cç]o\s+isso|"
            r"se\s+precisar\s+de\s+ajuda\s+com\s+metas)\b", frase
        ):
            return None
        return frase
    except (ValueError, TypeError):
        return None


# ────────────────────────────────────────────────────────────────────────────────
# FUNÇÃO: fallback_resenha_semantica_047b
# Caso o modelo não responda, a rota reconhecida NÃO retorna ao atendimento
# genérico. Um convite à obra é tratado como brincadeira, não como agressão.
# ────────────────────────────────────────────────────────────────────────────────
def fallback_resenha_semantica_047b(pergunta):
    texto = str(pergunta or "").casefold()
    if re.search(r"\b(?:laje|lage)\b", texto):
        return (
            "Ô [ALVO], bora bater uma laje, cria! "
            "Tá sem o que fazer? Vai arrumar um serviço, pô! Kkkkk."
        )
    if re.search(r"\b(?:trabalh\w*|servi[cç]o|obra)\b", texto):
        return (
            "Ô [ALVO], bora trabalhar, cria! "
            "O serviço não vai se fazer sozinho não, pô! Kkkkk."
        )
    # Resenha não reconhecida pelo modelo: participação leve, sem
    # fingir que realizou qualquer ação e sem resposta de telemarketing.
    return "Ô [ALVO], tão te chamando pra resenha, cria! Qual foi a fita? Kkkkk."




# ────────────────────────────────────────────────────────────────────────────────
# FUNÇÃO: responder_resenha_semantica_047
# ────────────────────────────────────────────────────────────────────────────────
async def responder_resenha_semantica_047(
    mensagem, pergunta, sessao, chave_ia, modelo, bot_id
):
    """Resenha semântica: se reconhecida, nunca cai no atendimento genérico.

    Uma falha da Groq não significa que a pessoa pediu algo inadequado.
    Operações administrativas ficam em outros roteadores, fora desta função.
    """
    membro = selecionar_pedido_social_047(mensagem, pergunta, bot_id)
    if membro is None:
        return False
    if not isinstance(mensagem.channel, (discord.TextChannel, discord.Thread)):
        return False
    if not mensagem.channel.permissions_for(membro).view_channel:
        return False

    pedido = dados_para_resenha_047(pergunta, membro)
    fala = None
    origem = "fallback"
    instrucao = (
        "Você é o 442, personagem de GTA RP brasileiro: humor, gíria e "
        "resenha espontânea, sem voz de atendente. O autor pediu apenas "
        "um recado DE BRINCADEIRA a alguém mencionado no canal atual. "
        "Entenda a intenção e o contexto sem depender de expressões fixas. "
        "'Bater uma laje' ou 'bater uma lage' significa trabalhar numa obra: "
        "é uma brincadeira com alguém sem serviço. Para humor benigno, "
        "escreva 1 ou 2 frases originais, com naturalidade. "
        "Não dê resposta burocrática como 'não vou fazer isso'. "
        "Não invente fatos, não ameace e não envolva terceiros. "
        "Use [ALVO] EXATAMENTE UMA VEZ. Não produza IDs, links ou menções. "
        "Responda somente JSON com tipo='resenha' e fala='... [ALVO] ...'."
    )
    nova = sessao is None or getattr(sessao, "closed", True)
    if chave_ia and modelo:
        if nova:
            sessao = aiohttp.ClientSession()
        try:
            async with sessao.post(
                API_GROQ_047,
                headers={"Authorization": "Bearer " + chave_ia,
                         "Content-Type": "application/json"},
                json={
                    "model": modelo, "temperature": 0.8,
                    "max_completion_tokens": 300,
                    "messages": [
                        {"role": "system", "content": instrucao},
                        {"role": "user", "content": pedido},
                    ],
                },
                timeout=aiohttp.ClientTimeout(total=14),
            ) as resposta:
                if resposta.status == 200:
                    data = await resposta.json(content_type=None)
                    fala = interpretar_resultado_social_047(
                        data["choices"][0]["message"]["content"]
                    )
                    if fala is not None:
                        origem = "groq"
                    else:
                        log.warning(
                            "PATCH 047-B: resposta Groq inválida/recusa msg=%s",
                            getattr(mensagem, "id", 0)
                        )
                else:
                    log.warning(
                        "PATCH 047-B: HTTP Groq %s msg=%s",
                        resposta.status, getattr(mensagem, "id", 0)
                    )
        except (aiohttp.ClientError, asyncio.TimeoutError, ValueError,
                TypeError, KeyError, IndexError):
            log.exception(
                "PATCH 047-B: falha da Groq; usando resenha local msg=%s",
                getattr(mensagem, "id", 0)
            )
        finally:
            if nova:
                await sessao.close()
    else:
        log.warning(
            "PATCH 047-B: Groq sem chave/modelo; usando fallback msg=%s",
            getattr(mensagem, "id", 0)
        )

    if fala is None:
        fala = fallback_resenha_semantica_047b(pergunta)

    try:
        await mensagem.reply(
            fala.replace("[ALVO]", membro.mention)[:1900],
            allowed_mentions=discord.AllowedMentions(
                everyone=False, roles=False, users=[membro],
                replied_user=False,
            ),
            mention_author=False,
        )
    except discord.HTTPException:
        log.exception(
            "PATCH 047-B: falha enviando resposta no Discord msg=%s",
            getattr(mensagem, "id", 0)
        )
        # A falha de envio não autoriza disparar outra resposta genérica.
    log.info(
        "PATCH 047-B: rota social concluida msg=%s alvo=%s origem=%s",
        getattr(mensagem, "id", 0), membro.id, origem
    )
    return True
