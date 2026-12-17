"""PATCH 047-B — a rota nunca retorna ao atendimento genérico em resenha segura."""
import asyncio
import json
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import vdr442_ia_resenha_semantica as mod

ID_MEMBRO = 123456789012345678
ID_BOT = 999999999999999999


class FakeTextChannel:
    def permissions_for(self, membro):
        return SimpleNamespace(view_channel=True)


def mensagem():
    alvo = SimpleNamespace(
        id=ID_MEMBRO,
        mention=f"<@{ID_MEMBRO}>",
        name="Delair",
        display_name="7521 - Delair Pereira | Dieizon",
    )
    msg = SimpleNamespace(
        id=444444444444444444,
        mentions=[alvo],
        mention_everyone=False,
        channel=FakeTextChannel(),
        reply=AsyncMock(),
    )
    texto = f"manda o <@{ID_MEMBRO}> bater uma lage. ta sem o que fazer."
    return msg, alvo, texto


class FakeResponse:
    def __init__(self, content, status=200):
        self.content, self.status = content, status

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def json(self, **kwargs):
        return {"choices": [{"message": {"content": self.content}}]}


class FakeSession:
    closed = False

    def __init__(self, answer, status=200):
        self.answer, self.status = answer, status

    def post(self, *args, **kwargs):
        return FakeResponse(self.answer, self.status)


class TestResenha047B(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.channel_patch = patch.object(mod.discord, "TextChannel", FakeTextChannel)
        self.thread_patch = patch.object(mod.discord, "Thread", FakeTextChannel)
        self.channel_patch.start()
        self.thread_patch.start()
        self.addCleanup(self.channel_patch.stop)
        self.addCleanup(self.thread_patch.stop)

    async def executar(self, resposta, status=200, chave="test"):
        msg, alvo, texto = mensagem()
        tratado = await mod.responder_resenha_semantica_047(
            msg, texto, FakeSession(resposta, status), chave, "modelo", ID_BOT
        )
        self.assertTrue(tratado)
        msg.reply.assert_awaited_once()
        enviado = msg.reply.await_args.args[0]
        self.assertIn(alvo.mention, enviado)
        self.assertNotIn("Não vou fazer isso", enviado)
        self.assertFalse(msg.reply.await_args.kwargs["allowed_mentions"].everyone)
        return enviado

    async def test_json_valido(self):
        mensagem_saida = await self.executar(json.dumps({
            "tipo": "resenha",
            "fala": "Ô [ALVO], vai bater uma laje, cria!"
        }))
        self.assertIn("bater uma laje", mensagem_saida)

    async def test_resposta_texto_livre(self):
        mensagem_saida = await self.executar(
            "Ô [ALVO], bora bater uma laje, cria! Tá sem nada pra fazer?"
        )
        self.assertIn("bater uma laje", mensagem_saida)

    async def test_resposta_generica_recusada(self):
        mensagem_saida = await self.executar(
            "Não vou fazer isso. Se precisar de ajuda com metas, chama."
        )
        self.assertIn("laje", mensagem_saida)

    async def test_json_ignorar_nao_cai_no_telemarketing(self):
        mensagem_saida = await self.executar(
            '{"tipo":"ignorar","fala":""}'
        )
        self.assertIn("laje", mensagem_saida)

    async def test_sem_chave_responde_no_contexto(self):
        mensagem_saida = await self.executar(
            "", chave=""
        )
        self.assertIn("laje", mensagem_saida)

    async def test_erro_http_responde_no_contexto(self):
        mensagem_saida = await self.executar("", status=503)
        self.assertIn("laje", mensagem_saida)

    async def test_mensagem_nao_social_segue_rotas_antigas(self):
        msg, _, _ = mensagem()
        res = await mod.responder_resenha_semantica_047(
            msg, "qual minha meta?", FakeSession(""), "test", "modelo", ID_BOT
        )
        self.assertFalse(res)
        msg.reply.assert_not_awaited()


if __name__ == "__main__":
    unittest.main()
