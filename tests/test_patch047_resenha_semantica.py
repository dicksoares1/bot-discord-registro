"""PATCH 047: mensagens sociais naturais e fronteiras das ações."""
import ast
import asyncio
import json
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import vdr442_ia_resenha_semantica as mod

ROOT = Path(__file__).resolve().parents[1]
ID_ALVO = 123456789012345678
ID_BOT = 999999999999999999


def mensagem_fake(plain=False):
    membro = SimpleNamespace(
        id=ID_ALVO, display_name="7521 - Delair Pereira | Dieizon",
        name="Delair", nick="7521 - Delair Pereira | Dieizon",
        global_name="Delair", mention=f"<@{ID_ALVO}>"
    )
    texto = (
        "442 manda o @7521 - Delair Pereira | Dieizon "
        "bater uma lage. ta sem o que fazer."
        if plain else
        f"442 manda o <@{ID_ALVO}> bater uma lage. ta sem o que fazer."
    )
    channel = SimpleNamespace(
        permissions_for=lambda _: SimpleNamespace(view_channel=True),
    )
    msg = SimpleNamespace(
        content=texto, mentions=[membro], mention_everyone=False,
        channel=channel, id=123456789012345679, reply=AsyncMock(),
    )
    return msg, membro


class TestResenha047(unittest.TestCase):
    def test_sem_regex_para_frase_da_laje(self):
        msg, membro = mensagem_fake()
        alvo = mod.selecionar_pedido_social_047(
            msg, msg.content[3:].strip(), ID_BOT
        )
        self.assertEqual(alvo, membro)
        texto = mod.dados_para_resenha_047(msg.content[3:].strip(), membro)
        self.assertIn("bater uma lage", texto)
        self.assertIn("[ALVO]", texto)
        self.assertNotIn(str(ID_ALVO), texto)

    def test_apelido_validado_pelo_discord(self):
        msg, membro = mensagem_fake(plain=True)
        self.assertEqual(
            mod.selecionar_pedido_social_047(
                msg, msg.content[3:].strip(), ID_BOT
            ), membro
        )

    def test_nao_aciona_operacao_administrativa(self):
        msg, _ = mensagem_fake()
        for texto in (
            f"manda o <@{ID_ALVO}> para a sala de meta",
            f"manda o <@{ID_ALVO}> no canal avisos",
            f"manda o <@{ID_ALVO}> apagar a sala",
            f"manda o <@{ID_ALVO}> transferir dinheiro",
            "expulsa um membro",
        ):
            with self.subTest(texto=texto):
                self.assertIsNone(
                    mod.selecionar_pedido_social_047(msg, texto, ID_BOT)
                )

    def test_protege_mencoes(self):
        msg, _ = mensagem_fake()
        msg.mentions = []
        self.assertIsNone(
            mod.selecionar_pedido_social_047(
                msg, f"manda o <@{ID_ALVO}> bater uma laje", ID_BOT
            )
        )
        msg, membro = mensagem_fake()
        msg.mentions.append(SimpleNamespace(id=111111111111111111))
        self.assertIsNone(
            mod.selecionar_pedido_social_047(
                msg, msg.content[3:].strip(), ID_BOT
            )
        )
        msg, membro = mensagem_fake()
        self.assertIsNone(
            mod.selecionar_pedido_social_047(
                msg, "manda o @everyone trabalhar", ID_BOT
            )
        )

    def test_parse_fala_natural(self):
        valid = json.dumps({
            "tipo": "resenha",
            "fala": "Ô [ALVO], bora bater uma laje, cria! Tá sem serviço? Kkkkk"
        })
        self.assertIn("bater uma laje", mod.interpretar_resultado_social_047(valid))
        self.assertIsNone(mod.interpretar_resultado_social_047(
            '{"tipo":"ignorar","fala":"[ALVO]"}'
        ))
        self.assertIsNone(mod.interpretar_resultado_social_047(
            '{"tipo":"resenha","fala":"[ALVO] @everyone"}'
        ))
        self.assertIsNone(mod.interpretar_resultado_social_047(
            '{"tipo":"resenha","fala":"[ALVO] [ALVO]"}'
        ))

    def test_persiste_rotas_administrativas(self):
        texto = (ROOT / "vdr442_assistente.py").read_text(encoding="utf-8")
        ast.parse(texto)
        self.assertLess(
            texto.index("if await executar_envio_inteligente_040("),
            texto.index("if await responder_resenha_semantica_047(")
        )
        self.assertLess(
            texto.index("if await responder_resenha_semantica_047("),
            texto.index("await investigar_cerebro_442(")
        )
        self.assertIn("VERSAO_RESENHA_047", texto)


class FakeResponse:
    status = 200
    async def __aenter__(self):
        return self
    async def __aexit__(self, *args):
        return False
    async def json(self, **kwargs):
        return {"choices": [{"message": {"content": json.dumps({
            "tipo": "resenha",
            "fala": "Ô [ALVO], bora bater uma laje, cria! Tá à toa, é? Kkkkk"
        })}}]}


class FakeSession:
    closed = False
    def post(self, *args, **kwargs):
        return FakeResponse()


class TestResenhaAsync047(unittest.IsolatedAsyncioTestCase):
    async def test_resenha_de_ponta_a_ponta(self):
        msg, membro = mensagem_fake()
        class FakeTextChannel:
            pass
        # Classe falsa para testar a checagem sem conectar ao Discord.
        fake = type("FakeTextChannel", (), {
            "permissions_for": lambda self, user: SimpleNamespace(view_channel=True)
        })()
        msg.channel = fake
        with patch.object(mod.discord, "TextChannel", FakeTextChannel):
            with patch.object(mod.discord, "Thread", FakeTextChannel):
                result = await mod.responder_resenha_semantica_047(
                    msg, msg.content[3:].strip(), FakeSession(),
                    "chave-teste", "modelo-teste", ID_BOT
                )
        self.assertTrue(result)
        msg.reply.assert_awaited_once()
        texto = msg.reply.await_args.args[0]
        self.assertIn(membro.mention, texto)
        self.assertIn("bater uma laje", texto)
        self.assertFalse(msg.reply.await_args.kwargs["allowed_mentions"].everyone)
        self.assertEqual(
            msg.reply.await_args.kwargs["allowed_mentions"].users, [membro]
        )


if __name__ == "__main__":
    unittest.main()
