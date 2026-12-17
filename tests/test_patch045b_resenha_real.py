"""PATCH 045-B — regressao da mensagem REAL e da rota que responde no Discord."""
import asyncio
import ast
from pathlib import Path
from types import SimpleNamespace
from unittest import IsolatedAsyncioTestCase, TestCase
from unittest.mock import AsyncMock, patch

import discord
import vdr442_ia_resenha_mencao as resenha

ROOT = Path(__file__).resolve().parents[1]
ID_ALVO = 123456789012345678
ID_BOT = 999999999999999999


def mensagem_falsa(content, mentions=None):
    membro = SimpleNamespace(
        id=ID_ALVO,
        display_name="7521 - Delair Pereira | Dieizon",
        name="Delair",
        nick="7521 - Delair Pereira | Dieizon",
        global_name="Delair",
        mention=f"<@{ID_ALVO}>",
    )
    canal = SimpleNamespace(
        id=123456789012345679,
        permissions_for=lambda m: SimpleNamespace(view_channel=True),
    )
    servidor = SimpleNamespace(
        id=123456789012345680, me=SimpleNamespace(id=ID_BOT)
    )
    mensagem = SimpleNamespace(
        id=123456789012345681,
        author=SimpleNamespace(id=123456789012345682),
        guild=servidor,
        channel=canal,
        content=content,
        mentions=mentions if mentions is not None else [membro],
        reply=AsyncMock(),
    )
    return mensagem, membro


class TestParser045B(TestCase):
    def test_exemplo_real_raw_discord(self):
        mensagem, _ = mensagem_falsa(
            f"442 MANDA O <@{ID_ALVO}> SE FERRAR!"
        )
        pergunta = mensagem.content.removeprefix("442").strip()
        ordem = resenha.interpretar_resenha_mencao_real_045b(
            mensagem, pergunta, ID_BOT
        )
        self.assertEqual(ordem, (f"<@{ID_ALVO}>", "se_ferrar", True, ""))

    def test_mencao_bang_discord(self):
        mensagem, _ = mensagem_falsa(
            f"442 MANDA O <@!{ID_ALVO}> SE FERRAR!"
        )
        self.assertEqual(
            resenha.interpretar_resenha_mencao_real_045b(
                mensagem, mensagem.content[3:].strip(), ID_BOT
            )[1],
            "se_ferrar"
        )

    def test_display_de_mencao_comprovada(self):
        mensagem, _ = mensagem_falsa(
            "442 MANDA O @7521 - Delair Pereira | Dieizon SE FERRAR!"
        )
        ordem = resenha.interpretar_resenha_mencao_real_045b(
            mensagem, mensagem.content[3:].strip(), ID_BOT
        )
        self.assertEqual(ordem, (f"<@{ID_ALVO}>", "se_ferrar", True, ""))

    def test_nao_inventar_mencao_sem_objeto(self):
        mensagem, _ = mensagem_falsa(
            "MANDA O @7521 - Delair Pereira | Dieizon SE FERRAR!",
            mentions=[]
        )
        self.assertIsNone(
            resenha.interpretar_resenha_mencao_real_045b(
                mensagem, mensagem.content, ID_BOT
            )
        )

    def test_sem_resenha_com_mencoes_ambiguas(self):
        mensagem, membro = mensagem_falsa(
            f"MANDA O <@{ID_ALVO}> SE FERRAR!"
        )
        mensagem.mentions = [membro, SimpleNamespace(id=111111111111111111)]
        self.assertIsNone(
            resenha.interpretar_resenha_mencao_real_045b(
                mensagem, mensagem.content, ID_BOT
            )
        )

    def test_nao_reinterpretar_acao_administrativa(self):
        mensagem, _ = mensagem_falsa(
            f"expulsa o <@{ID_ALVO}> e apaga a sala"
        )
        self.assertIsNone(
            resenha.interpretar_resenha_mencao_real_045b(
                mensagem, mensagem.content, ID_BOT
            )
        )

    def test_versao_e_ordem_no_assistente(self):
        src = (ROOT / "vdr442_assistente.py").read_text(encoding="utf8")
        ast.parse(src)
        self.assertIn("STATUS_RESENHA_045B", src)
        self.assertIn("442 BUILD %s iniciado", src)
        self.assertIn("442 ROUTER resenha start", src)
        self.assertIn("vers[aã]o", src)
        self.assertLess(
            src.index("if await executar_resenha_dirigida_035("),
            src.index("await investigar_cerebro_442(")
        )


class TestRotaDiscordReal045B(IsolatedAsyncioTestCase):
    def setUp(self):
        # Cada teste simula uma nova solicitação; cooldown do processo
        # não deve contaminar a execução de outro teste independente.
        resenha._ultimos_pings_035.clear()

    async def test_executa_resenha_e_mention_real_sem_groq(self):
        mensagem, membro = mensagem_falsa(
            f"442 MANDA O <@{ID_ALVO}> SE FERRAR!"
        )
        parser_input = mensagem.content[3:].strip()
        with patch.object(
            resenha, "resolver_identidade_442",
            new=AsyncMock(return_value=(membro, [], None)),
        ):
            tratado = await resenha.executar_resenha_dirigida_035(
                mensagem, None, parser_input
            )
        self.assertTrue(tratado)
        mensagem.reply.assert_awaited_once()
        args, kwargs = mensagem.reply.await_args
        self.assertIn(f"<@{ID_ALVO}>", args[0])
        self.assertTrue(any(termo in args[0].casefold()
                            for termo in ("ferrar", "ferra")))
        self.assertTrue(kwargs["allowed_mentions"].users)
        self.assertFalse(kwargs["allowed_mentions"].everyone)

    async def test_executa_mencao_display_quando_discord_identifica(self):
        mensagem, membro = mensagem_falsa(
            "442 MANDA O @7521 - Delair Pereira | Dieizon SE FERRAR!"
        )
        with patch.object(
            resenha, "resolver_identidade_442",
            new=AsyncMock(return_value=(membro, [], None)),
        ):
            tratado = await resenha.executar_resenha_dirigida_035(
                mensagem, None, mensagem.content[3:].strip()
            )
        self.assertTrue(tratado)
        self.assertTrue(any(termo in mensagem.reply.await_args.args[0].casefold()
                            for termo in ("ferrar", "ferra")))
        self.assertIn(f"<@{ID_ALVO}>", mensagem.reply.await_args.args[0])


if __name__ == "__main__":
    import unittest
    unittest.main()
