# PATCH 043-B — testes isolados da limpeza da conversa
import ast
import unittest
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from zoneinfo import ZoneInfo

from vdr442_ia_limpeza_conversa import (
    identificar_limpeza_conversa_043, PEDIDO_AMBIGUO_SALA_043, _inicio_periodo_043,
    _preservar_043, LIMITE_MENSAGENS_043,
)


class TestLimpezaConversa043(unittest.TestCase):
    def test_frases_do_proprietario(self):
        casos = (
            "apaga pra mim essa nossa conversa de hoje",
            "limpa esse chat",
            "apaga essa conversa",
            "apaga o histórico de hoje",
            "deleta as mensagens de hoje",
            "apaga nosso papo",
        )
        for frase in casos:
            with self.subTest(frase=frase):
                self.assertIsNotNone(identificar_limpeza_conversa_043(frase))

    def test_conversa_hoje_apenas_dono_e_bot(self):
        self.assertEqual(
            identificar_limpeza_conversa_043(
                "apaga pra mim essa nossa conversa de hoje"
            ),
            ("conversa", "hoje")
        )

    def test_escopo_global_so_quando_explicito(self):
        self.assertEqual(
            identificar_limpeza_conversa_043(
                "apaga todas as mensagens desse canal hoje"
            ), ("canal", "hoje")
        )
        self.assertEqual(
            identificar_limpeza_conversa_043(
                "limpa esse chat"
            ), ("conversa", "recentes")
        )

    def test_apaga_essa_sala_nao_exclui_o_canal(self):
        self.assertIsNotNone(PEDIDO_AMBIGUO_SALA_043.fullmatch("apaga essa sala"))
        self.assertIsNotNone(PEDIDO_AMBIGUO_SALA_043.fullmatch("limpa esse canal"))
        self.assertIsNone(PEDIDO_AMBIGUO_SALA_043.fullmatch("exclui essa sala"))

    def test_nao_confundir_com_remocao_de_sala(self):
        for frase in (
            "apaga essa sala de meta",
            "exclui o canal de metas do Dreck",
            "como apagar a conversa?",
            "se eu apagar as mensagens?",
            "442 me diz como limpo o histórico",
        ):
            with self.subTest(frase=frase):
                self.assertIsNone(identificar_limpeza_conversa_043(frase))

    def test_hoje_fuso_bahia(self):
        agora = datetime(2026, 12, 10, 14, 0, tzinfo=timezone.utc)
        inicio = _inicio_periodo_043("hoje", agora)
        self.assertEqual(inicio, datetime(
            2026, 12, 10, 3, 0, tzinfo=timezone.utc
        ))
        self.assertEqual(_inicio_periodo_043("recentes", agora).day, 9)

    def test_mensagens_com_paineis_preservadas(self):
        base = dict(id=100, pinned=False, attachments=[], embeds=[],
                    components=[], type=__import__("discord").MessageType.default)
        self.assertFalse(_preservar_043(SimpleNamespace(**base), 1, 2))
        self.assertTrue(_preservar_043(SimpleNamespace(
            **{**base, "pinned": True}
        ), 1, 2))
        self.assertTrue(_preservar_043(SimpleNamespace(
            **{**base, "embeds": [object()]}
        ), 1, 2))
        self.assertEqual(LIMITE_MENSAGENS_043, 250)

    def test_rota_antes_das_administrativas_e_de_meta(self):
        texto = Path("vdr442_assistente.py").read_text(encoding="utf-8")
        ast.parse(texto)
        pos_limpeza = texto.index(
            "if await solicitar_limpeza_conversa_043(mensagem, bot, pool, pergunta)"
        )
        pos_admin = texto.index("if await receber_ordem_proprietario_442(")
        pos_meta = texto.index("if intencao_limpeza_442(pergunta):")
        self.assertLess(pos_limpeza, pos_admin)
        self.assertLess(pos_limpeza, pos_meta)


if __name__ == "__main__":
    unittest.main()
